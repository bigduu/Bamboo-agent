//! Cross-process, at-most-once admission for an explicitly keyed CLI prompt.
//! A reservation is permanent. Losing the owner can lose a reply but cannot
//! justify submitting another turn. Only the terminal frame has a TTL.
use super::*;
use rusqlite::{params, Connection};
use serde_json::Value;
use sha2::{Digest, Sha256};

const RETENTION: i64 = 7 * 24 * 60 * 60;
const CONFLICT: &str = "request ID conflict with the original submission. No prompt submitted.";
const UNKNOWN: &str = "The request is active or its outcome is unknown. No prompt submitted.";
const EXPIRED: &str =
    "The stored result expired. This request ID remains reserved. No prompt submitted.";
const STORE_ERROR: &str =
    "Could not confirm the local request receipt. Do not resubmit under a different ID.";

pub(super) struct Reservation {
    path: PathBuf,
    key: String,
}

enum Admission {
    First(Reservation),
    Recorded {
        session_id: String,
        binding: String,
        frame: Value,
    },
}

fn digest(value: impl serde::Serialize) -> Result<String, String> {
    let bytes = serde_json::to_vec(&value).map_err(|_| "Cannot identify the headless request")?;
    Ok(hex::encode(Sha256::digest(bytes)))
}

fn intent(args: &HeadlessArgs) -> Result<String, String> {
    let workspace = match (&args.workspace, &args.session) {
        (Some(path), _) => Some(path.clone()),
        (None, None) => Some(std::env::current_dir().map_err(|_| "Cannot resolve the workspace")?),
        (None, Some(_)) => None,
    };
    let workspace = workspace
        .map(std::fs::canonicalize)
        .transpose()
        .map_err(|_| "Cannot resolve the workspace")?;
    // Output format and artifact destination do not change the requested work.
    digest((
        std::env::home_dir().ok_or("Cannot identify the local caller")?,
        &args.prompt,
        &args.session,
        workspace,
        &args.project_id,
        &args.model,
        &args.provider,
        &args.reasoning_effort,
        &args.skill_mode,
        args.timeout_secs,
        &args.protect_workspace_originals,
        &args.recovery_dir,
        &args.recovery_roots,
    ))
}

fn binding(
    args: &HeadlessArgs,
    session: &Session,
    config: &bamboo_config::Config,
    state: &AppState,
) -> Result<String, String> {
    let selection = resolve_model_selection(
        &args.model,
        &args.provider,
        config.effective_default_provider(),
    )?;
    let requested = resolve_headless_target(config, &state.provider_registry, &selection)?;
    let inherited =
        || bamboo_engine::session_app::provider_model::session_effective_model_ref(session);
    let target = requested.or_else(|| args.session.as_ref().and_then(|_| inherited()));
    let target = match target {
        Some(target) => target,
        None => {
            let provider = config.effective_default_provider();
            let model = bamboo_engine::model_config_helper::get_default_model_for_provider(
                config, provider,
            )
            .map_err(|_| "Cannot determine the effective request model")?;
            bamboo_domain::ProviderModelRef::new(provider, model)
        }
    };
    session_binding(session, &target)
}

fn session_binding(
    session: &Session,
    target: &bamboo_domain::ProviderModelRef,
) -> Result<String, String> {
    digest((
        &session.id,
        bamboo_domain::session::SessionConversationFence::capture(session).map_err(|_| CONFLICT)?,
        session.project_id_meta(),
        session.workspace_path_meta(),
        &session.workspace,
        &target.provider,
        &target.model,
    ))
}

impl Reservation {
    fn open(&self) -> Result<Connection, String> {
        let db = Connection::open(&self.path).map_err(|_| STORE_ERROR)?;
        db.busy_timeout(Duration::from_secs(5))
            .map_err(|_| STORE_ERROR)?;
        Ok(db)
    }

    fn acquire(args: &HeadlessArgs, id: &str) -> Result<Admission, String> {
        if id.trim().is_empty() || id.len() > 256 {
            return Err("Use a nonblank request ID of at most 256 bytes".into());
        }
        let intent = intent(args)?;
        std::fs::create_dir_all(&args.data_dir).map_err(|_| STORE_ERROR)?;
        let reservation = Self {
            path: args.data_dir.join("headless-submissions.sqlite3"),
            key: digest(id)?,
        };
        let db = reservation.open()?;
        db.execute_batch("CREATE TABLE IF NOT EXISTS submissions (
            id TEXT PRIMARY KEY, intent TEXT NOT NULL, session_id TEXT, binding TEXT,
            expires INTEGER, result TEXT
        );
        CREATE INDEX IF NOT EXISTS submission_expiry ON submissions(expires) WHERE result IS NOT NULL;
        UPDATE submissions SET result=NULL WHERE result IS NOT NULL AND expires<=unixepoch();")
            .map_err(|_| STORE_ERROR)?;
        // SQLite commits the winning insert before boot. No lock is held
        // while starting the Host, running tools or writing stdout.
        let inserted = db
            .execute(
                "INSERT INTO submissions(id,intent) VALUES(?1,?2) ON CONFLICT(id) DO NOTHING",
                params![reservation.key, intent],
            )
            .map_err(|_| STORE_ERROR)?;
        if inserted == 1 {
            return Ok(Admission::First(reservation));
        }
        let (same, expired, session_id, binding, result) = db
            .query_row(
                "SELECT intent=?2, coalesce(expires<=unixepoch(),0), session_id, binding, result
                 FROM submissions WHERE id=?1",
                params![reservation.key, intent],
                |row| {
                    Ok((
                        row.get::<_, bool>(0)?,
                        row.get::<_, bool>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, Option<String>>(3)?,
                        row.get::<_, Option<String>>(4)?,
                    ))
                },
            )
            .map_err(|_| STORE_ERROR)?;
        if !same {
            return Err(CONFLICT.into());
        }
        if expired {
            return Err(EXPIRED.into());
        }
        let (Some(session_id), Some(binding), Some(result)) = (session_id, binding, result) else {
            return Err(UNKNOWN.into());
        };
        let frame: Value = serde_json::from_str(&result).map_err(|_| STORE_ERROR)?;
        if frame["session_id"] != session_id || frame["type"] != "result" {
            return Err(STORE_ERROR.into());
        }
        Ok(Admission::Recorded {
            session_id,
            binding,
            frame,
        })
    }

    pub(super) fn bind(
        &self,
        args: &HeadlessArgs,
        session: &Session,
        config: &bamboo_config::Config,
        state: &AppState,
    ) -> Result<(), String> {
        let binding = binding(args, session, config, state)?;
        let changed = self
            .open()?
            .execute(
                "UPDATE submissions SET session_id=?2,binding=?3 WHERE id=?1 AND binding IS NULL",
                params![self.key, session.id, binding],
            )
            .map_err(|_| STORE_ERROR)?;
        if changed != 1 {
            return Err(STORE_ERROR.into());
        }
        Ok(())
    }

    fn finish(&self, session_id: &str, frame: &Value) -> Result<(), String> {
        let changed=self.open()?.execute(
            "UPDATE submissions SET result=?3,expires=unixepoch()+?4 WHERE id=?1 AND session_id=?2 AND expires IS NULL",
            params![self.key,session_id,frame.to_string(),RETENTION],
        ).map_err(|_|STORE_ERROR)?;
        if changed != 1 {
            return Err(STORE_ERROR.into());
        }
        Ok(())
    }
}

async fn verify(args: &HeadlessArgs, session_id: &str, expected: &str) -> Result<(), String> {
    let (state, _discovery) = AppState::new_for_headless(args.data_dir.clone())
        .await
        .map_err(|_| UNKNOWN)?;
    let check = async {
        let session = state
            .storage
            .load_session(session_id)
            .await
            .map_err(|_| UNKNOWN)?
            .filter(|session| session.kind == SessionKind::Root)
            .ok_or(CONFLICT)?;
        let config = state.config.read().await;
        if binding(args, &session, &config, &state).map_err(|_| CONFLICT)? != expected {
            return Err(CONFLICT);
        }
        Ok(())
    }
    .await;
    state.shutdown().await;
    check.map_err(str::to_owned)
}

/// Run or recover one standalone prompt. A replay only delivers the saved
/// terminal response. It never starts a second turn or exports artifacts.
pub async fn run_with_request_id(args: HeadlessArgs, id: &str, json: bool) -> Result<(), String> {
    let machine = json || args.stream_json;
    let result = submit(args, id).await;
    let (frame, exit) = match result {
        Ok(result) => result,
        Err(error) => {
            if machine && error != STDOUT_FAILURE {
                print_stream_startup_error(&error);
            }
            return Err(error);
        }
    };
    if machine {
        deadline::report(|| write_stdout(format_args!("{frame}\n"))).map_err(|_| STDOUT_FAILURE)?;
    } else if let Some(reply) = frame["result"].as_str() {
        write_stdout(format_args!("{reply}\n")).map_err(|_| STDOUT_FAILURE)?;
    }
    exit
}

async fn submit(args: HeadlessArgs, id: &str) -> Result<(Value, Result<(), String>), String> {
    let reservation = match Reservation::acquire(&args, id)? {
        Admission::Recorded {
            session_id,
            binding,
            frame,
        } => {
            verify(&args, &session_id, &binding).await?;
            let exit = match frame["error"].as_str() {
                Some(error) => Err(error.to_owned()),
                None => Ok(()),
            };
            return Ok((frame, exit));
        }
        Admission::First(reservation) => reservation,
    };
    let output = if args.stream_json {
        OutputMode::StreamJson
    } else {
        OutputMode::Json
    };
    let terminal = StreamResult {
        submission: Some(reservation),
        ..Default::default()
    };
    let (terminal, exit) = Box::pin(execute_with_terminal(
        args,
        None,
        output,
        &RunControl::default(),
        terminal,
    ))
    .await;
    let frame = terminal.frame(exit.as_ref().err().map(String::as_str));
    if let (Some(request), Some(session_id), Some(_)) = (
        &terminal.submission,
        terminal.session_id.as_deref(),
        terminal.run_id.as_ref(),
    ) {
        // Do not duplicate provider diagnostics in the receipt store.
        if exit.is_err() {
            request.finish(
                session_id,
                &terminal.frame(Some("The original submission failed.")),
            )?;
        } else {
            request.finish(session_id, &frame)?;
        }
    }
    if terminal.stdout_failed {
        return Err(STDOUT_FAILURE.into());
    }
    Ok((frame, exit))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::session::{
        ConversationResetReceipt, ConversationResetState, SIDE_CHAT_CLEAR_EPOCH_KEY,
    };

    #[test]
    fn receipt_tracks_lifetime_workspace_target_and_conversation_generation() {
        let original = Session::new("root", "model");
        let model = bamboo_domain::ProviderModelRef::new("provider", "model");
        let identity = |session: &Session| session_binding(session, &model).unwrap();
        let first = identity(&original);
        let mut later = original.clone();
        later.add_message(Message::user("later input"));
        assert_eq!(identity(&later), first);
        assert_ne!(
            session_binding(
                &original,
                &bamboo_domain::ProviderModelRef::new("provider", "different")
            )
            .unwrap(),
            first
        );
        let mut changed = original.clone();
        changed.created_at += chrono::Duration::seconds(1);
        assert_ne!(identity(&changed), first);
        let mut moved = original.clone();
        moved.workspace = Some("/another-workspace".into());
        assert_ne!(identity(&moved), first);
        let mut cleared = original.clone();
        cleared.set_raw_metadata(SIDE_CHAT_CLEAR_EPOCH_KEY, "next");
        assert_ne!(identity(&cleared), first);
        let mut reset = original;
        reset.conversation_reset = Some(ConversationResetState {
            conversation_revision: 1,
            receipts: vec![ConversationResetReceipt {
                operation_id: format!("0:{}", uuid::Uuid::new_v4()),
                birth_token: reset.root_mode_birth_token(),
                expected_snapshot_sha256: "a".repeat(64),
                previous_revision: 0,
                conversation_revision: 1,
                retained_system_messages: 0,
                reset_at: chrono::Utc::now(),
            }],
            ..Default::default()
        });
        assert_ne!(identity(&reset), first);
    }
}

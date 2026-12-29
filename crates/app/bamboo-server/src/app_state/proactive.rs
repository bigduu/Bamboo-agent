//! Boundaries shared by private Personal Bot and Project Manager checks.
//! Neither an on-disk file nor a tool call can authorize a new Host to send.
use bamboo_agent_core::Message;
use bamboo_domain::Session;
use bamboo_engine::{
    model_config_helper::{try_resolve_primary_model, ResolvedPrimaryModel},
    resolved_defaults::default_chat_model_ref,
    session_app::provider_model::session_effective_model_ref,
};
use bamboo_llm::{
    work_text::{self, WorkTextClient, WorkTextReply},
    Config, ProviderRegistry,
};
use std::{
    fs::{File, OpenOptions},
    io::{self, Write},
    path::Path,
    sync::Arc,
    time::Duration,
};
use tokio::sync::RwLock;

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error("Invalid or unsupported follow-up request")]
    Invalid,
    #[error("Refresh the list and try again")]
    Conflict,
    #[error("Proactive checks require current owner access")]
    Forbidden,
    #[error("Proactive checks are unavailable")]
    Unavailable,
}

impl From<std::io::Error> for Error {
    fn from(_: std::io::Error) -> Self {
        Self::Unavailable
    }
}

pub(super) fn lock(path: &Path) -> io::Result<File> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path.with_extension("lock"))?;
    fs2::FileExt::try_lock_exclusive(&file)?;
    Ok(file)
}

pub(super) fn save(path: &Path, book: &impl serde::Serialize, max_bytes: usize) -> io::Result<()> {
    let bytes = serde_json::to_vec(book)?;
    if bytes.len() > max_bytes {
        return Err(io::Error::other("Oversized follow-up storage"));
    }
    let directory = path
        .parent()
        .ok_or_else(|| io::Error::other("Missing directory"))?;
    let mut temp = tempfile::NamedTempFile::new_in(directory)?;
    temp.write_all(&bytes)?;
    temp.as_file().sync_all()?;
    temp.persist(path)?;
    if let Ok(parent) = File::open(directory) {
        let _ = parent.sync_all();
    }
    Ok(())
}

pub(super) fn route(
    config: &Config,
    registry: &Arc<ProviderRegistry>,
    session: &Session,
) -> Result<ResolvedPrimaryModel, ()> {
    let target = match session_effective_model_ref(session) {
        Some(target) => target,
        // A newly opened assistant may not have spoken yet.
        None if session.model_ref.is_none() && session.provider_name().is_none() => {
            default_chat_model_ref(config).ok_or(())?
        }
        None => return Err(()),
    };
    try_resolve_primary_model(config, registry, &target).map_err(|_| ())
}

#[derive(Clone, Copy)]
pub(super) enum Purpose {
    Personal,
    Project,
}

pub(super) async fn answer(
    config: &RwLock<Config>,
    route: &ResolvedPrimaryModel,
    purpose: Purpose,
    instructions: &str,
    context: String,
    admit: work_text::Admission,
) -> Result<Option<String>, ()> {
    if context.len() > 20 * 1024 {
        return Err(());
    }
    let client = {
        let config = config.read().await;
        WorkTextClient::from_config(&config).map_err(|_| ())?
    };
    let messages = [Message::system(instructions), Message::user(context)];
    let request = work_text::Request {
        model: &route.target.model,
        messages: &messages,
        input_cap: 24 * 1024,
        output_cap: 1024,
        remaining: Duration::from_secs(60),
    };
    let provider = route.provider.as_ref();
    let (reply, observed) = match purpose {
        Purpose::Personal => work_text::personal_followup(&client, provider, request, admit).await,
        Purpose::Project => work_text::project_goal(&client, provider, request, admit).await,
    };
    if matches!(reply, WorkTextReply::NotSent) {
        return Ok(None);
    }
    if observed.invalid_single_answer
        || observed.unexpected_tools
        || observed.text_overflow
        || observed.text_bytes > 8192
        || !matches!(
            observed.finish_reason,
            "stop" | "end_turn" | "stop_sequence" | "STOP" | "completed" | "unavailable"
        )
    {
        return Err(());
    }
    let WorkTextReply::Complete {
        text: Some(text), ..
    } = reply
    else {
        return Err(());
    };

    Ok(Some(text))
}

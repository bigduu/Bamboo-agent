//! Live handles and prompt ownership belong to a single stdio connection.
//! Nothing in discovery, cancellation or close consults the durable session store.

use std::collections::{BTreeMap, HashMap};
use std::ops::Bound::{Excluded, Unbounded};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use agent_client_protocol::v1::{
    schema::{
        self, CloseSessionResponse, ListSessionsRequest, ListSessionsResponse, RequestId,
        SessionId, SessionInfo,
    },
    Responder,
};
use agent_client_protocol::Error;
use bamboo_agent_core::TokenUsage;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{invalid, workspace::Workspace, ProviderModelRef};

const PAGE_SIZE: usize = 32;
const MAX_PROMPTS: usize = 2;

#[derive(Default)]
pub(super) struct Sessions {
    // Order by the connection's opaque handles, independent of activity.
    items: BTreeMap<Arc<str>, Session>,
    active: HashMap<SessionId, ActivePrompt>,
}

struct Session {
    workspace: Workspace,
    bamboo_session: Option<String>,
    instructions: Option<Arc<str>>,
    selected: Option<ProviderModelRef>,
    previous: Option<ProviderModelRef>,
    usage: Option<TokenUsage>,
}

struct ActivePrompt {
    workspace: Workspace,
    request_id: RequestId,
    cancellation: CancellationToken,
    closing: Vec<Responder<CloseSessionResponse>>,
    cleanup_failed: bool,
}

pub(super) struct Admission {
    pub workspace: Workspace,
    pub bamboo_session: Option<String>,
    pub instructions: Option<Arc<str>>,
    pub previous: Option<ProviderModelRef>,
    pub cancellation: CancellationToken,
}

impl Sessions {
    pub(super) fn create(
        &mut self,
        workspace: Workspace,
        instructions: Option<Arc<str>>,
    ) -> Result<SessionId, Error> {
        let id = SessionId::new(Uuid::new_v4().to_string());
        self.items.insert(
            id.0.clone(),
            Session {
                workspace,
                bamboo_session: None,
                instructions,
                selected: None,
                previous: None,
                usage: None,
            },
        );
        Ok(id)
    }

    pub(super) fn resume(
        &mut self,
        id: SessionId,
        workspace: Workspace,
        checkpoint: super::persistent::Checkpoint,
        instructions: Option<Arc<str>>,
    ) -> Result<(), Error> {
        // An asynchronous native lookup may have raced another resume. Never
        // replace a live handle or a reservation awaiting cleanup.
        if self.items.contains_key(&id.0) || self.active.contains_key(&id) {
            return Err(invalid("ACP session already attached"));
        }
        self.items.insert(
            id.0,
            Session {
                workspace,
                instructions,
                selected: Some(checkpoint.target().clone()),
                previous: Some(checkpoint.target().clone()),
                bamboo_session: Some(checkpoint.native.to_string()),
                usage: checkpoint.usage,
            },
        );
        Ok(())
    }

    pub(super) fn select(
        &mut self,
        id: &SessionId,
        target: &ProviderModelRef,
    ) -> Result<(), Error> {
        self.require(id)?;
        self.items.get_mut(&id.0).expect("checked session").selected = Some(target.clone());
        Ok(())
    }

    pub(super) fn selected(
        &self,
        id: &SessionId,
        default: &ProviderModelRef,
    ) -> Result<ProviderModelRef, Error> {
        self.require(id)?;
        Ok(self.items[&id.0]
            .selected
            .as_ref()
            .unwrap_or(default)
            .clone())
    }

    fn available(&self, id: &SessionId) -> bool {
        self.active
            .get(id)
            .is_none_or(|task| task.closing.is_empty() && !task.cleanup_failed)
    }

    // Only correlate rejected requests with IDs that Bamboo actually issued.
    pub(super) fn known_id(&self, id: &SessionId) -> Option<SessionId> {
        let (known, _) = self.items.get_key_value(&id.0)?;
        self.available(id).then(|| SessionId::new(known.clone()))
    }

    pub(super) fn require(&self, id: &SessionId) -> Result<(), Error> {
        self.known_id(id)
            .map(|_| ())
            .ok_or_else(|| schema::Error::session_not_found(id.clone()).into())
    }

    pub(super) fn list(&self, request: ListSessionsRequest) -> Result<ListSessionsResponse, Error> {
        let matches = |s: &Session| {
            request
                .cwd
                .as_ref()
                .is_none_or(|cwd| *cwd == s.workspace.cwd)
        };
        if request.cwd.as_ref().is_some_and(|cwd| !cwd.is_absolute()) {
            return Err(invalid("ACP list cwd must be absolute"));
        }
        let start = match request.cursor {
            Some(cursor) => {
                let (key, _) = self
                    .items
                    .get_key_value(cursor.as_str())
                    .filter(|(key, session)| {
                        matches(session) && self.available(&SessionId::new((*key).clone()))
                    })
                    .ok_or_else(|| invalid("invalid ACP list cursor"))?;
                Excluded(key.clone())
            }
            None => Unbounded,
        };
        let mut entries = self
            .items
            .range((start, Unbounded))
            .filter_map(|(key, session)| {
                let id = SessionId::new(key.clone());
                (matches(session) && self.available(&id)).then(|| {
                    SessionInfo::new(id, session.workspace.cwd.clone())
                        .additional_directories(session.workspace.extra.clone())
                })
            });
        let page: Vec<_> = entries.by_ref().take(PAGE_SIZE).collect();
        let cursor = entries
            .next()
            .and_then(|_| page.last())
            .map(|item| item.session_id.to_string());
        Ok(ListSessionsResponse::new(page).next_cursor(cursor))
    }

    pub(super) fn admit(
        &mut self,
        id: &SessionId,
        request_id: RequestId,
        exclusive: bool,
    ) -> Result<Admission, Error> {
        self.require(id)?;
        let session = &self.items[&id.0];
        if self.active.len() >= MAX_PROMPTS
            || self.active.contains_key(id)
            || self.active.values().any(|other| {
                exclusive
                    || other.request_id == request_id
                    || session.workspace.paths().any(|path| {
                        other
                            .workspace
                            .paths()
                            .any(|other| path.starts_with(other) || other.starts_with(path))
                    })
            })
        {
            return Err(invalid("ACP prompt capacity or workspace already in use"));
        }
        // A resumed Bamboo session still uses its original workspace.
        if canonical_root(&session.workspace.cwd)? != session.workspace.root {
            return Err(invalid("ACP workspace changed since session creation"));
        }
        let cancellation = CancellationToken::new();
        self.active.insert(
            id.clone(),
            ActivePrompt {
                workspace: session.workspace.clone(),
                request_id,
                cancellation: cancellation.clone(),
                closing: Vec::new(),
                cleanup_failed: false,
            },
        );
        Ok(Admission {
            workspace: session.workspace.clone(),
            instructions: session.instructions.clone(),
            bamboo_session: session.bamboo_session.clone(),
            previous: session.previous.clone(),
            cancellation,
        })
    }

    pub(super) fn cancel(&self, matches: impl Fn(&SessionId, &RequestId) -> bool) {
        for (id, active) in &self.active {
            if matches(id, &active.request_id) {
                active.cancellation.cancel();
            }
        }
    }

    pub(super) fn close(
        &mut self,
        id: &SessionId,
        responder: Responder<CloseSessionResponse>,
    ) -> Result<(), Error> {
        if let Some(active) = self.active.get_mut(id) {
            if active.cleanup_failed {
                return responder.respond_with_internal_error("ACP prompt cleanup unconfirmed");
            }
            // Revoke the handle immediately but retain the reservation and
            // accounting until the prompt has sent its final response.
            active.closing.push(responder);
            active.cancellation.cancel();
            return Ok(());
        }
        self.items.remove(&id.0);
        responder.respond(CloseSessionResponse::new())
    }

    pub(super) fn record(
        &mut self,
        id: &SessionId,
        bamboo_session: Option<String>,
        usage: Option<TokenUsage>,
        target: &ProviderModelRef,
    ) -> Option<TokenUsage> {
        let session = self.items.get_mut(&id.0).expect("admitted ACP session");
        if bamboo_session.is_some() {
            session.bamboo_session = bamboo_session;
            session.previous = Some(target.clone());
        }
        if let Some(usage) = usage {
            session
                .usage
                .get_or_insert_with(TokenUsage::default)
                .add_assign(usage);
        }
        session.usage
    }

    pub(super) fn finish(&mut self, id: &SessionId, clean: bool) {
        let mut active = self.active.remove(id).expect("running ACP prompt");
        if !active.closing.is_empty() || !clean {
            self.items.remove(&id.0);
        }
        for responder in active.closing.drain(..) {
            let _ = if clean {
                responder.respond(CloseSessionResponse::new())
            } else {
                responder.respond_with_internal_error("ACP prompt cleanup unconfirmed")
            };
        }
        if !clean {
            // Never hand a potentially live workspace to another prompt.
            active.cleanup_failed = true;
            self.active.insert(id.clone(), active);
        }
    }
}

pub(super) fn canonical_root(cwd: &Path) -> Result<PathBuf, Error> {
    let root = cwd
        .canonicalize()
        .map_err(|_| invalid("ACP workspace unavailable"))?;
    if !root.is_dir() || root.to_str().is_none_or(|path| path.trim() != path) {
        return Err(invalid(
            "ACP workspace must resolve to a directory with an unambiguous path",
        ));
    }
    Ok(root)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create(sessions: &mut Sessions, path: PathBuf) -> SessionId {
        sessions
            .create(Workspace::new(path, Vec::new(), &[]).unwrap(), None)
            .unwrap()
    }

    #[test]
    fn rejected_profile_write_keeps_the_previous_binding_and_the_next_selection() {
        let dir = tempfile::tempdir().unwrap();
        let initial = ProviderModelRef::new("provider", "initial");
        let next = ProviderModelRef::new("provider", "next");
        let mut sessions = Sessions::default();
        let id = create(&mut sessions, dir.path().to_owned());
        sessions.record(&id, Some("native".into()), None, &initial);
        sessions.select(&id, &next).unwrap();
        sessions.record(&id, None, None, &next);
        assert_eq!(sessions.selected(&id, &initial).unwrap(), next);
        let retry = sessions.admit(&id, RequestId::Number(1), false).unwrap();
        assert_eq!(retry.previous, Some(initial));
        assert_eq!(retry.bamboo_session.as_deref(), Some("native"));
    }

    #[test]
    fn workspace_and_request_reservations_last_through_cleanup() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        for name in ["a", "ab"] {
            std::fs::create_dir(root.join(name)).unwrap();
        }
        let mut sessions = Sessions::default();
        let a = create(&mut sessions, root.join("a"));
        let sibling = create(&mut sessions, root.join("ab"));
        let same = create(&mut sessions, root.join("ab/../a"));
        let parent = create(&mut sessions, root);
        let id = RequestId::Number;
        sessions.admit(&a, id(1), false).unwrap();
        assert!(sessions.admit(&sibling, id(1), false).is_err());
        assert!(sessions.admit(&sibling, id(2), true).is_err());
        for handle in [&a, &same, &parent] {
            assert!(sessions.admit(handle, id(2), false).is_err());
        }
        sessions.finish(&a, false);
        assert!(sessions.known_id(&a).is_none());
        assert!(sessions.admit(&same, id(3), false).is_err());
        sessions.admit(&sibling, id(3), false).unwrap();
        sessions.finish(&sibling, true);
        sessions.admit(&sibling, id(4), false).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn aliases_cannot_bypass_a_reservation_or_retarget_a_session() {
        use std::os::unix::fs::symlink;
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let alias = root.join("link");
        std::fs::create_dir(root.join("a")).unwrap();
        symlink(root.join("a"), &alias).unwrap();
        let mut sessions = Sessions::default();
        let a = create(&mut sessions, root.join("a"));
        let other = create(&mut sessions, alias.clone());
        sessions.admit(&a, RequestId::Number(1), false).unwrap();
        assert!(sessions.admit(&other, RequestId::Number(2), false).is_err());
        sessions.finish(&a, true);
        std::fs::remove_file(&alias).unwrap();
        symlink(root, &alias).unwrap();
        assert!(sessions.admit(&other, RequestId::Number(3), false).is_err());
    }
}

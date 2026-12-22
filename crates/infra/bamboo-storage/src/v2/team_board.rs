//! Small current-state board for one durable task tree. It never grants work,
//! tools or approval. Writes serialize with ancestry changes and preserve a
//! bounded audit trail without copying board text into Session snapshots.
use super::*;
use bamboo_domain::{ActorSession, SessionCallerReference};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Claim,
    Contract,
    Finding,
    Blocker,
    Evidence,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Note {
    pub author: String,
    pub author_created_at: DateTime<Utc>,
    pub key: String,
    pub text: String,
    pub kind: Kind,
    pub revision: u64,
    pub updated_at: DateTime<Utc>,
    pub withdrawn: bool,
}

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    Search {
        kind: Option<Kind>,
        query: Option<String>,
        after: Option<u64>,
    },
    History {
        key: String,
        after: Option<u64>,
    },
    Post {
        key: String,
        kind: Kind,
        text: String,
    },
    Edit {
        key: String,
        revision: u64,
        text: String,
    },
    Withdraw {
        key: String,
        revision: u64,
    },
}

#[derive(Clone, Serialize, Deserialize, PartialEq)]
struct Scope {
    root: String,
    birth: DateTime<Utc>,
    project: Option<String>,
    generation: u64,
}

#[derive(Serialize, Deserialize)]
struct Board {
    scope: Scope,
    revision: u64,
    current: BTreeMap<String, Note>,
    recent: VecDeque<Note>,
}

fn denied() -> io::Error {
    other_io_error("Team board identity or scope changed")
}

impl Board {
    fn apply(
        &mut self,
        actor: &SessionCallerReference,
        action: Action,
    ) -> io::Result<serde_json::Value> {
        use serde_json::json;
        let (key, expected, kind, text) = match action {
            Action::Search { kind, query, after } => {
                let q = query.unwrap_or_default();
                if q.len() > 256 {
                    return Err(other_io_error("Query exceeds 256 bytes"));
                }
                let q = q.to_lowercase();
                return Ok(page(
                    self.current.values().filter(|n| {
                        kind.is_none_or(|k| k == n.kind)
                            && (n.key.to_lowercase().contains(&q)
                                || n.text.to_lowercase().contains(&q))
                    }),
                    after,
                ));
            }
            Action::History { key, after } => {
                return Ok(page(self.recent.iter().filter(|n| n.key == key), after))
            }
            Action::Post { key, kind, text } => (key, None, Some(kind), Some(text)),
            Action::Edit {
                key,
                revision,
                text,
            } => (key, Some(revision), None, Some(text)),
            Action::Withdraw { key, revision } => (key, Some(revision), None, None),
        };
        if key.trim().is_empty()
            || key.len() > 128
            || key.chars().any(char::is_control)
            || text
                .as_ref()
                .is_some_and(|s| s.trim().is_empty() || s.len() > 2048)
        {
            return Err(other_io_error(
                "Expected a key (1-128 bytes) and nonempty text up to 2048 bytes",
            ));
        }
        let old = self.current.get(&key);
        if old.map(|n| n.revision) != expected {
            return Err(other_io_error(
                "Board revision conflict. Search again before changing this key",
            ));
        }
        if old.is_none() && self.current.len() >= 512 {
            return Err(other_io_error("Withdraw obsolete notes before adding more"));
        }
        if old.is_some_and(|n| {
            n.kind == Kind::Claim
                && (n.author != actor.session_id || n.author_created_at != actor.created_at)
        }) {
            return Err(other_io_error("Only the holder can change a claim"));
        }
        self.revision = self.revision.checked_add(1).ok_or_else(denied)?;
        let note = Note {
            key: key.clone(),
            author: actor.session_id.clone(),
            author_created_at: actor.created_at,
            kind: kind.or_else(|| old.map(|n| n.kind)).ok_or_else(denied)?,
            withdrawn: text.is_none(),
            text: text.unwrap_or_default(),
            revision: self.revision,
            updated_at: Utc::now(),
        };
        if note.withdrawn {
            self.current.remove(&key);
        } else {
            self.current.insert(key, note.clone());
        }
        self.recent.push_back(note.clone());
        if self.recent.len() > 512 {
            self.recent.pop_front();
        }
        Ok(json!({"note":note}))
    }
}

fn page<'a>(notes: impl Iterator<Item = &'a Note>, after: Option<u64>) -> serde_json::Value {
    let mut entries: Vec<_> = notes.filter(|n| n.revision > after.unwrap_or(0)).collect();
    entries.sort_by_key(|n| n.revision);
    let next = (entries.len() > 8).then(|| entries[7].revision);
    entries.truncate(8);
    serde_json::json!({"notes":entries,"next_after":next})
}

impl SessionStoreV2 {
    async fn board_scope(&self, caller: &SessionCallerReference) -> io::Result<Scope> {
        let root = &caller.root_session_id;
        validate_session_id(&caller.session_id)?;
        let mut current = self
            .peer_delivery_control_session(&caller.session_id, root)
            .await?;
        if !caller.matches_session(&current) || !current.allows_model_tool_execution("team_board") {
            return Err(denied());
        }
        let project = current.project_id_meta();
        loop {
            let actor = ActorSession::from_session(&current).map_err(|_| denied())?;
            if actor.root_actor_id != *root || actor.project_id != project || actor.spawn_depth > 64
            {
                return Err(denied());
            }
            let Some(id) = actor.parent_actor_id else {
                break;
            };
            validate_session_id(&id)?;
            let parent = self.peer_delivery_control_session(&id, root).await?;
            if current.parent_created_at != Some(parent.created_at)
                || parent.spawn_depth.checked_add(1) != Some(current.spawn_depth)
                || parent.created_at > current.created_at
            {
                return Err(denied());
            }
            current = parent;
        }
        Ok(Scope {
            root: root.clone(),
            birth: current.created_at,
            project,
            generation: current.conversation_revision(),
        })
    }

    async fn with_board<R: Send + 'static>(
        &self,
        caller: &SessionCallerReference,
        write: bool,
        apply: impl FnOnce(&mut Board) -> io::Result<R> + Send + 'static,
    ) -> io::Result<R> {
        let root = &caller.root_session_id;
        validate_session_id(root)?;
        let life = self.lock_session_lifecycle_shared().await?;
        let task = self.lock_runtime_task_sidecar_shared().await?;
        let tree = self.acquire_actor_tree_write_guard(root).await?;
        let scope = self.board_scope(caller).await?;
        let path = self
            .abs_path_from_rel(&Self::root_rel_path(root))
            .join("team-board.v1.json");
        tokio::task::spawn_blocking(move || {
            // Retain locks through publication even if the requesting turn is cancelled.
            let _guards = (life, task, tree);
            let loaded = match std::fs::symlink_metadata(&path) {
                Ok(m) if m.is_file() && m.len() <= 16 * 1024 * 1024 => {
                    Some(serde_json::from_slice::<Board>(&std::fs::read(&path)?)?)
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => None,
                _ => return Err(denied()),
            };
            let mut board = loaded
                .filter(|b| b.scope == scope)
                .unwrap_or_else(|| Board {
                    scope,
                    revision: 0,
                    current: BTreeMap::new(),
                    recent: VecDeque::new(),
                });
            let result = apply(&mut board)?;
            if write {
                durable_atomic_write_blocking(&path, &serde_json::to_vec(&board)?, |_| Ok(()))?;
            }
            Ok(result)
        })
        .await
        .map_err(io::Error::other)?
    }

    pub async fn team_notes(&self, caller: &SessionCallerReference) -> io::Result<Vec<Note>> {
        self.with_board(caller, false, |b| {
            Ok(std::mem::take(&mut b.current).into_values().collect())
        })
        .await
    }

    pub async fn team_board(
        &self,
        caller: &SessionCallerReference,
        action: Action,
    ) -> io::Result<serde_json::Value> {
        let write = !matches!(action, Action::Search { .. } | Action::History { .. });
        let actor = caller.clone();
        self.with_board(caller, write, move |b| b.apply(&actor, action))
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::Storage;
    fn post(kind: Kind) -> Action {
        Action::Post {
            key: "task/api".into(),
            kind,
            text: "cursor".into(),
        }
    }
    #[tokio::test]
    async fn team_board_revisions_isolate_roots_and_reject_stale_calls() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_owned()).await?;
        let root = Session::new("root", "m");
        let child = Session::new_child_of("child", &root, "m", "task");
        let sibling = Session::new_child_of("sibling", &root, "m", "task");
        let other = Session::new("other", "m");
        for s in [&root, &child, &sibling, &other] {
            store.save_session(s).await?;
        }
        let a = SessionCallerReference::from(&child);
        let b = SessionCallerReference::from(&sibling);
        let (x, y) = tokio::join!(
            store.team_board(&a, post(Kind::Claim)),
            store.team_board(&b, post(Kind::Claim))
        );
        assert_ne!(x.is_ok(), y.is_ok(), "{x:?} {y:?}");
        let (owner, peer) = if x.is_ok() { (&a, &b) } else { (&b, &a) };
        assert!(store.team_notes(&(&other).into()).await?.is_empty());
        let remove = || Action::Withdraw {
            key: "task/api".into(),
            revision: 1,
        };
        assert!(store.team_board(peer, remove()).await.is_err());
        store.team_board(owner, remove()).await?;
        store.team_board(peer, post(Kind::Finding)).await?;
        assert!(store.team_board(owner, remove()).await.is_err());
        store
            .team_board(
                owner,
                Action::Edit {
                    key: "task/api".into(),
                    revision: 3,
                    text: "new".into(),
                },
            )
            .await?;
        let result = store
            .team_board(
                peer,
                Action::Search {
                    kind: None,
                    query: Some("CURSOR".into()),
                    after: None,
                },
            )
            .await?;
        assert_eq!(result["notes"], serde_json::json!([]));
        let history = store
            .team_board(
                peer,
                Action::History {
                    key: "task/api".into(),
                    after: Some(1),
                },
            )
            .await?;
        assert_eq!(history["notes"].as_array().unwrap().len(), 3);
        let mut stale = a.clone();
        stale.created_at += chrono::Duration::seconds(1);
        assert!(store.team_notes(&stale).await.is_err());
        drop(store);
        let reopened = SessionStoreV2::new(home.path().to_owned()).await?;
        assert_eq!(reopened.team_notes(&(&root).into()).await?[0].text, "new");
        Ok(())
    }
}

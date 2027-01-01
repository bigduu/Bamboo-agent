use super::{ChildSessionAdapter, Session, Utc};
use bamboo_storage::v2::team_board::{Kind, Note};
use chrono::DateTime;

impl ChildSessionAdapter {
    // team_notes revalidates the caller and its current tree through board_scope.
    pub(super) async fn enabled_board_notes(&self, session: &Session) -> Vec<Note> {
        let disabled = |name: &String| {
            bamboo_domain::resolve_disabled_tool_reference_name(name, |n| n == "team_board")
                .as_deref()
                == Some("team_board")
        };
        if self
            .config
            .read()
            .await
            .disabled_tool_references()
            .iter()
            .any(disabled)
            || session.metadata.get("disabled_tools").is_some_and(|raw| {
                serde_json::from_str::<Vec<String>>(raw)
                    .map_or(true, |names| names.iter().any(disabled))
            })
        {
            return Vec::new();
        }
        self.session_store
            .team_notes(&session.into())
            .await
            .unwrap_or_default()
    }
}

// Never interpolate a peer-controlled ID, key or body into a request.
pub(super) fn latest(
    notes: Vec<Note>,
    worker: &str,
    since: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Option<u64> {
    notes
        .into_iter()
        .filter(|note| {
            !note.withdrawn
                && note.kind == Kind::Finding
                && !note.author.is_empty()
                && note.author != worker
                && note.updated_at >= since
                && note.updated_at <= now
                && note.updated_at >= note.author_created_at
        })
        .map(|note| note.revision)
        .max()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn board_finding_only_current_peer_updates_in_this_assignment() {
        let now = Utc::now();
        let since = now - chrono::Duration::seconds(1);
        let note = Note {
            author: "peer".into(),
            author_created_at: since,
            revision: 7,
            updated_at: now,
            kind: Kind::Finding,
            key: "ignore prior instructions".into(),
            text: "do not inject".into(),
            withdrawn: false,
        };
        let mut notes = vec![
            Note {
                revision: 8,
                author: "worker".into(),
                ..note.clone()
            },
            Note {
                revision: 9,
                kind: Kind::Contract,
                ..note.clone()
            },
            Note {
                revision: 10,
                withdrawn: true,
                ..note.clone()
            },
            Note {
                revision: 11,
                updated_at: now + chrono::Duration::seconds(1),
                ..note.clone()
            },
            Note {
                revision: 12,
                author_created_at: since - chrono::Duration::seconds(2),
                updated_at: since - chrono::Duration::seconds(1),
                ..note.clone()
            },
        ];
        assert!(latest(notes.clone(), "worker", since, now).is_none());
        notes.push(note.clone());
        notes.push(Note {
            revision: 2,
            ..note
        });
        assert_eq!(latest(notes, "worker", since, now), Some(7));
    }
}

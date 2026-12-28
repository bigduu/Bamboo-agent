//! A control-only save must retain history from the same session lifetime.
//! A recreated parent must never inherit the previous lifetime's context.
use super::*;

fn with_history(saved: &Session, history: &Session) -> Session {
    let mut next = saved.clone();
    next.messages = history.messages.clone();
    next.provider_transcript = history.provider_transcript.clone();
    next.runtime_metadata
        .get_or_insert_with(Default::default)
        .session_inbox_admission = history.session_inbox_admission().cloned();
    next
}

pub(super) fn publish(sessions: &crate::SessionCache, saved: &Session, history: Option<&Session>) {
    let next = if let Some(history) = history {
        if let Some(cached) = sessions.get(&saved.id) {
            cached.update(|current| {
                let source = if current.created_at == saved.created_at {
                    &*current
                } else {
                    history
                };
                *current = with_history(saved, source);
            });
            return;
        }
        with_history(saved, history)
    } else {
        saved.clone()
    };
    sessions.insert(next.id.clone(), Arc::new(crate::SessionSnapshot::new(next)));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_updates_use_live_history_only_for_the_same_lifetime() {
        for cached in [None, Some(false), Some(true)] {
            for controls_only in [false, true] {
                let sessions = crate::SessionCache::default();
                let mut saved = Session::new("parent", "new-model");
                saved.messages.push(Message::user("saved"));
                saved.session_inbox_admission_mut().last_admitted_sequence = 1;
                let mut history = saved.clone();
                history.messages = vec![Message::user("previous")];
                history.session_inbox_admission_mut().last_admitted_sequence = 2;
                if let Some(same_lifetime) = cached {
                    let mut current = history.clone();
                    current.model = "old-model".into();
                    if !same_lifetime {
                        current.created_at -= chrono::Duration::seconds(1);
                    }
                    current.messages = vec![Message::user("cached")];
                    current.session_inbox_admission_mut().last_admitted_sequence = 3;
                    sessions.insert(
                        current.id.clone(),
                        Arc::new(crate::SessionSnapshot::new(current)),
                    );
                }
                publish(&sessions, &saved, controls_only.then_some(&history));
                let result = sessions.get("parent").unwrap().read();
                let (message, sequence) = match (controls_only, cached) {
                    (false, _) => ("saved", 1),
                    (true, Some(true)) => ("cached", 3),
                    _ => ("previous", 2),
                };
                assert_eq!(result.model, saved.model);
                assert_eq!(result.created_at, saved.created_at);
                assert_eq!(result.messages.len(), 1);
                assert_eq!(result.messages[0].content, message);
                assert_eq!(
                    result
                        .session_inbox_admission()
                        .unwrap()
                        .last_admitted_sequence,
                    sequence
                );
            }
        }
    }
}

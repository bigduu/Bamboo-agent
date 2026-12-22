//! Transient image routing evidence for one inline round. No attachment,
//! message, provider error or configuration values enter the session event.
use std::{cell::RefCell, future::Future};

use bamboo_agent_core::{agent::events::ImageDispatch, AgentEvent};
use bamboo_llm::provider::CompletionDiagnostics;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

tokio::task_local! {
    static ROUND: RefCell<Observation>;
}

#[derive(Default)]
struct Observation {
    images: bool,
    chat: ImageDispatch,
    vision: ImageDispatch,
    current_chat: Option<CompletionDiagnostics>,
}

fn combine(previous: ImageDispatch, current: ImageDispatch) -> ImageDispatch {
    use ImageDispatch::*;
    match (previous, current) {
        (Failed, _) | (_, Failed) => Failed,
        (Attempted, _) | (_, Attempted) => Attempted,
        (Unknown, _) | (_, Unknown) => Unknown,
        (Held, _) | (_, Held) => Held,
        _ => NotAttempted,
    }
}

fn outcome(diagnostics: &CompletionDiagnostics, failed: bool) -> ImageDispatch {
    match diagnostics.transport_attempted() {
        Some(true) if failed => ImageDispatch::Failed,
        Some(true) => ImageDispatch::Attempted,
        Some(false) => ImageDispatch::Held,
        None => ImageDispatch::Unknown,
    }
}

impl Observation {
    fn finish_chat(&mut self) {
        if let Some(chat) = self.current_chat.take() {
            self.chat = combine(self.chat, outcome(&chat, false));
        }
    }
}

pub(crate) fn images(held: bool) {
    let _ = ROUND.try_with(|round| {
        let mut round = round.borrow_mut();
        round.images = true;
        if held {
            round.chat = combine(round.chat, ImageDispatch::Held);
        }
    });
}

pub(crate) fn hold_vision() {
    let _ = ROUND.try_with(|round| {
        let mut round = round.borrow_mut();
        round.images = true;
        round.vision = combine(round.vision, ImageDispatch::Held);
    });
}

/// Record a failed attempt even when the preparation deadline drops the
/// description future while the transport is pending. Start only after local
/// admission, so an insufficient model window never becomes a provider call.
pub(crate) struct VisionAttempt {
    diagnostics: CompletionDiagnostics,
    completed: bool,
}

impl VisionAttempt {
    pub(crate) fn begin(diagnostics: CompletionDiagnostics) -> Self {
        Self {
            diagnostics,
            completed: false,
        }
    }

    pub(crate) fn complete(mut self) {
        self.completed = true;
    }
}

impl Drop for VisionAttempt {
    fn drop(&mut self) {
        vision(&self.diagnostics, !self.completed);
    }
}

fn vision(diagnostics: &CompletionDiagnostics, failed: bool) {
    let _ = ROUND.try_with(|round| {
        let mut round = round.borrow_mut();
        round.images = true;
        round.vision = combine(round.vision, outcome(diagnostics, failed));
    });
}

pub(super) fn chat(diagnostics: &CompletionDiagnostics) {
    let _ = ROUND.try_with(|round| {
        let mut round = round.borrow_mut();
        round.finish_chat();
        round.current_chat = Some(diagnostics.clone());
    });
}

pub(in crate::runtime::runner) async fn observe<T>(
    session_id: &str,
    events: &mpsc::Sender<AgentEvent>,
    cancel: &CancellationToken,
    request: impl Future<Output = T>,
) -> T {
    ROUND
        .scope(RefCell::default(), async {
            let result = request.await;
            let event = ROUND.with(|round| {
                let mut round = round.borrow_mut();
                round.finish_chat();
                round.images.then(|| AgentEvent::ImageRequestStatus {
                    session_id: session_id.to_owned(),
                    run_id: None,
                    chat: round.chat,
                    vision: round.vision,
                })
            });
            if let Some(event) = event {
                let _ = cancel.run_until_cancelled(events.send(event)).await;
            }
            result
        })
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn image_request_status_is_local_to_one_round_and_unmanaged_is_unknown() {
        let (events, mut rx) = mpsc::channel(4);
        let cancel = CancellationToken::new();
        let request = |id, with_image| {
            observe(id, &events, &cancel, async move {
                if with_image {
                    images(false);
                    vision(&CompletionDiagnostics::default(), true);
                }
                tokio::task::yield_now().await;
                chat(&CompletionDiagnostics::default());
            })
        };
        tokio::join!(request("image", true), request("text", false));
        assert!(
            matches!(rx.try_recv().unwrap(),AgentEvent::ImageRequestStatus {
            session_id, chat: ImageDispatch::Unknown, vision: ImageDispatch::Unknown, ..
        } if session_id == "image")
        );
        assert!(rx.try_recv().is_err());
        assert_eq!(
            combine(ImageDispatch::Attempted, ImageDispatch::Held),
            ImageDispatch::Attempted
        );
        assert_eq!(
            combine(ImageDispatch::Failed, ImageDispatch::Attempted),
            ImageDispatch::Failed
        );
    }
}

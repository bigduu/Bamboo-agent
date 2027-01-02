use super::{CompletionDiagnostics, Mode};
use crate::provider::LLMError;
use crate::providers::common::request_overrides::ENDPOINT_CHAT_COMPLETIONS;
mod frames;
use serde_json::Value;

/// The first barrier governs replay. The latest transport observation
/// independently explains why a stream ended, even after a visible answer.
#[derive(Debug, Default)]
pub(super) struct ReplayState {
    blocked: Option<&'static str>,
    disconnected: bool,
    chat_tool: ChatToolStream,
}

/// Track one client call before normalization can drop an unnamed second
/// index. A usage trailer has no choices and cannot declare a cutoff.
#[derive(Debug, Default)]
enum ChatToolStream {
    #[default]
    Empty,
    Receiving(u64),
    Truncated,
    Ineligible,
}

impl ChatToolStream {
    fn observe(&mut self, frame: &Value) {
        let Some(choice) = frame["choices"].get(0) else {
            return;
        };
        if matches!(self, Self::Truncated | Self::Ineligible) {
            *self = Self::Ineligible;
            return;
        }
        if let Some(calls) = choice["delta"]["tool_calls"].as_array() {
            for call in calls {
                match (call["index"].as_u64(), &*self) {
                    (Some(index), Self::Empty) => *self = Self::Receiving(index),
                    (Some(index), Self::Receiving(first)) if index == *first => {}
                    _ => {
                        *self = Self::Ineligible;
                        return;
                    }
                }
            }
        }
        if !choice["finish_reason"].is_null() {
            *self = if choice["finish_reason"] == "length" && matches!(self, Self::Receiving(_)) {
                Self::Truncated
            } else {
                Self::Ineligible
            };
        }
    }
}

enum Replay {
    Private,
    Disconnected,
    Blocked(&'static str),
}

impl ReplayState {
    pub(super) fn private_chat_tool(&self) -> bool {
        matches!(self.chat_tool, ChatToolStream::Truncated) && self.blocked.is_none()
    }

    pub(super) fn block(&mut self, reason: &'static str) {
        self.blocked.get_or_insert(reason);
    }
}

impl CompletionDiagnostics {
    pub fn allows_private_stream_retry(&self) -> bool {
        self.private_stream_retry_block().is_none()
    }

    fn observes_replay(&self) -> bool {
        matches!(
            self.mode,
            Mode::AgentRound {
                private_retry: true,
                ..
            }
        )
    }

    pub fn private_stream_retry_block(&self) -> Option<&'static str> {
        if !self.observes_replay() {
            return Some("scope");
        }
        let state = self.state();
        if state.endpoint.is_none() || state.changed_protocol {
            Some("protocol")
        } else if state.provider_tool_seen {
            Some("provider_tool")
        } else if state.finish_reason.is_some() || state.messages_stopped {
            Some("terminal")
        } else {
            state.replay.blocked
        }
    }

    pub(super) fn observe_replay_event(&self, event: &str, value: &Value) {
        if !self.is_agent_round() {
            return;
        }
        let mut state = self.state();
        // Chat has no final snapshot of provider work. Use the same raw
        // frame checks for a length cutoff even without disconnect retries.
        let chat_recovery =
            state.endpoint == Some(ENDPOINT_CHAT_COMPLETIONS) && state.recovery_controls.is_some();
        if !self.observes_replay() && !chat_recovery {
            return;
        }
        state.replay.disconnected = false;
        // Once blocked, only a Chat error envelope needs another inspection.
        // Use the same strict wire classifier as before the first answer.
        if state.replay.blocked.is_some()
            && (state.endpoint != Some(ENDPOINT_CHAT_COMPLETIONS) || !value["error"].is_object())
        {
            return;
        }
        match frames::observe(state.endpoint, event, value) {
            Replay::Private if chat_recovery => state.replay.chat_tool.observe(value),
            Replay::Private => {}
            Replay::Disconnected => {
                state.replay.chat_tool = ChatToolStream::Ineligible;
                state.replay.disconnected = self.observes_replay();
            }
            Replay::Blocked(reason) => state.replay.block(reason),
        }
    }

    pub(crate) fn observe_body_error(&self, error: &reqwest::Error) {
        use std::error::Error;
        use std::io::ErrorKind;
        if !self.observes_replay() {
            return;
        }
        let mut source = error.source();
        while let Some(cause) = source {
            if cause.downcast_ref::<std::io::Error>().is_some_and(|e| {
                matches!(
                    e.kind(),
                    ErrorKind::UnexpectedEof
                        | ErrorKind::ConnectionReset
                        | ErrorKind::ConnectionAborted
                        | ErrorKind::TimedOut
                )
            }) {
                self.state().replay.disconnected = true;
                return;
            }
            source = cause.source();
        }
    }
}

impl LLMError {
    pub fn is_stream_disconnect(&self, diagnostics: Option<&CompletionDiagnostics>) -> bool {
        let Self::Stream(message) = self else {
            return false;
        };
        diagnostics.is_some_and(|d| d.state().replay.disconnected)
            || matches!(
                message.as_str(),
                "unexpected EOF"
                    | "connection reset by peer"
                    | "Chat Completions stream ended before a protocol terminal event"
                    | "OpenAI Responses stream ended before a protocol terminal event"
            )
    }
}

fn gateway_disconnect(reason: &str) -> bool {
    if matches!(reason, "unexpected EOF" | "connection reset by peer") {
        return true;
    }
    // An unprefixed TCP read error already contains ": " after the peer address.
    let reason = if reason.starts_with("connection lost mid-reply (") {
        reason
    } else if let Some((source, detail)) = reason.split_once(": ") {
        if source.len() > 64
            || !source
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphabetic)
            || !source
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            return false;
        }
        let source = source.to_ascii_lowercase();
        if [
            "auth",
            "invalid",
            "denied",
            "error",
            "forbidden",
            "request",
            "credential",
            "permission",
            "limit",
            "policy",
            "quota",
            "billing",
            "http",
        ]
        .iter()
        .any(|word| source.contains(word))
        {
            return false;
        }
        detail
    } else {
        reason
    };
    matches!(
        reason,
        "connection lost mid-reply (unexpected EOF)"
            | "connection lost mid-reply (connection reset by peer)"
    ) || transient_tcp_read(reason)
}

fn transient_tcp_read(reason: &str) -> bool {
    use std::net::SocketAddr;

    let Some((local, peer)) = reason
        .strip_prefix("connection lost mid-reply (read tcp ")
        .and_then(|s| {
            s.strip_suffix(": operation timed out)")
                .or_else(|| s.strip_suffix(": read: connection reset by peer)"))
        })
        .and_then(|s| s.split_once("->"))
    else {
        return false;
    };
    local.parse::<SocketAddr>().is_ok() && peer.parse::<SocketAddr>().is_ok()
}

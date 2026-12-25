use super::{CompletionDiagnostics, Mode};
use crate::provider::LLMError;
mod frames;
use serde_json::Value;

#[derive(Debug, Default, Clone, Copy)]
pub(super) enum Replay {
    #[default]
    Private,
    Disconnected,
    Blocked(&'static str),
}

impl Replay {
    pub(super) fn block(&mut self, reason: &'static str) {
        if !matches!(self, Self::Blocked(_)) {
            *self = Self::Blocked(reason);
        }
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
        } else if let Replay::Blocked(reason) = state.replay {
            Some(reason)
        } else {
            None
        }
    }

    pub(super) fn observe_replay_event(&self, event: &str, value: &Value) {
        if !self.observes_replay() {
            return;
        }
        let mut state = self.state();
        if matches!(state.replay, Replay::Blocked(_)) {
            return;
        }
        state.replay = frames::observe(state.endpoint, event, value);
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
                let mut state = self.state();
                if matches!(state.replay, Replay::Private) {
                    state.replay = Replay::Disconnected;
                }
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
        diagnostics.is_some_and(|d| matches!(d.state().replay, Replay::Disconnected))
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

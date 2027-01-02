//! One complete message, delivered either at creation or to an owned member.
//! The Host still authorizes the concrete recipient and owns the launch gate.
use super::{invalid, FacadeArgs, Projection, ReasoningEffort, ToolError, Value, DEFAULT_ROLE};
use std::num::NonZeroU32;

pub(crate) enum NormalizedCall {
    Chat(MemberMessage),
    Command {
        args: Value,
        projection: Option<Projection>,
    },
}

pub(crate) struct MemberMessage {
    pub body: String,
    pub recipient: Recipient,
}

pub(crate) enum Recipient {
    New(NewMember),
    Existing(String),
}

pub(crate) struct NewMember {
    pub role: String,
    pub write_paths: Option<Vec<String>>,
    pub max_total_secs: Option<NonZeroU32>,
    pub model: Option<String>,
    pub reasoning_effort: Option<ReasoningEffort>,
}

impl NormalizedCall {
    // The facade has already checked selectors, scope and model options.
    pub(super) fn chat(parsed: FacadeArgs) -> Result<Self, ToolError> {
        let body = parsed
            .message
            .filter(|message| !message.trim().is_empty())
            .ok_or_else(|| invalid("chat requires a non-empty complete message"))?;
        let recipient = match parsed.target {
            Some(target) => Recipient::Existing(target),
            None => Recipient::New(NewMember {
                role: parsed.role.unwrap_or_else(|| DEFAULT_ROLE.into()),
                write_paths: parsed.write_paths,
                max_total_secs: parsed.max_total_secs,
                model: parsed.model,
                reasoning_effort: parsed.reasoning_effort,
            }),
        };
        Ok(Self::Chat(MemberMessage { body, recipient }))
    }

    pub(crate) fn projection(&self) -> Option<Projection> {
        match self {
            Self::Chat(message) => Some(match &message.recipient {
                Recipient::New(new) if new.role != DEFAULT_ROLE => Projection::RoleChat,
                _ => Projection::Chat,
            }),
            Self::Command { projection, .. } => *projection,
        }
    }

    pub(crate) fn command(&self) -> Option<&Value> {
        match self {
            Self::Command { args, .. } => Some(args),
            Self::Chat(_) => None,
        }
    }

    // An omitted action means create only for the legacy interface.
    fn action(&self) -> Option<&str> {
        match self {
            Self::Command { args, projection } => args
                .get("action")
                .and_then(Value::as_str)
                .or_else(|| projection.is_none().then_some("create")),
            Self::Chat(_) => None,
        }
    }

    pub(crate) fn may_suspend(&self) -> bool {
        matches!(
            self,
            Self::Chat(_)
                | Self::Command {
                    projection: Some(Projection::ParentQuestionAsk),
                    ..
                }
        ) || matches!(
            self.action(),
            Some("create" | "run" | "wait" | "update" | "send_message")
        )
    }

    pub(crate) fn owns_launch(&self) -> bool {
        let Self::Command { args, .. } = self else {
            return true;
        };
        let auto = args.get("auto_run").and_then(Value::as_bool);
        match self.action() {
            Some("create") => auto.unwrap_or(true),
            Some("update") => auto.unwrap_or(false),
            Some("run" | "send_message") => true,
            _ => false,
        }
    }
}

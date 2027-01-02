//! Adapt validated member messages to the Host's atomic assignment and inbox operations.
use super::*;
use facade::{MemberMessage, Recipient};

impl<'a> ParsedSubAgentInvocation<'a> {
    pub(super) fn member_message(
        message: MemberMessage,
        ctx: &'a ToolCtx,
    ) -> Result<Self, ToolError> {
        let parent_session_id = ctx.require_session_id("SubAgent")?;
        // A first delivery is the assignment itself. Opening an empty session
        // and sending a second message would allow an unassigned run or a
        // durable orphan if the caller cancelled between the two operations.
        let MemberMessage { body, recipient } = message;
        let parsed = match recipient {
            Recipient::Existing(target) => SubAgentArgs::ContinueChat {
                target,
                message: body,
            },
            Recipient::New(options) => SubAgentArgs::Create(CreateRequest {
                title: Some(child_session::chat_title(&body)),
                responsibility: Some(child_session::CHAT_RESPONSIBILITY.into()),
                prompt: body,
                subagent_type: Some(options.role),
                write_paths: options.write_paths,
                max_total_secs: options.max_total_secs,
                model: options.model,
                reasoning_effort: options.reasoning_effort,
                description: String::new(),
                workspace: None,
                auto_run: None,
                wait: None,
                lifecycle: None,
                name: None,
                context: None,
                fork_last_messages: None,
                context_packet: None,
            }),
        };
        Ok(Self {
            parent_session_id,
            parsed,
            report_args: None,
            has_result_selectors: false,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn member_message_preserves_assignment_bytes_and_binds_recipient_before_launch() {
        let mut ctx = ToolCtx::none("call");
        ctx.session_id = Some("parent".into());
        let body = "  Follow the documented contract. 🪷\n\n  Keep the final newline.\n";
        for target in [None, Some("direct"), Some("prior/1234567890abcdef")] {
            let input = match target {
                Some(id) => json!({"target": id, "message":body}),
                None => json!({"message":body, "write_paths":["src/lib.rs"], "max_total_secs":37}),
            };
            let call = facade::normalize(input).unwrap();
            assert!(call.may_suspend() && call.owns_launch());
            assert!(call.command().is_none());
            let NormalizedCall::Chat(message) = call else {
                panic!("expected member message")
            };
            let parsed = ParsedSubAgentInvocation::member_message(message, &ctx).unwrap();
            assert_eq!(parsed.parent_session_id, "parent");
            assert_eq!(parsed.parsed.serializes_launch(), target.is_some());
            match (parsed.parsed, target) {
                (SubAgentArgs::Create(start), None) => {
                    assert_eq!(start.title, Some(child_session::chat_title(body)));
                    assert_eq!(start.prompt, body);
                    assert_eq!(
                        start.responsibility.as_deref(),
                        Some(child_session::CHAT_RESPONSIBILITY)
                    );
                    assert_eq!(start.write_paths.unwrap(), ["src/lib.rs"]);
                    assert_eq!(start.max_total_secs.unwrap().get(), 37);
                    assert!(start.fork_last_messages.is_none() && start.context_packet.is_none());
                    assert!(start.wait.is_none() && start.auto_run.is_none());
                }
                (SubAgentArgs::ContinueChat { target, message }, Some(id)) => {
                    assert_eq!(target, id);
                    assert_eq!(message, body);
                }
                _ => panic!("changed recipient"),
            }
        }
    }

    #[test]
    fn member_message_cannot_enter_through_a_legacy_command_or_detach_from_context() {
        let ctx = ToolCtx::none("call");
        let NormalizedCall::Chat(message) = facade::normalize(json!({"message":"hello"})).unwrap()
        else {
            panic!()
        };
        assert!(ParsedSubAgentInvocation::member_message(message, &ctx).is_err());
        assert!(serde_json::from_value::<SubAgentArgs>(
            json!({"action":"continue_chat","target":"x","message":"hello"})
        )
        .is_err());
        for invalid in [
            json!({"message":"   "}),
            json!({"message":"", "target":"child"}),
            json!({"message":"act", "target":"child","interrupt_running":true}),
            json!({"intent":"chat","message":"act","auto_run":false}),
            json!({"intent":"chat","message":"act","action":"run"}),
        ] {
            assert!(facade::normalize(invalid).is_err());
        }
    }

    #[test]
    fn only_launching_commands_and_member_messages_own_the_launch_gate() {
        for (input, suspend, launch) in [
            (json!({"prompt":"work"}), true, true),
            (json!({"action":"create","auto_run":false}), true, false),
            (json!({"action":"update","auto_run":true}), true, true),
            (json!({"action":"update"}), true, false),
            (
                json!({"action":"send_message","auto_run":false}),
                true,
                true,
            ),
            (
                json!({"intent":"ask_parent","message":"which?"}),
                true,
                false,
            ),
            (json!({"intent":"wait"}), true, false),
            (json!({"intent":"inspect"}), false, false),
            (
                json!({"intent":"control","target":"child","message":"cancel"}),
                false,
                false,
            ),
            (
                json!({"intent":"control","target":"child","message":"retry"}),
                true,
                true,
            ),
            (
                json!({"reply_to":"request_123","message":"yes"}),
                false,
                false,
            ),
        ] {
            let call = facade::normalize(input.clone()).unwrap();
            assert_eq!(
                (call.may_suspend(), call.owns_launch()),
                (suspend, launch),
                "{input}"
            );
        }
    }
}

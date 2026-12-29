mod coordinator_reads {
    use super::*;
    use bamboo_domain::{FunctionCall, ToolCall};
    use serde_json::json;

    const RECEIPT: &str = "Host observed ";

    fn fixture(count: usize) -> (Session, Session) {
        assignment(count, None)
    }

    fn assignment(count: usize, follow: Option<&str>) -> (Session, Session) {
        let root = Session::new("root", "model");
        let mut parent = Session::new_child_of("parent", &root, "model", "Worker");
        parent.set_subagent_type("worker");
        parent
            .metadata
            .insert("spawned_by".into(), "SubAgent".into());
        parent.add_message(Message::user("Delegate the independent check."));
        let paths: Vec<_> = (0..count).map(|i| format!("/private/item{i}")).collect();
        let task = format!("Read {}", paths.join(" "));
        let call = |id: &str, name: &str, args: serde_json::Value| ToolCall {
            id: id.into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: name.into(),
                arguments: args.to_string(),
            },
        };
        parent.add_message(Message::assistant(
            "",
            Some(vec![call(
                "dispatch",
                "SubAgent",
                json!({"role":"explorer","message":task}),
            )]),
        ));
        let mut child =
            crate::session_app::child_session::named_profile::test_explorer(&parent, &task);
        child
            .metadata
            .insert("spawned_by".into(), "SubAgent".into());
        child.advance_child_launch_generation().unwrap();
        child.set_host_run_id("run");
        let mut launch = Message::tool_result(
            "dispatch",
            json!({"actor_id":child.id,"observed_status":"running_in_background"}).to_string(),
        );
        launch.metadata = Some(json!({"tool_name":"SubAgent"}));
        parent.add_message(launch);
        if let Some(text) = follow {
            use bamboo_domain::{
                SessionMessageContent, SessionMessageId, SessionMessageKind, SessionMessageSource,
            };
            parent.add_message(Message::assistant(
                "",
                Some(vec![call(
                    "reuse",
                    "SubAgent",
                    json!({"target":child.id,"message":text}),
                )]),
            ));
            let peer = SessionMessageEnvelope {
                id: SessionMessageId::new(),
                source: SessionMessageSource::Session {
                    session_id: parent.id.clone(),
                },
                target_session_id: child.id.clone(),
                kind: SessionMessageKind::PeerMessage,
                body: SessionMessageBody::Content(SessionMessageContent::text(text)),
                created_at: chrono::Utc::now(),
                thread_id: None,
                in_reply_to: None,
                attempt: None,
                correlation_id: None,
            };
            child.add_message(peer.to_provider_message().unwrap());
            let mut queued = Message::tool_result("reuse",
                json!({"actor_id":child.id,"observed_status":"queued","delivery_message_id":peer.id}).to_string());
            queued.metadata = Some(json!({"tool_name":"SubAgent"}));
            parent.add_message(queued);
            child.session_inbox_admission_mut().record(peer.id, 1);
        }
        let batch = paths
            .iter()
            .enumerate()
            .map(|(i, p)| call(&format!("read{i}"), "Read", json!({"file_path":p})))
            .collect();
        child.add_message(Message::assistant("", Some(batch)));
        for i in (0..count).rev() {
            let mut result = Message::tool_result(format!("read{i}"), "private-data");
            result.metadata =
                Some(json!({"tool_name":"Read","success":true,"direct_read_activation":"run"}));
            child.add_message(result);
        }
        child.add_message(Message::assistant("Finding A", None));
        child.set_last_run_status("completed");
        ChildCompletionSource::prepare(&mut child, "run", &Default::default());
        (parent, child)
    }

    fn notice(parent: &Session, child: &Session, remaining: usize) -> Message {
        let completion = typed_test_completion(child);
        let answer = completion
            .source
            .as_ref()
            .and_then(|s| s.result(child, parent));
        let projection = sealed_child_report(&completion, child, parent);
        completed_child_notice(
            parent,
            Some(child),
            &completion,
            remaining,
            answer.as_deref(),
            projection.as_ref(),
        )
    }

    #[test]
    fn coordinator_reads_fail_closed_for_unmatched_or_stale_inputs() {
        for case in [
            "duplicate",
            "missing",
            "failed",
            "partial",
            "foreign",
            "old",
            "lost dispatch",
            "role",
            "same path",
            "same id",
            "offset",
            "mixed batch",
            "truncated answer",
            "wrong parent",
            "cancelled",
            "new assignment",
            "resident",
            "too long",
            "compressed",
        ] {
            let (mut parent, mut child) = fixture(3);
            let start = child.messages.len() - 5;
            match case {
                "duplicate" => child.messages[start + 1].tool_call_id = Some("read0".into()),
                "missing" => {
                    child.messages.remove(start + 1);
                }
                "failed" => child.messages[start + 1].tool_success = Some(false),
                "partial" => child.messages[start + 1].content = "[TRUNCATED]".into(),
                "foreign" => {
                    child.messages[start].tool_calls.as_mut().unwrap()[1]
                        .function
                        .arguments = json!({"file_path":"other"}).to_string()
                }
                "old" => {
                    child.messages[start + 1].metadata.as_mut().unwrap()["direct_read_activation"] =
                        json!("older")
                }
                "lost dispatch" => parent.messages.last_mut().unwrap().tool_success = Some(false),
                "role" => parent.set_subagent_type("explorer"),
                "same path" => {
                    child.messages[start].tool_calls.as_mut().unwrap()[1]
                        .function
                        .arguments = json!({"file_path":"/private/item0"}).to_string()
                }
                "same id" => {
                    child.messages[start].tool_calls.as_mut().unwrap()[1].id = "read0".into()
                }
                "offset" => {
                    child.messages[start].tool_calls.as_mut().unwrap()[1]
                        .function
                        .arguments = json!({"file_path":"/private/item1","offset":1}).to_string()
                }
                "mixed batch" => {
                    child.messages[start].tool_calls.as_mut().unwrap()[1]
                        .function
                        .name = "other".into()
                }
                "truncated answer" => {
                    child.messages.last_mut().unwrap().metadata =
                        Some(json!({"output_truncated":true}))
                }
                "wrong parent" => child.parent_created_at = None,
                "cancelled" => child.cancel_child_launch_generation(),
                "new assignment" => parent.add_message(Message::user("changed scope")),
                "resident" => {
                    parent
                        .metadata
                        .insert("lifecycle".into(), "resident".into());
                }
                "too long" => child.messages.last_mut().unwrap().content = "z".repeat(513),
                _ => child.messages[start + 1].compressed = true,
            }
            ChildCompletionSource::prepare(&mut child, "run", &Default::default());
            assert!(
                !notice(&parent, &child, 0).content.contains(RECEIPT),
                "{case}"
            );
        }
        let (parent, child) = fixture(5);
        assert!(!notice(&parent, &child, 0).content.contains(RECEIPT));
    }

    #[test]
    fn coordinator_reads_do_not_attribute_an_older_batch_to_a_queued_followup() {
        for follow in [None, Some("Check /private/item0")] {
            let (mut parent, child) = assignment(1, follow);
            assert!(notice(&parent, &child, 0).content.contains(RECEIPT));
            parent.add_message(Message::assistant(
                "",
                Some(vec![ToolCall {
                    id: "next".into(),
                    tool_type: "function".into(),
                    function: FunctionCall {
                        name: "SubAgent".into(),
                        arguments: json!({"target":child.id,"message":"Check other data"})
                            .to_string(),
                    },
                }]),
            ));
            for status in [
                "queued",
                "message_queued",
                "message_delivered_live",
                "activation_pending",
            ] {
                let mut queued = Message::tool_result("next",
                    json!({"actor_id":child.id,"observed_status":status,"delivery_message_id":"next-task"}).to_string());
                queued.metadata = Some(json!({"tool_name":"SubAgent"}));
                parent.add_message(queued);
                assert!(
                    !notice(&parent, &child, 0).content.contains(RECEIPT),
                    "{status}"
                );
                parent.messages.pop();
            }
        }
    }

    #[test]
    fn coordinator_reads_reuse_requires_current_admitted_task_not_initial_scope() {
        let (mut parent, child) = assignment(2, Some("Now check /private/item0 /private/item1"));
        assert!(notice(&parent, &child, 0).content.contains(RECEIPT));
        parent.messages.last_mut().unwrap().tool_success = Some(false);
        assert!(!notice(&parent, &child, 0).content.contains(RECEIPT));
        let (parent, child) = assignment(2, Some("Now check /private/item0"));
        assert!(!notice(&parent, &child, 0).content.contains(RECEIPT));
    }

    #[test]
    fn coordinator_reads_show_only_bound_counts_without_validating_conclusions() {
        for count in 1..=4 {
            let (parent, child) = fixture(count);
            for remaining in [0, 1] {
                let mut msg = notice(&parent, &child, remaining);
                let completion = typed_test_completion(&child);
                let result = completion.source.as_ref().unwrap().result(&child, &parent);
                let mut projection = sealed_child_report(&completion, &child, &parent).unwrap();
                let mut envelope =
                    child_completion_envelope(&completion, child.created_at, result, &msg);
                assert!(bound_typed_child_delivery(
                    &mut envelope,
                    &mut msg,
                    &mut projection,
                    &completion,
                    remaining,
                ));
                assert!(fits_child_result_budget(&envelope));
                let msg = envelope.to_provider_message().unwrap();
                assert!(
                    msg.content.contains(&format!("{RECEIPT}{count} ")),
                    "count {count}"
                );
                assert!(msg.content.contains("unverified"));
                assert!(!msg.content.contains(READ_RECEIPT_PREFIX));
                assert!(!msg.content.contains("private"));
                assert!(msg
                    .metadata
                    .as_ref()
                    .unwrap()
                    .get("child_report_validated")
                    .is_none());
                assert!(fits_child_result_budget(&msg));
            }
        }
    }
}

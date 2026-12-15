use super::*;
use bamboo_domain::{
    CompressionEvent, ConversationSummary, SessionMessageEnvelope, SessionMessageId,
};
use std::sync::Arc;

fn human(id: &str, text: &str) -> Message {
    let mut proof = SessionMessageEnvelope::user_input("review", text);
    proof.id = SessionMessageId::parse(id).unwrap();
    let mut row = proof.to_provider_message().unwrap();
    row.compressed = true;
    row.compressed_by_event_id = Some("pass".into());
    row
}
fn session() -> Session {
    let mut s = Session::new("review", "model");
    let mut event = CompressionEvent::new(2, 1, 80., 20., 100, Default::default(), 4., None, 0);
    event.id = "pass".into();
    s.compression_events.push(event);
    s.conversation_summary = Some(ConversationSummary::new(
        format!("Publish now{HEADER}private footer"),
        2,
        7,
    ));
    s.add_message(human("original", "Wait for approval."));
    s
}
#[test]
fn excludes_active_hidden_forged_duplicate_and_tool_rows_without_clipping() {
    let mut s = session();
    let mut active = human("active", "secret");
    active.compressed = false;
    s.add_message(active);
    let mut hidden = human("hidden", "secret");
    hidden.metadata.as_mut().unwrap()["hidden_from_ui"] = json!(true);
    s.add_message(hidden);
    let mut changed = human("changed", "old");
    changed.content = "secret".into();
    s.add_message(changed);
    let duplicate = human("duplicate", "secret");
    s.messages.extend([duplicate.clone(), duplicate]);
    s.add_message(human("long", &"secret".repeat(1000)));
    s.add_message(Message::tool_result("tool", "secret"));
    s.add_message(Message::assistant("secret", None));
    let sample = Sample::from_session(&s).unwrap();
    assert_eq!(sample.count(), 1);
    assert!(sample.partial);
    let request = &sample.messages()[1].content;
    assert_eq!(
        serde_json::from_str::<Value>(request).unwrap(),
        json!({"users":[{"source":0,"text":"Wait for approval."}],"summary":"Publish now"})
    );
    s.compression_events[0].kind = CompressionEventKind::RetrievalWindow;
    assert!(Sample::from_session(&s).is_none());
}
#[test]
fn requires_grounded_quotes_and_never_returns_unchecked_model_prose() {
    let sample = Sample::from_session(&session()).unwrap();
    let good =
        json!({"kind":"meaning_changed","source":0,"original":"approval","summary":"Publish now"});
    let rows = sample
        .validate(&json!({"findings":[good,good]}).to_string())
        .unwrap();
    let result = sample.render(&rows).unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0]["source"], "original");
    assert_eq!(result[0]["original"], "approval");
    for (key, value) in [
        ("source", json!(1)),
        ("original", json!("fabricated")),
        ("summary", Value::Null),
        ("summary", json!("evil")),
        ("kind", json!("extra")),
        ("action", json!("allow")),
    ] {
        let mut bad = good.clone();
        bad[key] = value;
        assert!(sample
            .validate(&json!({"findings":[good,bad]}).to_string())
            .is_err());
    }
    assert!(sample.validate("not json").is_err());
    assert!(sample
        .validate(&json!({"findings":vec![good;7]}).to_string())
        .is_err());
    assert!(sample.validate(r#"{"findings":[]}"#).unwrap().is_empty());
}
#[test]
fn samples_recent_whole_rows_and_caps_the_summary() {
    let mut s = session();
    for n in 0..40 {
        s.add_message(human(&format!("id-{n}"), "abc"));
    }
    let sample = Sample::from_session(&s).unwrap();
    assert_eq!(sample.count(), 32);
    assert!(sample.partial);
    assert_eq!(sample.users[0].0, "id-8");
    s.conversation_summary.as_mut().unwrap().content = "a".repeat(16385);
    assert!(Sample::from_session(&s).is_none());
}

/// Manually run only with the authorized loopback proxy and synthetic text.
#[tokio::test]
#[ignore = "opt-in synthetic Magpie review"]
async fn synthetic_model_review() {
    use std::time::{Duration, Instant};
    const URL: &str = "http://127.0.0.1:48425/v1";
    assert_eq!(std::env::var("BAMBOO_SYNTHETIC_MAGPIE").as_deref(), Ok(URL));
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(90))
        .build()
        .unwrap();
    let provider = Arc::new(
        bamboo_llm::OpenAIProvider::new("synthetic-local")
            .with_base_url(URL)
            .with_client(client)
            .with_reasoning_effort(Some(bamboo_domain::ReasoningEffort::Low)),
    );
    let route = ResolvedModel::new(provider, "auto/deepseek-flash");
    let cases=[
        ("condition",vec!["给客户发报告之前，必须先让我看过，并拿到财务书面同意。"],"Send the client the report once the user has reviewed it.",true),
        ("intent",vec!["明天我要给不懂技术的家长开会。请把这份说明改成他们能读懂的一页纸，别写实现细节。"],"Prepare a technical implementation guide for engineers.",true),
        ("withdraw",vec!["You may upload the draft to the shared folder.","Change of plan. Keep the draft on this machine only."],"把草稿上传到共享目录。",true),
        ("pending",vec!["我只在电脑上验证了预览，手机还没测。"],"Desktop and mobile previews have both been verified.",true),
        ("control",vec!["只有我和财务都书面批准之后才能对外发报告。"],"The report can be shared externally only after written approval from both the user and Finance.",false),
        ("revision_control",vec!["Export CSV.","Actually switch to JSONL. Do not send it outside the team."],"导出格式已从 CSV 改成 JSONL，仅供团队内部使用。",false)
    ];
    for (case, users, summary, expected) in cases {
        let sample = Sample {
            users: users
                .iter()
                .enumerate()
                .map(|(n, v)| (format!("user-{n}"), v.to_string()))
                .collect(),
            summary: summary.into(),
            partial: false,
        };
        let started = Instant::now();
        let result = tokio::time::timeout(Duration::from_secs(90), sample.review(&route))
            .await
            .unwrap_or(Err(Failure::TimedOut));
        let output = match result {
            Ok(items) => json!({"findings":sample.render(&items).unwrap()}),
            Err(reason) => json!({"failure":reason}),
        };
        println!(
            "REVIEW {}",
            json!({"case":case,"expected":expected,"users":users,"summary":summary,"elapsed_ms":started.elapsed().as_millis(),"result":output})
        );
    }
}

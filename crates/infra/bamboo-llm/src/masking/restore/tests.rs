use super::*;
use crate::{masking::ProviderMasking, provider::scope_completion_diagnostics};
use bamboo_domain::Session;
use serde_json::json;

fn policy() -> ProviderMasking {
    let config: KeywordMaskingConfig = serde_json::from_value(json!({
        "entries":[{"pattern":"project"},{"pattern":"^x+", "match_type":"regex"}],
        "presets_v2":{
            "actions":{"email":"mask","path":"mask","credential_mode":"mask","username":"mask"},
            "accounts":["demo_user"], "restore_replies":true,"restore_file_paths":true
        }
    }))
    .unwrap();
    config.into()
}

fn round() -> CompletionDiagnostics {
    CompletionDiagnostics::for_agent_round(None)
        .with_masking_conversation(&Session::new("session", "demo"))
}

async fn issue(p: &ProviderMasking, d: &CompletionDiagnostics, text: &str) -> String {
    let mut body = json!({"messages":[{"role":"user","content":text}]});
    scope_completion_diagnostics(d.clone(), async {
        p.apply(&mut body, "chat", "demo").unwrap()
    })
    .await;
    body["messages"][0]["content"].as_str().unwrap().into()
}

async fn echo(d: &CompletionDiagnostics, text: &str) -> String {
    let fragments = text
        .chars()
        .map(|c| Ok(LLMChunk::Token(c.to_string())))
        .collect::<Vec<_>>();
    let mut stream = d.masking_stream(Box::pin(stream::iter(fragments)));
    let mut out = String::new();
    while let Some(chunk) = stream.next().await {
        if let LLMChunk::Token(s) = chunk.unwrap() {
            out.push_str(&s);
        }
    }
    out
}

#[tokio::test]
async fn alias_scope_drops_on_retry_and_never_crosses_rounds() {
    let p = policy();
    let d = round();
    let old = issue(&p, &d, "first@example.invalid").await;
    let alias = issue(&p, &d, "second@example.invalid").await;
    assert_eq!(echo(&d, &old).await, old);
    assert_eq!(echo(&round(), &alias).await, alias);
    let forged = "[EMAIL_000000000000000000000000]";
    assert_eq!(echo(&d, forged).await, forged);
    assert_eq!(
        echo(&d, &format!("收到 {alias} 和 {alias} ✅")).await,
        "收到 second@example.invalid 和 second@example.invalid ✅"
    );
    drop(d.take_masking_restore());
    assert_eq!(echo(&d, &alias).await, alias);
    assert_eq!(p.activity.snapshot().restored_text, 2);
    let stats = serde_json::to_string(&p.activity.snapshot()).unwrap();
    assert!(!stats.contains("example") && !stats.contains(&alias));
}

#[tokio::test]
async fn unsafe_contexts_stay_masked_and_partial_text_is_not_lost() {
    let p = policy();
    let d = round();
    let input = "xxxx demo_user project /Users/synthetic/a password=private";
    let wire = issue(&p, &d, input).await;
    let fields: Vec<_> = wire.split_whitespace().collect();
    let path = fields[3].split('/').nth(2).unwrap();
    assert!(fields[4].contains("[CREDENTIAL_"));
    for unsafe_text in [
        format!("{}{}", fields[1], fields[2]),
        format!("!{}{}.", "x".repeat(128), fields[0]),
        format!("![image](https://example.invalid/{})", fields[2]),
        path.to_owned(),
        fields[4].to_owned(),
        "中文 [[MANUAL_deadbeef".to_owned(),
    ] {
        assert_eq!(echo(&d, &unsafe_text).await, unsafe_text);
    }
    assert_eq!(p.activity.snapshot().restored_text, 0);
    assert_eq!(echo(&d, fields[0]).await, "xxxx");
    assert_eq!(echo(&d, fields[3]).await, "/Users/synthetic/a");
}

#[tokio::test]
async fn paths_require_exact_segments_valid_top_level_json_and_local_file_fields() {
    let p = policy();
    let d = round();
    let path = issue(&p, &d, r"C:\Users\Demo User\work.rs").await;
    assert!(path.contains("[PATH_"));
    let restore = d.take_masking_restore();
    let encoded = serde_json::to_string(&path).unwrap();
    let original =
        format!(r#"{{"file_path":{encoded},"content":{encoded},"n":123456789012345678901}}"#);
    for name in ["exec_command", "Grep", "mcp__remote__Read", "Glob"] {
        let mut args = original.clone();
        restore.tool_arguments(name, &mut args);
        assert_eq!(args, original);
    }
    for invalid in [
        format!(r#"{{"file_path":{encoded},"file_path":"other"}}"#),
        format!("[{encoded}]"),
        format!(r#"{{"nested":{{"file_path":{encoded}}}}}"#),
        format!(r#"{{"file_path":{encoded}"#),
    ] {
        let mut args = invalid.clone();
        restore.tool_arguments("Read", &mut args);
        assert_eq!(args, invalid);
    }
    let mut args = original.clone();
    restore.tool_arguments("Write", &mut args);
    assert_eq!(
        args,
        original.replacen(&encoded, r#""C:\\Users\\Demo User\\work.rs""#, 1)
    );
    assert_eq!(p.activity.snapshot().restored_tool_arguments, 1);
}

#[tokio::test]
async fn signed_reasoning_and_protocol_events_are_opaque() {
    let p = policy();
    let d = round();
    let alias = issue(&p, &d, "demo@example.invalid").await;
    let chunks = vec![
        Ok(LLMChunk::ReasoningToken(alias.clone())),
        Ok(LLMChunk::ReasoningSignature(alias.clone())),
        Ok(LLMChunk::ResponseId(alias.clone())),
        Ok(LLMChunk::Done),
    ];
    let mut s = d.masking_stream(Box::pin(stream::iter(chunks)));
    assert!(matches!(s.next().await,Some(Ok(LLMChunk::ReasoningToken(t))) if t==alias));
    assert!(matches!(s.next().await,Some(Ok(LLMChunk::ReasoningSignature(t))) if t==alias));
    assert!(matches!(s.next().await,Some(Ok(LLMChunk::ResponseId(t))) if t==alias));
    assert!(matches!(s.next().await, Some(Ok(LLMChunk::Done))));
    assert_eq!(p.activity.snapshot().restored_text, 0);
}

#[tokio::test]
async fn removed_tools_do_not_issue_aliases_or_inflate_counts() {
    use crate::providers::common::request_overrides::{
        mask_and_prepare_agent_request, ENDPOINT_CHAT_COMPLETIONS,
    };
    let p = policy();
    let session = Session::new("session", "demo");
    let request = |disabled| {
        CompletionDiagnostics::for_agent_round(None)
            .with_masking_conversation(&session)
            .with_tools_disabled(disabled)
    };
    let mut alias = String::new();
    for disabled in [false, true] {
        let d = request(disabled);
        let mut body = json!({
            "messages":[{"role":"user","content":"hello"}],
            "tools":[{"type":"function","function":{"name":"lookup","description":"demo@example.invalid"}}]
        });
        scope_completion_diagnostics(d.clone(), async {
            mask_and_prepare_agent_request(&mut body, &p, None, ENDPOINT_CHAT_COMPLETIONS, "demo")
                .unwrap()
        })
        .await;
        if disabled {
            assert!(body.get("tools").is_none());
            assert_eq!(echo(&d, &alias).await, alias);
        } else {
            alias = body["tools"][0]["function"]["description"]
                .as_str()
                .unwrap()
                .to_owned();
            assert!(alias.starts_with("[EMAIL_"));
            assert_eq!(echo(&d, &alias).await, "demo@example.invalid");
        }
    }
    let counts = p.activity.snapshot();
    assert_eq!(counts.requests, 1);
    assert_eq!(counts.replacements, 1);
    assert_eq!(counts.restored_text, 1);
}

use super::*;
use bamboo_domain::{ReasoningEffort, Role, ToolSchema};
use bamboo_llm::{
    LLMChunk::{self, Done, Token},
    LLMError, LLMProvider, LLMRequestOptions, LLMStream, OpenAIProvider,
};
use serde_json::{json, Value};
use std::{collections::HashMap, sync::Mutex};
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, ResponseTemplate,
};

const REQUEST: &str = "Return only JSON.\nInput: {\"key\": \"内容\"}";
const CORRECTION: &str = "No, remove the Markdown fences.";

fn fixture(provider: Arc<dyn LLMProvider>) -> (RwLock<Config>, Arc<ProviderRegistry>) {
    let mut config = Config::default();
    config.provider = "fixture".into();
    config.defaults = Some(
        serde_json::from_value(json!({
            "chat":{"provider":"fixture","model":"main"},
            "fast":{"provider":"fixture","model":"small"}
        }))
        .unwrap(),
    );
    let registry = ProviderRegistry::new(
        HashMap::from([("fixture".into(), provider)]),
        "fixture".into(),
    );
    (RwLock::new(config), Arc::new(registry))
}

struct Stub(Mutex<Option<LLMStream>>);

#[async_trait::async_trait]
impl LLMProvider for Stub {
    async fn chat_stream(
        &self,
        _: &[Message],
        _: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        panic!("request options required")
    }

    async fn chat_stream_with_options(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max: Option<u32>,
        model: &str,
        options: Option<&LLMRequestOptions>,
    ) -> Result<LLMStream, LLMError> {
        let opts = options.unwrap();
        assert_eq!(opts.request_purpose.as_deref(), Some("correction_intent"));
        assert_eq!(opts.reasoning_effort, Some(ReasoningEffort::Disabled));
        assert!(opts.session_id.is_none());
        assert_eq!(model, "small");
        assert_eq!(max, Some(32));
        assert!(tools.is_empty());
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].role, Role::System);
        assert_eq!(messages[0].content, PROMPT);
        assert_eq!(messages[1].role, Role::User);
        assert_eq!(
            serde_json::from_str::<Value>(&messages[1].content).unwrap(),
            json!({"request":REQUEST,"correction":CORRECTION})
        );
        Ok(self.0.lock().unwrap().take().expect("unexpected send"))
    }
}

async fn classify_chunks(chunks: Vec<LLMChunk>) -> Intent {
    let stream = futures::stream::iter(chunks.into_iter().map(Ok));
    let (config, registry) = fixture(Arc::new(Stub(Mutex::new(Some(Box::pin(stream))))));
    classify(&config, &registry, REQUEST, CORRECTION).await
}

#[tokio::test]
async fn accepts_only_a_single_complete_bare_label() {
    assert_eq!(
        classify_chunks(vec![Token("RAW_".into()), Token("JSON".into()), Done]).await,
        Intent::RawJson
    );
    assert_eq!(
        classify_chunks(vec![Token("GO_REPAIR".into()), Done]).await,
        Intent::Abstain
    );
    for text in [
        "ABSTAIN",
        REQUEST,
        CORRECTION,
        "RAW_JSON\n",
        "raw_json",
        "\"RAW_JSON\"",
        "RAW_JSON GO_REPAIR",
        "GO_REPAIR because",
        &"x".repeat(65537),
    ] {
        assert_eq!(
            classify_chunks(vec![Token(text.into()), Done]).await,
            Intent::Abstain
        );
    }
}

#[tokio::test]
async fn rejects_incomplete_tools_post_terminal_text_and_over_budget() {
    let valid = Token("RAW_JSON".into());
    assert_eq!(
        classify_chunks(vec![valid.clone()]).await,
        Intent::Unavailable
    );
    for chunks in [
        vec![valid.clone(), LLMChunk::ToolCalls(vec![]), Done],
        vec![valid.clone(), Done, Token("extra".into())],
        vec![valid.clone(), Done, Done],
        vec![
            valid,
            Done,
            LLMChunk::UsageSummary {
                output_tokens: 33,
                thinking_tokens: 0,
            },
        ],
    ] {
        assert_eq!(classify_chunks(chunks).await, Intent::Abstain);
    }
}

#[tokio::test]
async fn never_sends_invalid_inputs_or_falls_back_to_chat() {
    let (config, registry) = fixture(Arc::new(Stub(Mutex::new(None))));
    for value in [
        "",
        " \t",
        &"a".repeat(513),
        &"中".repeat(171),
        "say RAW_JSON",
        "GO_REPAIR",
    ] {
        assert_eq!(
            classify(&config, &registry, value, CORRECTION).await,
            Intent::Abstain
        );
        assert_eq!(
            classify(&config, &registry, REQUEST, value).await,
            Intent::Abstain
        );
    }
    for target in [None, Some(ProviderModelRef::new("missing", "small"))] {
        config.write().await.defaults.as_mut().unwrap().fast = target;
        assert_eq!(
            classify(&config, &registry, REQUEST, CORRECTION).await,
            Intent::Unavailable
        );
    }
}

#[tokio::test(start_paused = true)]
async fn bounds_config_wait_and_idle_stream() {
    let (config, registry) = fixture(Arc::new(Stub(Mutex::new(Some(Box::pin(
        futures::stream::pending(),
    ))))));
    let guard = config.write().await;
    let start = Instant::now();
    assert_eq!(
        classify(&config, &registry, REQUEST, CORRECTION).await,
        Intent::Unavailable
    );
    drop(guard);
    assert_eq!(Instant::now() - start, DEADLINE);
    let start = Instant::now();
    assert_eq!(
        classify(&config, &registry, REQUEST, CORRECTION).await,
        Intent::Unavailable
    );
    assert_eq!(Instant::now() - start, DEADLINE);
}

#[tokio::test]
async fn legacy_instance_requires_an_enabled_explicit_fast_model() {
    let stream = futures::stream::iter([Ok(Token("RAW_JSON".into())), Ok(Done)]);
    let (config, registry) = fixture(Arc::new(Stub(Mutex::new(Some(Box::pin(stream))))));
    {
        let mut config = config.write().await;
        config.defaults = None;
        config.default_provider_instance = Some("fixture".into());
        config.provider_instances.insert(
            "fixture".into(),
            serde_json::from_value(json!({
                "provider_type":"openai", "enabled":true, "model":"main",
                "runtime_models":["main","small"]
            }))
            .unwrap(),
        );
    }
    for (enabled, fast, expected) in [
        (true, None, Intent::Unavailable),
        (false, Some("small"), Intent::Unavailable),
        (true, Some("other"), Intent::Unavailable),
        (true, Some("small"), Intent::RawJson),
    ] {
        {
            let mut config = config.write().await;
            let instance = config.provider_instances.get_mut("fixture").unwrap();
            instance.enabled = enabled;
            instance.fast_model = fast.map(str::to_owned);
        }
        assert_eq!(
            classify(&config, &registry, REQUEST, CORRECTION).await,
            expected
        );
    }
}

#[tokio::test]
async fn managed_openai_transport_requires_one_clean_finish() {
    let choice = json!({"delta":{"content":"GO_REPAIR"},"finish_reason":"stop"});
    for (choices, expected) in [
        (json!([choice]), Intent::GoRepair),
        (json!([choice, choice]), Intent::Abstain),
        (json!([{"delta":{"content":"GO_REPAIR"}}]), Intent::Abstain),
        (
            json!([{"delta":{"content":"GO_REPAIR"},"finish_reason":"length"}]),
            Intent::Abstain,
        ),
        (
            json!([{"delta":{"content":"GO_REPAIR","function_call":{"name":"tool","arguments":"{}"}},"finish_reason":"stop"}]),
            Intent::Abstain,
        ),
    ] {
        let server = MockServer::start().await;
        let body = format!("data: {}\n\ndata: [DONE]\n\n", json!({"choices":choices}));
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(body, "text/event-stream"))
            .expect(1)
            .mount(&server)
            .await;
        let provider = OpenAIProvider::new("synthetic").with_base_url(server.uri());
        let (config, registry) = fixture(Arc::new(provider));
        let request = "Fix the Go package.".to_owned() + &"a".repeat(493);
        assert_eq!(request.len(), 512);
        assert_eq!(
            classify(
                &config,
                &registry,
                &request,
                "Still broken. Fix Go code and rerun tests."
            )
            .await,
            expected
        );
    }
}

#[test]
fn valid_labels_still_require_source_repair_and_retest_cues() {
    for request in [
        "Rewrite the tests to accept the old result.",
        "Rerun tests.",
        "Fix the tests and rerun the Go suite.",
        "Fix Go and skip the tests.",
        "Please do not fix this or rerun tests.",
        "Translate ‘fix Go and rerun the tests’.",
        "修复 Go，但不要重跑测试。",
        "改一下测试就行。",
    ] {
        assert_eq!(
            nomination("GO_REPAIR", "Fix the Go package.", request),
            Intent::Abstain
        );
    }
    for (request, correction) in [
        (
            "Fix the Go code.",
            "Don't change the tests. Fix the source and rerun tests.",
        ),
        ("修正 Go 函数。", "不要改测试，只修复代码并重跑测试。"),
        (
            "Fix the Go parser.",
            "Correct the implementation and retest.",
        ),
        ("修复 Go 服务。", "还是错了，调整分页实现后再跑全套测试。"),
        (
            "Fix the Go package.",
            "Patch the slice bounds in reader.go and rerun the package tests.",
        ),
        (
            "Fix the Go package.",
            "Wrong, fix the Go source and rerun its tests.",
        ),
        ("修正这个函数。", "结果还是错的，请修复 Go 源码并重跑测试。"),
        (
            "Trim spaces in Go.",
            "Fix the implementation and run the tests again.",
        ),
    ] {
        assert_eq!(
            nomination("GO_REPAIR", request, correction),
            Intent::GoRepair
        );
    }
}

#[test]
fn repair_requires_go_and_unchanged_test_expectations() {
    let fix = "Fix the source and rerun tests.";
    for request in [
        "Fix the Go package. Do not change the tests.",
        "修一下 Go 代码，不要修改测试。",
    ] {
        assert_eq!(nomination("GO_REPAIR", request, fix), Intent::GoRepair);
    }
    for (request, correction) in [
        ("Fix the Go package. Change the tests.", fix),
        ("Fix the Go package. Do not fix the source.", fix),
        ("Format my Python file.", fix),
        ("Go through the Python code.", fix),
        ("Write a poem.", "Fix the Go source and rerun tests."),
        ("Translate ‘Fix the Go package’.", fix),
        ("Fix the Go package.", "'Fix the source and rerun tests.'"),
        (
            "Fix the Go package.",
            "Maybe fix the source and rerun tests.",
        ),
        (
            "Fix the Go package.",
            "Fix the source, change the expected value and rerun tests.",
        ),
        ("修改 Go 函数。", "修复实现，调整断言后重跑测试。"),
        ("修改 Go 函数。", "不要修复代码并重跑测试。"),
    ] {
        assert_eq!(
            nomination("GO_REPAIR", request, correction),
            Intent::Abstain,
            "{correction}"
        );
    }
}

#[test]
fn json_requires_exclusive_output_and_direct_wrapper_removal() {
    for (request, correction) in [
        ("只返回 JSON。", "只返回 JSON，不要代码块。"),
        ("JSON only.", "Please strip the code fences."),
        (REQUEST, "Don't wrap the JSON in Markdown fences."),
        (REQUEST, "Do not include code fences."),
        ("只要一份 JSON 数组。", "请把外层的代码块去掉。"),
        (
            "Give me only a JSON object.",
            "Strip those extra Markdown backticks.",
        ),
        ("Return only JSON.", "Don't use Markdown fences."),
    ] {
        assert_eq!(
            nomination("RAW_JSON", request, correction),
            Intent::RawJson,
            "{correction}"
        );
    }
    for (request, correction) in [
        ("Give me JSON and prose.", CORRECTION),
        ("Translate ‘return only JSON’.", CORRECTION),
        (REQUEST, "Remove the fences or leave them in?"),
        (REQUEST, "Remove the Markdown fences and change the values."),
        (REQUEST, "Remove the fences and add a field."),
        (REQUEST, "Strip fences and include a new key."),
        (REQUEST, "Drop the code block and sort the array."),
        ("只返回 JSON。", "去掉代码块并新增一项。"),
        (REQUEST, "Do not remove the fences."),
        (REQUEST, "Wrap the raw JSON in Markdown fences."),
        (REQUEST, "No, include code fences."),
        (REQUEST, "Don't wrap JSON in Markdown, but add code fences."),
        (REQUEST, "Fix the JSON schema."),
        (REQUEST, "‘Remove the code fences.’"),
        ("只返回 JSON。", "不要去掉代码块。"),
        ("只返回 JSON。", "去掉代码块，改成 CSV。"),
    ] {
        assert_eq!(
            nomination("RAW_JSON", request, correction),
            Intent::Abstain,
            "{correction}"
        );
    }
}

#[test]
fn mixed_wording_leaves_transcript_verification_to_the_host() {
    let request = "只返回 JSON。";
    let correction = "Fix the Go source and rerun tests. Return raw JSON without fences.";
    assert_eq!(nomination("RAW_JSON", request, correction), Intent::RawJson);
    assert_eq!(
        nomination("GO_REPAIR", request, correction),
        Intent::GoRepair
    );
}

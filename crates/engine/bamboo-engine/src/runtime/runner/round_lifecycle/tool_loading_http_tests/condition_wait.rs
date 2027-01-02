use super::super::project_request_tools;
use super::*;
use crate::session_app::child_session::{dispatch_schema, root_dispatch_schema};
use bamboo_agent_core::tools::{ToolError, ToolExecutor, ToolResult};
use bamboo_domain::CapabilityLoadingMode::{self, LegacyFullCatalog, Progressive, StickyFallback};
use bamboo_llm::provider::RequestToolSelection;

fn root_schema() -> ToolSchema {
    ToolSchema::function(
        "SubAgent",
        dispatch_schema::description(),
        root_dispatch_schema::parameters_schema(),
    )
}

fn projected(root: &Session, catalog: &[ToolSchema]) -> Vec<ToolSchema> {
    project_request_tools(
        root,
        catalog,
        StickyFallback,
        true,
        Some((
            &AgentLoopConfig::default(),
            &RequestToolSelection::Automatic,
        )),
    )
    .into_owned()
}

#[test]
fn condition_wait_preserves_full_schema_without_an_automatic_discovery_route() {
    let root = Session::new("root", MODEL);
    let catalog = [root_schema(), schema("Glob")];
    let full = serde_json::to_value(&catalog[0]).unwrap();
    let auto = RequestToolSelection::Automatic;
    let config = AgentLoopConfig::default();
    let check = |session: &Session,
                 tools: &[ToolSchema],
                 mode: CapabilityLoadingMode,
                 gateway: bool,
                 choice: &RequestToolSelection,
                 config: &AgentLoopConfig| {
        let wire = project_request_tools(session, tools, mode, gateway, Some((config, choice)));
        assert_eq!(serde_json::to_value(&wire[0]).unwrap(), full);
    };
    for mode in [LegacyFullCatalog, Progressive] {
        check(&root, &catalog, mode, true, &auto, &config);
    }
    check(&root, &catalog[..1], StickyFallback, true, &auto, &config);
    check(&root, &catalog, StickyFallback, false, &auto, &config);
    check(
        &root,
        &catalog,
        StickyFallback,
        true,
        &RequestToolSelection::Required,
        &config,
    );
    let mut ultra = root.clone();
    ultra.set_root_orchestration_only(true).unwrap();
    for other in [ultra, Session::new_child("worker", "root", MODEL, "Worker")] {
        check(&other, &catalog, StickyFallback, true, &auto, &config);
    }
    let mut limited = config;
    limited.run_budget.max_rounds = Some(1);
    check(&root, &catalog, StickyFallback, true, &auto, &limited);
    limited.run_budget.max_rounds = Some(4);
    limited.tool_projection_usage = (1, 2);
    limited.run_budget.max_tool_calls = Some(3);
    check(&root, &catalog, StickyFallback, true, &auto, &limited);
}

#[test]
fn condition_wait_preserves_custom_restricted_and_duplicate_definitions() {
    let root = Session::new("root", MODEL);
    let mut custom = root_schema();
    custom.function.description.push_str(" Local rules.");
    let mut extension = root_schema();
    extension.function.parameters["properties"]["until"]["description"] = json!("Custom");
    let mut restricted = root_schema();
    restricted.function.parameters["properties"]["intent"]["enum"] = json!(["chat"]);
    let mut child = root_schema();
    child.function.parameters = dispatch_schema::parameters();
    for tool in [custom, extension, restricted, child] {
        let catalog = [tool, schema("Glob")];
        assert_eq!(json!(projected(&root, &catalog)[0]), json!(catalog[0]));
    }
    let catalog = [root_schema(), root_schema(), schema("Glob")];
    let wire = projected(&root, &catalog);
    assert_eq!(json!(&wire[..2]), json!(&catalog[..2]));

    // A past definition with the same name cannot load today's condition fields.
    let mut restored = root;
    record_discovery(&mut restored, &[schema("SubAgent")]);
    let wire = projected(&restored, &catalog[1..]);
    assert!(wire[0].function.parameters["properties"]
        .get("until")
        .is_none());
}

struct Catalog;

#[async_trait::async_trait]
impl ToolExecutor for Catalog {
    fn list_tools(&self) -> Vec<ToolSchema> {
        vec![root_schema(), schema("Glob")]
    }

    async fn execute(&self, _: &ToolCall) -> Result<ToolResult, ToolError> {
        panic!("discovery must not execute a tool")
    }
}

#[tokio::test]
async fn condition_wait_is_discovered_once_and_restored_on_the_actual_wire() {
    let root = check_wait_wire("SubAgent", 5).await;
    let resumed: Session = serde_json::from_slice(&serde_json::to_vec(&root).unwrap()).unwrap();
    let catalog = Catalog.list_tools();
    assert_eq!(
        json!(projected(&resumed, &catalog)[0]),
        json!(root_schema())
    );
    let revoked = projected(&resumed, &catalog[1..]);
    assert!(!revoked.iter().any(|tool| tool.function.name == "SubAgent"));
    let mut replacement = root_schema();
    replacement.function.parameters["properties"]["until"] = json!({"type":"string"});
    let changed = [replacement, schema("Glob")];
    assert_eq!(json!(projected(&resumed, &changed)[0]), json!(changed[0]));
}

#[tokio::test]
async fn condition_wait_last_tool_round_is_full_after_unrelated_discovery() {
    // No BeforeRound hook or counted loop updates the Session's round here.
    // An unrelated lookup must leave until directly usable on round two.
    let root = check_wait_wire("Glob", 2).await;
    let loaded =
        crate::runtime::runner::loop_execution::validated_sticky_fallback_loaded_tool_names(
            &root,
            &Catalog.list_tools(),
        );
    assert_eq!(loaded, ["Glob"]);
}

async fn check_wait_wire(query: &'static str, max_rounds: u32) -> Session {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let _env_lock = crate::runtime::tests::isolate_prompt_safe_env_cache().await;
    let server = MockServer::start().await;
    let index = AtomicUsize::new(0);
    Mock::given(method("POST"))
        .and(wiremock::matchers::path("/chat/completions"))
        .respond_with(move |_: &wiremock::Request| {
            let (delta, finish) = match index.fetch_add(1, Ordering::SeqCst) {
                0 => (json!({"tool_calls":[wire_tool_call(0, "lookup", DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
                    &json!({"query":query,"limit":1}).to_string())]}), "tool_calls"),
                1 => (json!({"content":"The condition wait takes conditions and deadline_ms."}), "stop"),
                _ => return ResponseTemplate::new(400),
            };
            let chunk = json!({"id":"condition-wait","object":"chat.completion.chunk",
                "choices":[{"index":0,"delta":delta,"finish_reason":finish}]});
            ResponseTemplate::new(200).set_body_raw(
                format!("data: {chunk}\n\ndata: [DONE]\n\n"), "text/event-stream",
            )
        })
        .expect(2)
        .mount(&server)
        .await;
    let provider = Arc::new(
        OpenAIProvider::new("fixture")
            .with_base_url(server.uri())
            .with_client(reqwest::Client::builder().no_proxy().build().unwrap()),
    );
    let mut root = Session::new("condition-wait", MODEL);
    let (events, _receiver) = tokio::sync::mpsc::channel(128);
    crate::runtime::runner::run_agent_loop_with_config(
        &mut root,
        "Explain the condition wait arguments.".into(),
        events,
        provider,
        Arc::new(Catalog),
        CancellationToken::new(),
        AgentLoopConfig {
            model_name: Some(MODEL.into()),
            provider_type: Some("openai".into()),
            run_budget: bamboo_config::RunBudgetConfig {
                max_rounds: Some(max_rounds),
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let requests = capture(&server).await;
    assert_eq!(requests.len(), 2);
    assert!(tool_names(&requests[0]).contains(&DISCOVERY_CONTROL_FALLBACK_TOOL_NAME));
    let agent = |i: usize| {
        requests[i]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["function"]["name"] == "SubAgent")
            .unwrap()
    };
    let full = json!(root_schema());
    let mut expected = full.clone();
    expected["function"]["parameters"]["properties"]
        .as_object_mut()
        .unwrap()
        .remove("until");
    let hint = agent(0)["function"]["description"]
        .as_str()
        .unwrap()
        .strip_prefix(dispatch_schema::description())
        .unwrap();
    assert!(hint.contains("discover_capabilities alone with query=SubAgent"));
    expected["function"]["description"] = agent(0)["function"]["description"].clone();
    assert_eq!(agent(0), &expected);
    // Measure the schema actually deferred, independent of retired condition variants.
    let deferred = full["function"]["parameters"]["properties"]["until"]
        .to_string()
        .len();
    assert!(
        deferred > 0 && agent(0).to_string().len() + deferred * 9 / 10 < full.to_string().len()
    );
    assert_eq!(agent(1), &full);
    assert_eq!(requests[1].to_string().matches("delivery_v3").count(), 1);
    assert_discovery_wire_tool_result(&root, "lookup", true);
    root
}

use super::tests::{canonical_usage_pipeline_config, e2e_loop_state, mock_completion_sse};
use bamboo_agent_core::{Message, Session};
use bamboo_llm::{LLMProvider, OpenAIProvider};
use bamboo_tools::{
    tools::{ReadTool, ToolRegistry},
    BuiltinToolExecutor,
};
use serde_json::json;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use wiremock::{matchers::method, Mock, MockServer};

#[tokio::test]
async fn masking_restores_for_native_read_only_and_remasks_the_checkpoint() {
    for native in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().join("private_fixture");
        std::fs::create_dir(&folder).unwrap();
        let path = folder.join("sample.txt");
        std::fs::write(&path, "fixture contents").unwrap();
        let root = dir.path().display().to_string();
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(move |req: &wiremock::Request| {
                let wire = std::str::from_utf8(&req.body).unwrap();
                let (before, _) = wire.split_once("]/sample.txt").unwrap();
                let (_, alias) = before.rsplit_once("[PATH_").unwrap();
                let file = format!("{root}/[PATH_{alias}]/sample.txt");
                let item = json!({"id":"fc_read","type":"function_call","call_id":"call_read","name":"Read",
                    "arguments":json!({"file_path":file}).to_string()});
                mock_completion_sse(&[json!({"type":"response.completed","response":{
                    "id":"resp_read","status":"completed","output":[item],"usage":{"input_tokens":10,"output_tokens":3}}})])
            }).with_priority(1).up_to_n_times(1).expect(1).mount(&server).await;
        Mock::given(method("POST"))
            .respond_with(mock_completion_sse(&[
                json!({"type":"response.output_text.delta","item_id":"msg_done","delta":"Done."}),
                json!({"type":"response.completed","response":{"id":"resp_done","status":"completed","output":[],"usage":{"input_tokens":20,"output_tokens":2}}}),
            ])).with_priority(2).expect(1).mount(&server).await;
        let llm = Arc::new(OpenAIProvider::new("fixture")
            .with_base_url(server.uri())
            .with_responses_only_models(vec!["model".into()])
            .with_client(reqwest::Client::builder().no_proxy().build().unwrap())
            .with_masking(serde_json::from_value(json!({"presets_v2":{
                "actions":{"path":"mask"},"folder_names":["private_fixture"],"restore_file_paths":true
            }})).unwrap()));
        let tools = if native {
            BuiltinToolExecutor::new()
        } else {
            // Same schema and name, registered by a caller, no native ownership.
            let registry = ToolRegistry::new();
            registry.register(ReadTool::new()).unwrap();
            BuiltinToolExecutor::with_registry(registry)
        };
        let mut session = Session::new("masking-native", "model");
        session.add_message(Message::user(format!("Read {}", path.display())));
        let mut config = canonical_usage_pipeline_config();
        config.app_data_dir = Some(dir.path().into());
        config.run_budget.max_rounds = Some(3);
        let mut state = e2e_loop_state(&session.id);
        let (tx, _rx) = tokio::sync::mpsc::channel(256);
        super::run_pipeline(
            &mut session,
            &tx,
            llm.clone(),
            Arc::new(tools),
            &CancellationToken::new(),
            &mut config,
            &mut state,
        )
        .await
        .unwrap();
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 2);
        for request in &requests {
            assert!(!String::from_utf8_lossy(&request.body).contains("private_fixture"));
        }
        assert_eq!(
            String::from_utf8_lossy(&requests[1].body).contains("fixture contents"),
            native
        );
        assert_eq!(
            llm.masking_activity().restored_tool_arguments,
            u64::from(native)
        );
    }
}

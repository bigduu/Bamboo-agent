const MODEL: &str = "remote-magpie/auto/dashscope.deepseek-v4.1-flash-1017";

#[test]
fn nova_vision_requires_the_configured_account_and_an_intact_image() {
    // Debug builds of the full host initializer exceed libtest's worker stack.
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| actix_web::rt::System::new().block_on(verify_vision()))
        .unwrap()
        .join()
        .unwrap();
}

async fn verify_vision() {
    use actix_web::{http::StatusCode, test as http, web, App};
    use bamboo_llm::{LLMChunk, LLMError, LLMProvider, LLMStream, ProviderRegistry};
    use serde_json::{json, Value};
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct Probe(Mutex<Vec<String>>);
    #[async_trait::async_trait]
    impl LLMProvider for Probe {
        async fn chat_stream(
            &self,
            messages: &[bamboo_agent_core::Message],
            tools: &[bamboo_agent_core::ToolSchema],
            _: Option<u32>,
            model: &str,
        ) -> Result<LLMStream, LLMError> {
            assert_eq!(model, MODEL);
            assert!(tools.is_empty());
            assert_eq!(messages[0].content, "click next");
            let parts = messages[0].content_parts.as_deref().unwrap();
            let bamboo_domain::MessagePart::ImageUrl { image_url } = &parts[1] else {
                panic!("missing image")
            };
            self.0.lock().unwrap().push(image_url.url.clone());
            Ok(Box::pin(futures::stream::iter([
                Ok(LLMChunk::Token(r#"{"action":"done"}"#.into())),
                Ok(LLMChunk::Done),
            ])))
        }
    }
    let home = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    let state = bamboo_server::AppState::new_with_provider(
        home.path().into(),
        bamboo_config::Config::default(),
        probe.clone(),
    )
    .await
    .unwrap();
    let registry = ProviderRegistry::new(
        [("ds".into(), probe.clone() as Arc<dyn LLMProvider>)].into(),
        "ds".into(),
    );
    registry.set_runtime_models([("ds".into(), vec![MODEL.into()])].into());
    state.provider_registry.replace_with(registry);
    let state = web::Data::new(state);
    let app = http::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::routes::openai_prefixed_routes),
    )
    .await;
    let peer = "127.0.0.1:46004".parse().unwrap();
    let list = || {
        http::TestRequest::get()
            .uri("/openai/v1/models")
            .peer_addr(peer)
            .to_request()
    };
    let catalog: Value = http::call_and_read_body_json(&app, list()).await;
    assert!(catalog.get("bamboo_vision_model").is_none());
    {
        let mut config = state.config.write().await;
        config.provider_instances.insert(
            "ds".into(),
            serde_json::from_value(json!({
                "provider_type":"openai", "enabled":true, "model":MODEL,
                "runtime_models":[MODEL]
            }))
            .unwrap(),
        );
        config.defaults = Some(
            serde_json::from_value(json!({
                "chat":{"provider":"ds","model":"other"},
                "vision":{"provider":"ds","model":MODEL}
            }))
            .unwrap(),
        );
    }
    let catalog: Value = http::call_and_read_body_json(&app, list()).await;
    assert_eq!(
        catalog["bamboo_vision_model"],
        "ds/remote-magpie/auto/dashscope.deepseek-v4.1-flash-1017"
    );
    let jpeg = "data:image/jpeg;base64,QUJD";
    let content =
        json!([{"type":"text","text":"click next"},{"type":"image_url","image_url":{"url":jpeg}}]);
    let request = |model: &str, content: &Value| {
        http::TestRequest::post().uri("/openai/v1/chat/completions").peer_addr(peer)
        .set_json(json!({"model":model,"stream":false,"bamboo_require_vision":true,"messages":[{"role":"user","content":content}]})).to_request()
    };
    let model = "ds/remote-magpie/auto/dashscope.deepseek-v4.1-flash-1017";
    let result: Value = http::call_and_read_body_json(&app, request(model, &content)).await;
    assert_eq!(result["model"], model);
    assert_eq!(
        result["choices"][0]["message"]["content"],
        r#"{"action":"done"}"#
    );
    for bad in [
        request(
            "other/remote-magpie/auto/dashscope.deepseek-v4.1-flash-1017",
            &content,
        ),
        request(model, &json!("text alone")),
    ] {
        assert_eq!(
            http::call_service(&app, bad).await.status(),
            StatusCode::BAD_REQUEST
        );
    }
    {
        let mut config = state.config.write().await;
        config.hooks.image_fallback.enabled = true;
        config.hooks.image_fallback.mode = "placeholder".into();
    }
    assert_eq!(
        http::call_service(&app, request(model, &content))
            .await
            .status(),
        StatusCode::BAD_REQUEST
    );
    state
        .config
        .write()
        .await
        .provider_instances
        .get_mut("ds")
        .unwrap()
        .enabled = false;
    let catalog: Value = http::call_and_read_body_json(&app, list()).await;
    assert!(catalog.get("bamboo_vision_model").is_none());
    assert_eq!(
        http::call_service(&app, request(model, &content))
            .await
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(*probe.0.lock().unwrap(), vec![jpeg]);
}

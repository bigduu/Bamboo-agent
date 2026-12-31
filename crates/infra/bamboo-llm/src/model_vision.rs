//! Provider-instance Vision policy carried by the same routed provider handle.
use crate::provider::Result;
use crate::{LLMProvider, LLMRequestOptions, LLMStream, PromptIR};
use async_trait::async_trait;
use bamboo_domain::{Message, ReasoningEffort, ToolSchema};
use std::{collections::BTreeMap, sync::Arc};

pub(crate) struct ModelVisionProvider {
    pub(crate) inner: Arc<dyn LLMProvider>,
    pub(crate) overrides: BTreeMap<String, bool>,
    pub(crate) magpie: Option<crate::magpie::Gateway>,
}

#[async_trait]
impl LLMProvider for ModelVisionProvider {
    crate::provider::forward_fixed_delegate!(inner, route_and_status);

    fn default_compression_reasoning_effort(&self, model: &str) -> Option<ReasoningEffort> {
        self.inner.default_compression_reasoning_effort(model)
    }

    fn queue_requires_current_route(&self) -> bool {
        self.inner.queue_requires_current_route()
    }
    fn queued_provider_snapshot(&self) -> Result<Option<Arc<dyn LLMProvider>>> {
        let Some(inner) = self.inner.queued_provider_snapshot()? else {
            return Ok(None);
        };
        Ok(Some(Arc::new(Self {
            inner,
            overrides: self.overrides.clone(),
            magpie: self.magpie.clone(),
        })))
    }

    async fn vision_support_override(&self, model: &str) -> Option<bool> {
        self.overrides.get(model).copied()
    }

    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max: Option<u32>,
        model: &str,
    ) -> Result<LLMStream> {
        crate::magpie::scope(
            self.magpie.as_ref(),
            None,
            self.inner.chat_stream(messages, tools, max, model),
        )
        .await
    }
    async fn chat_stream_with_options(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max: Option<u32>,
        model: &str,
        options: Option<&LLMRequestOptions>,
    ) -> Result<LLMStream> {
        crate::magpie::scope(
            self.magpie.as_ref(),
            options,
            self.inner
                .chat_stream_with_options(messages, tools, max, model, options),
        )
        .await
    }
    async fn chat_stream_ir(
        &self,
        ir: &PromptIR,
        tools: &[ToolSchema],
        max: Option<u32>,
        model: &str,
        options: Option<&LLMRequestOptions>,
    ) -> Result<LLMStream> {
        crate::magpie::scope(
            self.magpie.as_ref(),
            options,
            self.inner.chat_stream_ir(ir, tools, max, model, options),
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::{
        LLMError, ProviderModelInfo, ProviderVisibleToolFootprint, RequestToolSelection,
    };
    use crate::{ModelCatalogService, ProviderRegistry, ResolvedModel};
    use bamboo_domain::{CapabilityLoadingMode, ProviderModelRef, ReasoningEffort};

    struct LocalRefusal;
    #[async_trait]
    impl LLMProvider for LocalRefusal {
        fn holds_unchecked_media(&self) -> bool {
            true
        }
        fn known_pre_dispatch_error(&self) -> Option<crate::provider::LLMError> {
            Some(crate::provider::LLMError::Auth("synthetic refusal".into()))
        }
        async fn chat_stream(
            &self,
            _: &[Message],
            _: &[ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream> {
            panic!("a known local refusal must not dispatch")
        }
        async fn list_model_info(&self) -> Result<Vec<ProviderModelInfo>> {
            panic!("a known local refusal must not query the provider catalog")
        }
    }

    #[tokio::test]
    async fn vision_and_role_decorators_forward_known_pre_dispatch_failure() {
        let vision: Arc<dyn LLMProvider> = Arc::new(ModelVisionProvider {
            magpie: None,
            inner: Arc::new(LocalRefusal),
            overrides: BTreeMap::new(),
        });
        let mut reference = ProviderModelRef::new("fixture", "model");
        reference.reasoning_effort = Some(ReasoningEffort::Low);
        assert!(vision.holds_unchecked_media());
        let selected = ResolvedModel::from_ref(vision, &reference);
        assert!(selected.provider.holds_unchecked_media());
        assert!(matches!(selected.provider.known_pre_dispatch_error(),
            Some(crate::provider::LLMError::Auth(message)) if message == "synthetic refusal"));
        assert!(
            matches!(selected.provider.model_info_for_request("model").await,
            Err(crate::provider::LLMError::Auth(message)) if message == "synthetic refusal")
        );
    }
    struct MetadataProvider;
    #[async_trait]
    impl LLMProvider for MetadataProvider {
        async fn uses_client_tool_search(&self) -> bool {
            true
        }

        async fn capability_loading_mode(
            &self,
            model: &str,
            required: Option<&str>,
        ) -> CapabilityLoadingMode {
            assert_eq!((model, required), ("metadata", Some("lookup")));
            CapabilityLoadingMode::Progressive
        }

        async fn request_tool_selection(&self, model: &str) -> Result<RequestToolSelection> {
            assert_eq!(model, "metadata");
            Ok(RequestToolSelection::Disabled)
        }

        async fn provider_visible_tool_footprint(
            &self,
            _: &PromptIR,
            _: &[ToolSchema],
            model: &str,
            required: Option<&str>,
        ) -> Result<ProviderVisibleToolFootprint> {
            assert_eq!((model, required), ("metadata", Some("lookup")));
            Err(LLMError::Auth("footprint refused".into()))
        }

        async fn list_models(&self) -> Result<Vec<String>> {
            Ok(vec!["catalog".into()])
        }

        async fn list_model_info(&self) -> Result<Vec<ProviderModelInfo>> {
            Ok(vec![ProviderModelInfo::from_id("detailed")])
        }

        async fn model_info_for_request(&self, model: &str) -> Result<Option<ProviderModelInfo>> {
            Ok(Some(ProviderModelInfo::from_id(model)))
        }

        async fn vision_support_override(&self, model: &str) -> Option<bool> {
            (model == "metadata").then_some(true)
        }
        async fn chat_stream(
            &self,
            _: &[Message],
            _: &[ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream> {
            panic!("capability lookup must not dispatch or bill a model request")
        }
    }
    fn provider(overrides: BTreeMap<String, bool>) -> Arc<dyn LLMProvider> {
        Arc::new(ModelVisionProvider {
            magpie: None,
            inner: Arc::new(MetadataProvider),
            overrides,
        })
    }
    #[tokio::test]
    async fn nested_decorators_inherit_the_exact_lookup_and_preserve_local_vision_policy() {
        let vision = provider(BTreeMap::from([("metadata".into(), false)]));
        let mut reference = ProviderModelRef::new("fixture", "metadata");
        reference.reasoning_effort = Some(ReasoningEffort::Low);
        let p = ResolvedModel::from_ref(vision, &reference).provider;
        let model = "metadata";
        let required = Some("lookup");
        assert_eq!(p.vision_support_override(model).await, Some(false));
        assert!(p.uses_client_tool_search().await);
        assert_eq!(
            p.capability_loading_mode(model, required).await,
            CapabilityLoadingMode::Progressive
        );
        assert_eq!(
            p.request_tool_selection(model).await.unwrap(),
            RequestToolSelection::Disabled
        );
        assert!(
            matches!(p.provider_visible_tool_footprint(&PromptIR::default(), &[], model, required).await,
            Err(LLMError::Auth(error)) if error=="footprint refused")
        );
        assert_eq!(p.list_models().await.unwrap(), ["catalog"]);
        assert_eq!(p.list_model_info().await.unwrap()[0].id, "detailed");
        assert_eq!(
            p.model_info_for_request(model).await.unwrap().unwrap().id,
            model
        );
    }

    #[tokio::test]
    async fn vision_defaults_on_and_only_manual_false_disables_the_model() {
        let p = provider(BTreeMap::from([
            ("metadata".into(), false),
            ("image".into(), true),
        ]));
        assert_eq!(p.vision_support_override("metadata").await, Some(false));
        assert_eq!(p.vision_support_override("image").await, Some(true));
        assert_eq!(
            p.vision_support_override("gpt-name-is-not-evidence").await,
            None
        );
        assert!(p.supports_vision("new-model").await);
        assert!(p.supports_vision("gpt-name-is-not-evidence").await);
        assert!(!p.supports_vision("metadata").await);
        assert!(provider(BTreeMap::new()).supports_vision("metadata").await);
        let mut reference = ProviderModelRef::new("work", "metadata");
        reference.reasoning_effort = Some(ReasoningEffort::Low);
        let role = ResolvedModel::from_ref(p, &reference);
        assert_eq!(
            role.provider
                .vision_support_override(&role.model_name)
                .await,
            Some(false)
        );
    }
    #[tokio::test]
    async fn vision_factory_old_and_new_models_default_on_missing_or_null_fields() {
        let config = bamboo_config::Config::default();
        let temp = tempfile::tempdir().unwrap();
        for capability in [
            serde_json::json!(null),
            serde_json::json!({"old":{}, "new":{"supports_vision":null}}),
            serde_json::json!({"text":{"supports_vision":false}}),
        ] {
            let instance: bamboo_config::ProviderInstanceConfig =
                serde_json::from_value(serde_json::json!({
                    "provider_type":"openai", "api_key":"offline-fixture", "model":"old",
                    "runtime_models":["old","new","text"], "model_capabilities":capability,
                }))
                .unwrap();
            let provider = crate::provider_factory::create_provider_from_instance(
                &config,
                &instance,
                temp.path().to_owned(),
            )
            .await
            .unwrap();
            assert!(provider.supports_vision("old").await);
            assert!(provider.supports_vision("new").await);
            assert_eq!(
                provider.supports_vision("text").await,
                capability["text"]["supports_vision"] != false
            );
        }
        let legacy: bamboo_config::ProviderInstanceConfig =
            serde_json::from_value(serde_json::json!({
                "provider_type":"openai", "api_key":"offline-fixture", "model":"old",
            }))
            .unwrap();
        let provider = crate::provider_factory::create_provider_from_instance(
            &config,
            &legacy,
            temp.path().to_owned(),
        )
        .await
        .unwrap();
        assert!(provider.supports_vision("old").await);
        assert!(provider.supports_vision("new").await);
    }

    #[tokio::test]
    async fn routing_catalog_and_reload_keep_model_and_instance_vision_independent() {
        use std::collections::HashMap;
        let make = |work_support| {
            let registry = ProviderRegistry::new(
                HashMap::from([
                    (
                        "work".into(),
                        provider(BTreeMap::from([
                            ("shared".into(), work_support),
                            ("text".into(), false),
                        ])),
                    ),
                    (
                        "personal".into(),
                        provider(BTreeMap::from([("shared".into(), false)])),
                    ),
                ]),
                "work".into(),
            );
            registry.set_runtime_models(HashMap::from([
                ("work".into(), vec!["shared".into(), "text".into()]),
                ("personal".into(), vec!["shared".into()]),
            ]));
            registry
        };
        let registry = Arc::new(make(true));
        for (instance, model, expected) in [
            ("work", "shared", true),
            ("work", "text", false),
            ("personal", "shared", false),
            ("work", "shared", true),
        ] {
            let target = ProviderModelRef::new(instance, model);
            assert_eq!(
                registry
                    .provider_for_model(&target)
                    .unwrap()
                    .vision_support_override(model)
                    .await,
                Some(expected)
            );
        }
        let catalog = ModelCatalogService::new(registry.clone());
        let view = catalog.get_catalog().await;
        assert!(view.models.iter().any(|m| m.reference.provider == "work"
            && m.reference.model == "shared"
            && m.capabilities.supports_vision));
        assert!(view
            .models
            .iter()
            .any(|m| m.reference.provider == "personal"
                && m.reference.model == "shared"
                && !m.capabilities.supports_vision));
        registry.replace_with(make(false));
        assert!(!catalog
            .get_catalog()
            .await
            .models
            .iter()
            .any(|m| m.capabilities.supports_vision));
    }

    #[tokio::test]
    async fn vision_and_reasoning_snapshots_preserve_outer_budget_identity() {
        struct Snapshotting {
            inner: Arc<dyn LLMProvider>,
        }
        #[async_trait]
        impl LLMProvider for Snapshotting {
            fn queued_provider_snapshot(&self) -> Result<Option<Arc<dyn LLMProvider>>> {
                Ok(Some(self.inner.clone()))
            }
            async fn chat_stream(
                &self,
                _: &[Message],
                _: &[ToolSchema],
                _: Option<u32>,
                _: &str,
            ) -> Result<LLMStream> {
                Ok(Box::pin(futures::stream::empty()))
            }
        }
        let inner: Arc<dyn LLMProvider> = Arc::new(LocalRefusal);
        let vision: Arc<dyn LLMProvider> = Arc::new(ModelVisionProvider {
            magpie: None,
            inner: Arc::new(Snapshotting { inner }),
            overrides: BTreeMap::from([("model-a".into(), false)]),
        });
        let reference =
            ProviderModelRef::new("fixture", "model-a").with_reasoning_effort(ReasoningEffort::Low);
        let role = ResolvedModel::from_ref(vision.clone(), &reference).provider;
        for original in [vision, role] {
            let expected = original
                .resource_allocation_identity()
                .unwrap_or(Arc::as_ptr(&original) as *const () as usize);
            let pinned = crate::provider::queued_snapshot_for(original).unwrap();
            assert_eq!(pinned.resource_allocation_identity(), Some(expected));
            assert_eq!(pinned.vision_support_override("model-a").await, Some(false));
            assert!(pinned.known_pre_dispatch_error().is_some());
        }
    }
}

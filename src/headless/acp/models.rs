//! ACP model IDs identify one configured provider. Never treat discovery as admission.
use super::{invalid, AppState, Endpoint, Error, ProviderModelRef};
use agent_client_protocol::v1::schema::{
    SessionConfigOption, SessionConfigOptionCategory, SessionConfigOptionValue,
    SessionConfigSelectOption, SetSessionConfigOptionRequest, SetSessionConfigOptionResponse,
};
use bamboo_domain::Session;
use bamboo_engine::session_app::provider_model::{
    persist_model_ref, supports_live_model_selection,
};

async fn available(
    state: &AppState,
    initial: &ProviderModelRef,
    target: &ProviderModelRef,
    images: bool,
) -> bool {
    let route = {
        let config = state.config.read().await;
        // Removing the entire roster can leave a role model (e.g. fast_model)
        // implicitly routable. Only the startup target may rely on that fallback.
        if target != initial
            && !matches!(
                bamboo_config::explicit_runtime_models_for_provider_key(&config, &initial.provider),
                Ok(Some(models)) if models.contains(&target.model)
            )
        {
            return false;
        }
        bamboo_engine::model_config_helper::try_resolve_primary_model(
            &config,
            &state.provider_registry,
            target,
        )
    };
    let Ok(route) = route else { return false };
    if route.target != *target {
        return false;
    }
    let native = route.provider.vision_support_override(&target.model).await == Some(true)
        && route.provider.supports_vision(&target.model).await;
    native == images
}

pub(super) async fn choices(
    state: &AppState,
    initial: &ProviderModelRef,
    pinned: bool,
    images: bool,
) -> Vec<ProviderModelRef> {
    let mut choices = vec![initial.clone()];
    if pinned {
        return choices;
    }
    let models = {
        let config = state.config.read().await;
        bamboo_config::explicit_runtime_models_for_provider_key(&config, &initial.provider)
    };
    if let Ok(Some(models)) = models {
        let mut ids = std::collections::HashSet::from([initial.model.clone(), initial.to_string()]);
        for model in models {
            let target = ProviderModelRef::new(&initial.provider, model);
            // Keep the legacy provider/model alias unambiguous even for IDs containing slashes.
            if target.is_placeholder()
                || target.model.chars().any(char::is_control)
                || ids.contains(&target.model)
                || ids.contains(&target.to_string())
            {
                continue;
            }
            if available(state, initial, &target, images).await {
                ids.insert(target.model.clone());
                ids.insert(target.to_string());
                choices.push(target);
            }
        }
    }
    choices
}

impl Endpoint {
    pub(super) async fn config_options(
        &self,
        selected: &ProviderModelRef,
    ) -> Result<Vec<SessionConfigOption>, Error> {
        let mut options = Vec::new();
        let mut found = false;
        for target in &self.choices {
            if available(&self.state, &self.target, target, self.images).await {
                found |= target == selected;
                options.push(SessionConfigSelectOption::new(
                    target.model.clone(),
                    target.to_string(),
                ));
            }
        }
        if !found {
            return Err(invalid("unavailable ACP model"));
        }
        Ok(vec![SessionConfigOption::select(
            "model",
            "Model",
            selected.model.clone(),
            options,
        )
        .category(SessionConfigOptionCategory::Model)])
    }

    pub(super) async fn model_available(&self, target: &ProviderModelRef) -> bool {
        self.choices.contains(target)
            && available(&self.state, &self.target, target, self.images).await
    }

    pub(super) async fn set_option(
        &self,
        request: SetSessionConfigOptionRequest,
    ) -> Result<SetSessionConfigOptionResponse, Error> {
        self.sessions.lock().require(&request.session_id)?;
        let SessionConfigOptionValue::ValueId { value } = request.value else {
            return Err(invalid("ACP model selection requires a model ID"));
        };
        let value = value.0.as_ref();
        let target = self
            .choices
            .iter()
            .find(|target| target.model == value || target.to_string() == value)
            .ok_or_else(|| invalid("unavailable ACP model"))?;
        if request.config_id.0.as_ref() != "model" {
            return Err(invalid("unavailable ACP model"));
        }
        let options = self.config_options(target).await?;
        self.sessions.lock().select(&request.session_id, target)?;
        Ok(SetSessionConfigOptionResponse::new(options))
    }
}

// The native execution path prefers the saved profile over a request hint.
// Apply a selection only when the next prompt starts. Keep the running turn
// and its checkpoint on the model it actually used.
pub(crate) async fn apply_selection(
    state: &AppState,
    observed: &mut Session,
    previous: &ProviderModelRef,
    selected: &ProviderModelRef,
) -> Result<(), String> {
    const STALE: &str = "ACP session model is unavailable or changed";
    if observed.model_ref.as_ref() != Some(previous) || previous.provider != selected.provider {
        return Err(STALE.into());
    }
    if previous == selected {
        return Ok(());
    }
    let _guard = state.persistence.acquire_lock(&observed.id).await;
    let (committed, ()) = state
        .session_store
        .update_session_execution_profile(observed, |current| {
            if !supports_live_model_selection(current)
                || current.model_ref.as_ref() != Some(previous)
                || current.model_selection_revision() != observed.model_selection_revision()
                || current.has_pending_question()
            {
                return Err(STALE);
            }
            current.metadata_version = current.metadata_version.checked_add(1).ok_or(STALE)?;
            current.advance_model_selection_revision().ok_or(STALE)?;
            current.clear_responses_continuation();
            persist_model_ref(current, selected);
            current.updated_at = chrono::Utc::now();
            Ok(())
        })
        .await
        .map_err(|_| STALE)??;
    state.sessions.insert(
        committed.id.clone(),
        std::sync::Arc::new(bamboo_engine::SessionSnapshot::new(committed.clone())),
    );
    *observed = committed;
    Ok(())
}

#[cfg(test)]
#[tokio::test]
async fn removing_runtime_models_revokes_even_a_configured_fast_model() {
    use clap::Parser;
    #[derive(Parser)]
    struct Cli {
        #[command(flatten)]
        args: super::AcpArgs,
    }

    let (dir, state, ..) = crate::headless::model_routing_tests::fixture(true, "").await;
    let target = ProviderModelRef::new("chat-a", "main-a");
    let fast = ProviderModelRef::new("chat-a", "cheap");
    let endpoint = Endpoint {
        mcp: Vec::new(),
        read_roots: Vec::new(),
        choices: choices(&state, &target, false, false).await,
        state: actix_web::web::Data::new(state),
        target,
        args: Cli::parse_from(["acp"]).args,
        images: false,
        persistent: None,
        settings_root: None,
        sessions: Default::default(),
        diagnostics: super::Diagnostics::open(None),
    };
    let id = endpoint
        .sessions
        .lock()
        .create(
            crate::headless::acp::workspace::Workspace::new(dir.path().to_owned(), vec![], &[])
                .unwrap(),
            None,
        )
        .unwrap();
    let choose = |model: &str| {
        serde_json::from_value(serde_json::json!({
            "sessionId": id, "configId": "model", "value": model
        }))
        .unwrap()
    };
    endpoint.set_option(choose("cheap")).await.unwrap();
    {
        let mut config = endpoint.state.config.write().await;
        let instance = config.provider_instances.get_mut("chat-a").unwrap();
        instance.fast_model = Some("cheap".into());
        instance.extra.remove("runtime_models").unwrap();
        assert!(bamboo_config::provider_runtime_models(&config, "chat-a")
            .unwrap()
            .contains(&fast.model));
    }
    // The prior selection cannot be used for prompts or resume.
    assert!(!endpoint.model_available(&fast).await);
    let restored = endpoint.set_option(choose("main-a")).await.unwrap();
    assert!(!serde_json::to_string(&restored).unwrap().contains("cheap"));
    assert!(endpoint.set_option(choose("cheap")).await.is_err());
    assert_eq!(
        endpoint
            .sessions
            .lock()
            .selected(&id, &endpoint.target)
            .unwrap(),
        endpoint.target
    );
}

use crate::error::ResponseResult;
use actix_web::HttpResponse;
use bamboo_engine::session_app::provider_model::{derive_model_ref, session_effective_model_ref};
use bamboo_engine::session_app::types::ChatTurnInput;
use uuid::Uuid;

pub(super) fn resolve_session_id(session_id: Option<&str>) -> String {
    session_id
        .map(ToString::to_string)
        .unwrap_or_else(|| Uuid::new_v4().to_string())
}

/// An omitted target continues an existing account and model together. A new
/// chat records its resolved pair before the first input can be published.
pub(super) fn bind_turn_model(
    input: &mut ChatTurnInput,
    existing: Option<&bamboo_domain::Session>,
    execution: Option<&crate::handlers::agent::execute::ExecuteRequest>,
    defaults: Option<&bamboo_engine::ModelRoster>,
    config: &bamboo_config::Config,
) -> ResponseResult<()> {
    // A confirmed session picker selection wins even over stale client echoes.
    if let Some(session) = existing.filter(|s| s.model_selection_revision().is_some()) {
        input.model.clone_from(&session.model);
        input.model_ref.clone_from(&session.model_ref);
        return Ok(());
    }
    let implicit = input.model.is_empty()
        && input.model_ref.is_none()
        && optional_non_empty(input.provider.as_deref()).is_none();
    if implicit {
        if let Some(saved) = existing.and_then(session_effective_model_ref) {
            input.model = saved.model.clone();
            input.model_ref = Some(saved);
            return Ok(());
        }
    }
    input.model = resolve_model(
        Some(&input.model),
        defaults.and_then(|d| d.model.as_deref()),
    )?;
    // An execution-only override is resolved at activation. A synthetic
    // session target would outrank it in the execution cascade.
    if implicit
        && config.features.provider_model_ref
        && !execution
            .is_some_and(|e| e.model_ref.is_some() || e.provider.is_some() || e.model.is_some())
    {
        input.model_ref = derive_model_ref(
            None,
            defaults.and_then(|d| d.provider_name.as_deref()),
            Some(&input.model),
        );
        // Pinning the pair moves resolution ahead of execute's chat-role
        // fallback. Keep that role's effort behind explicit turn choices.
        if existing.is_none()
            && input.reasoning_effort.is_none()
            && execution.is_none_or(|e| e.reasoning_effort.is_none())
        {
            if let (Some(selected), Some(roles)) = (&input.model_ref, &config.defaults) {
                if selected.provider == roles.chat.provider && selected.model == roles.chat.model {
                    input.reasoning_effort = roles.chat.reasoning_effort;
                }
            }
        }
    }
    Ok(())
}

/// Resolve the effective model for a chat turn: the request's `model` when
/// non-empty, otherwise `default_model` (the server's resolved default —
/// see `bamboo_engine::resolved_defaults::resolve_default_run_config`, the
/// SAME resolution the connect bridge and `GET /execute/defaults` use).
/// Errors only when NEITHER resolves to anything — i.e. the request omitted
/// `model` and the server has no default model configured at all (issue
/// #480: `model` is optional on `POST /chat`).
pub(super) fn resolve_model(
    requested_model: Option<&str>,
    default_model: Option<&str>,
) -> ResponseResult<String> {
    if let Some(model) = optional_non_empty(requested_model) {
        return Ok(model.to_string());
    }

    match optional_non_empty(default_model) {
        Some(model) => Ok(model.to_string()),
        None => Err(HttpResponse::BadRequest()
            .json(serde_json::json!({
                "error": crate::error::error_value(
                    "model is required and no default model is configured on this server"
                )
            }))
            .into()),
    }
}

pub(super) fn optional_non_empty(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|value| !value.is_empty())
}

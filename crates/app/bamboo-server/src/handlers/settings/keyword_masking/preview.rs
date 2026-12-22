//! Bounded Host-owner dry runs of the outbound text scanner.
use actix_web::{
    dev::HttpServiceFactory, http::StatusCode, middleware::DefaultHeaders, web, HttpMessage,
    HttpRequest, HttpResponse,
};
use bamboo_config::{KeywordEntry, KeywordMaskingConfig, MaskingPreviewError, MatchType};
use serde::{Deserialize, Deserializer};
use serde_json::json;
use tokio::sync::Semaphore;

use super::validation::validate_entry_limits;
use crate::app_state::AppState;
use crate::handlers::agent::actor_snapshot::{host_owner_authorized, host_owner_for_config};

// Compile untrusted draft regexes away from the request worker. Limit active
// jobs across workers and keep the permit until the blocking task itself exits.
static PREVIEWS: Semaphore = Semaphore::const_new(3);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Preview {
    #[serde(default = "legacy")]
    version: u8,
    text: String,
    #[serde(default, deserialize_with = "draft")]
    entries: Option<Vec<KeywordEntry>>,
    #[serde(default, deserialize_with = "present")]
    presets_v2: Option<bamboo_config::presets::Presets>,
    #[serde(default, deserialize_with = "present")]
    has_media: Option<bool>,
}

fn legacy() -> u8 {
    1
}

fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    input: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(input).map(Some)
}

// Only omission selects the published list. Reject nulls and unsupported rule
// options so a caller cannot accidentally preview a different policy.
fn draft<'de, D: Deserializer<'de>>(input: D) -> Result<Option<Vec<KeywordEntry>>, D::Error> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Rule {
        pattern: String,
        #[serde(default)]
        match_type: MatchType,
        #[serde(default = "enabled")]
        enabled: bool,
    }

    fn enabled() -> bool {
        true
    }

    Vec::<Rule>::deserialize(input).map(|rules| {
        Some(
            rules
                .into_iter()
                .map(|r| KeywordEntry {
                    pattern: r.pattern,
                    match_type: r.match_type,
                    enabled: r.enabled,
                })
                .collect(),
        )
    })
}

pub(crate) fn masking_preview_route() -> impl HttpServiceFactory {
    web::resource("/bamboo/keyword-masking/preview")
        .app_data(web::PayloadConfig::new(128 * 1024))
        .wrap(DefaultHeaders::new().add(("Cache-Control", "no-store")))
        .route(web::post().to(preview))
}

fn failure(status: StatusCode, code: &'static str) -> HttpResponse {
    HttpResponse::build(status).json(json!({"error": {"code": code}}))
}

/// Configured roles are hints for a dry run. There is no admitted session
/// here and no provider is resolved, contacted or inferred from Chat for Vision.
fn configured_roles(config: &bamboo_config::Config) -> serde_json::Value {
    let provider = config.effective_default_provider();
    let explicit = config.defaults.as_ref();
    let account = explicit
        .filter(|_| config.features.provider_model_ref)
        .map_or(provider, |roles| roles.chat.provider.as_str());
    let pair = |provider: &str, model: &str| {
        if [provider, model].iter().all(|s| {
            !s.is_empty()
                && s.len() <= 256
                && s.chars()
                    .all(|c| c.is_alphanumeric() || "-_./:+".contains(c))
                && !s.contains("://")
        }) {
            Some(json!({"provider":provider, "model":model}))
        } else {
            None
        }
    };
    let chat = config.get_model().and_then(|model| pair(account, &model));
    let vision = match explicit.and_then(|roles| roles.vision.as_ref()) {
        Some(role) => pair(&role.provider, &role.model),
        None => bamboo_config::account_vision_selection(config, account)
            .and_then(|(model, _)| pair(account, model)),
    };
    json!({"chat": chat, "vision": vision})
}

async fn preview(
    state: web::Data<AppState>,
    request: HttpRequest,
    body: web::Bytes,
) -> HttpResponse {
    if !host_owner_authorized(&state, &request).await {
        return failure(StatusCode::UNAUTHORIZED, "host_authentication_required");
    }
    if !request
        .content_type()
        .eq_ignore_ascii_case("application/json")
    {
        return failure(StatusCode::UNSUPPORTED_MEDIA_TYPE, "preview_json_required");
    }
    let Ok(Preview {
        text,
        entries,
        version,
        presets_v2,
        has_media,
    }) = serde_json::from_slice(&body)
    else {
        return failure(StatusCode::BAD_REQUEST, "invalid_preview");
    };
    match version {
        1 if presets_v2.is_none() && has_media.is_none() => {}
        2 if entries.is_some() == presets_v2.is_some() => {}
        _ => return failure(StatusCode::BAD_REQUEST, "invalid_preview"),
    }
    let source = if entries.is_some() {
        "draft"
    } else {
        "published"
    };
    let (policy, runtime, matches_published, roles) = {
        // Bind the published list and the receipt to the same generation.
        // Release the publication lock before compiling any pattern.
        let _io = state.config_io_lock.lock().await;
        let live = state.config.read().await;
        // A device may have been revoked while waiting for the publication lock.
        if !host_owner_for_config(&live, &request) {
            return failure(StatusCode::UNAUTHORIZED, "host_authentication_required");
        }
        let runtime = state
            .config_application
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .masking_runtime(&live);
        if version == 1 && live.keyword_masking.presets_v2.is_some() {
            return failure(StatusCode::CONFLICT, "preview_version_required");
        }
        let policy = match entries {
            None => live.keyword_masking.clone(),
            Some(entries) => KeywordMaskingConfig {
                entries,
                presets_v2,
            },
        };
        let matches_published = policy.entries == live.keyword_masking.entries
            && policy.presets_v2.as_ref().unwrap_or(&Default::default())
                == live
                    .keyword_masking
                    .presets_v2
                    .as_ref()
                    .unwrap_or(&Default::default());
        (
            policy,
            runtime,
            matches_published,
            (version == 2).then(|| configured_roles(&live)),
        )
    };
    if validate_entry_limits(&policy.entries).is_err() {
        return failure(StatusCode::BAD_REQUEST, "preview_rule_limit");
    }
    let enabled = policy.entries.iter().filter(|rule| rule.enabled).count();
    let Ok(permit) = PREVIEWS.try_acquire() else {
        return failure(StatusCode::TOO_MANY_REQUESTS, "preview_busy");
    };
    let result = web::block(move || {
        let _permit = permit;
        bamboo_llm::masking::preview(&policy, &text).map(|preview| (policy, preview))
    })
    .await;
    match result {
        Ok(Ok((policy, result))) => {
            let mut response = json!({
            "version": version,
            "source": source,
            "matches_published": matches_published,
            "provider_runtime": runtime,
            "enabled_rules": enabled,
            "replacements": result.report.replacements,
            "coverage": {
                "scope": if version==1{"manual_text"}else{"outbound_text"},
                "image_pixels": "not_checked",
                "file_bytes": "not_checked",
                "protocol_fields": "not_checked",
                "external_tools": "not_checked"
            }
            });
            let mut hold = result.report.hold;
            if version == 2 {
                let presets = policy.presets_v2.unwrap_or_default();
                if hold.is_none() && presets.strict && has_media.unwrap_or_default() {
                    hold = Some(bamboo_llm::masking::Hold::UncheckedMedia);
                }
                let categories=presets.actions.iter().map(|(category,action)|{
                    (category,json!({"action":action,"count":result.report.counts.get(category).copied().unwrap_or_default()}))
                }).collect::<std::collections::BTreeMap<_,_>>();
                response["categories"] = json!(categories);
                response["strict"] = json!(presets.strict);
                response["configured_roles"] = json!(roles);
                response["hold"] = json!(hold);
                response["coverage"]["text"] =
                    json!(if enabled != 0 || !presets.actions.is_empty() {
                        "checked"
                    } else {
                        "not_checked"
                    });
                response["placeholder_scope"] = json!("preview");
            }
            if hold.is_none() {
                response["text"] = json!(result.text);
            }
            HttpResponse::Ok().json(response)
        }
        Ok(Err(MaskingPreviewError::InvalidRule)) => {
            failure(StatusCode::BAD_REQUEST, "invalid_preview_rule")
        }
        Ok(Err(MaskingPreviewError::TooLarge)) => {
            failure(StatusCode::PAYLOAD_TOO_LARGE, "preview_size_limit")
        }
        Err(_) => failure(StatusCode::SERVICE_UNAVAILABLE, "preview_unavailable"),
    }
}

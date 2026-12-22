//! Bounded Host-owner dry runs of the manual outbound text scanner.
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
    text: String,
    #[serde(default, deserialize_with = "draft")]
    entries: Option<Vec<KeywordEntry>>,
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
    let Ok(Preview { text, entries }) = serde_json::from_slice(&body) else {
        return failure(StatusCode::BAD_REQUEST, "invalid_preview");
    };
    let source = if entries.is_some() {
        "draft"
    } else {
        "published"
    };
    let (policy, runtime, matches_published) = {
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
        let policy = match entries {
            None => live.keyword_masking.clone(),
            Some(entries) => KeywordMaskingConfig { entries },
        };
        let matches_published = policy.entries == live.keyword_masking.entries;
        (policy, runtime, matches_published)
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
        policy.preview_masking(&text)
    })
    .await;
    match result {
        Ok(Ok(result)) => HttpResponse::Ok().json(json!({
            "version": 1,
            "source": source,
            "matches_published": matches_published,
            "provider_runtime": runtime,
            "enabled_rules": enabled,
            "text": result.text,
            "replacements": result.replacements,
            "coverage": {
                "scope": "manual_text",
                "image_pixels": "not_checked",
                "file_bytes": "not_checked",
                "protocol_fields": "not_checked",
                "external_tools": "not_checked"
            }
        })),
        Ok(Err(MaskingPreviewError::InvalidRule)) => {
            failure(StatusCode::BAD_REQUEST, "invalid_preview_rule")
        }
        Ok(Err(MaskingPreviewError::TooLarge)) => {
            failure(StatusCode::PAYLOAD_TOO_LARGE, "preview_size_limit")
        }
        Err(_) => failure(StatusCode::SERVICE_UNAVAILABLE, "preview_unavailable"),
    }
}

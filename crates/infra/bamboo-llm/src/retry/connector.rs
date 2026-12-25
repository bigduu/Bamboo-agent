use reqwest::{Response, StatusCode};

pub(super) const CONNECTOR_BODY_LIMIT: usize = 16 * 1024;

/// Fail closed: this is the reported connector recovery diagnostic, not a
/// general auth-error or database-error allowlist. All 403s stay terminal.
pub(crate) fn is_connector_recovery(status: StatusCode, body: &str) -> bool {
    if status != StatusCode::UNAUTHORIZED || body.len() > CONNECTOR_BODY_LIMIT {
        return false;
    }
    let Ok(value) = serde_json::from_str::<serde_json::Value>(body) else {
        return false;
    };
    let error = value.get("error").unwrap_or(&value);
    // A conflicting gateway/credential code outranks a recovery-looking message.
    // Unknown codes fail closed until an observed contract establishes them.
    if [&value, error]
        .iter()
        .any(|value| value.get("code").is_some_and(|code| !code.is_null()))
    {
        return false;
    }
    if !matches!(
        error.get("type").and_then(|v| v.as_str()),
        Some("auth_error" | "authentication_error")
    ) {
        return false;
    }
    let Some(message) = error.get("message").and_then(|v| v.as_str()) else {
        return false;
    };
    let normalized = message
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase();
    let diagnostic = normalized
        .strip_prefix("authentication error, ")
        .unwrap_or(&normalized);
    diagnostic == "error in connector: error querying the database: fatal: the database system is not yet accepting connections detail: consistent recovery state has not been yet reached."
}

pub(super) async fn read_connector_body(response: &mut Response) -> reqwest::Result<String> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if body.len().saturating_add(chunk.len()) > CONNECTOR_BODY_LIMIT {
            return Ok("[upstream error response exceeded the diagnostic size limit]".to_string());
        }
        body.extend_from_slice(&chunk);
    }
    Ok(String::from_utf8_lossy(&body).into_owned())
}

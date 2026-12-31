//! Redact sensitive browser output consistently for history, live tools and questions.

/// Mirror the server's private browser resource boundary for presentation.
/// TUI API types are intentionally independent of the server permission crate.
pub(crate) fn is_browser_display_tool_name(tool_name: &str) -> bool {
    tool_name
        .trim()
        .rsplit("::")
        .next()
        .is_some_and(|name| name.trim().eq_ignore_ascii_case("browser"))
}

pub(crate) fn tool_name_for_display(tool_name: &str) -> String {
    if is_browser_display_tool_name(tool_name) {
        "browser".to_string()
    } else {
        tool_name.to_string()
    }
}

pub(super) fn is_private_browser_resource(tool_name: &str, resource: &str) -> bool {
    if is_browser_eval_tool_name(tool_name) {
        return resource.starts_with("browser_eval:");
    }
    if !is_browser_display_tool_name(tool_name) {
        return false;
    }
    let mut parts = resource.splitn(4, ':');
    if parts.next() != Some("browser")
        || !parts
            .next()
            .is_some_and(|epoch| epoch.parse::<u64>().is_ok())
    {
        return false;
    }
    match (parts.next(), parts.next()) {
        (Some("type" | "key"), Some(_)) => true,
        (Some("press"), Some("page")) => true,
        (Some("press"), Some(rest)) => rest.starts_with("focused:key:"),
        (Some("select_option"), Some(rest)) => rest.starts_with("options:"),
        (Some("set_file_input"), Some(rest)) => rest.starts_with("upload:"),
        (Some("dialog_respond"), Some(rest)) => rest.split(':').next().is_some_and(|id| {
            id.len() == 24
                && id
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        }),
        (Some("download"), Some(rest)) => rest.strip_prefix("css:").is_some_and(|digest| {
            digest.len() == 64
                && digest
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        }),
        _ => false,
    }
}

/// Legacy provider tool calls may retain a namespace such as `default::` in
/// live events and stored history. The executable name is the final segment.
pub(crate) fn is_browser_eval_tool_name(tool_name: &str) -> bool {
    tool_name
        .trim()
        .rsplit("::")
        .next()
        .is_some_and(|name| name.trim().eq_ignore_ascii_case("browser_eval"))
}

fn focused_browser_action<'a>(tool_name: &str, args: &'a serde_json::Value) -> Option<&'a str> {
    if !is_browser_display_tool_name(tool_name) {
        return None;
    }
    let action = args.get("action")?.as_str()?;
    match action {
        "type" | "key" | "dialog_respond" | "set_file_input" => Some(action),
        "press" if !valid_browser_press_target(args) => Some(action),
        _ => None,
    }
}

/// A display-only mirror of the browser permission target boundary. Invalid
/// targets never reach the browser, but their raw key must not be previewed.
fn valid_browser_press_target(args: &serde_json::Value) -> bool {
    let selector = args.get("selector").filter(|value| !value.is_null());
    let target = args.get("target").filter(|value| !value.is_null());
    match (selector, target) {
        (Some(serde_json::Value::String(value)), None) => !value.trim().is_empty(),
        (None, Some(serde_json::Value::Object(target))) => {
            let text = |key: &str, max: usize| {
                target
                    .get(key)
                    .and_then(serde_json::Value::as_str)
                    .filter(|value| !value.trim().is_empty() && value.encode_utf16().count() <= max)
            };
            let frame_valid =
                !target.contains_key("frame_selector") || text("frame_selector", 512).is_some();
            let exact_valid = target
                .get("exact")
                .is_none_or(serde_json::Value::is_boolean);
            let (required_valid, allowed): (bool, &[&str]) = match text("kind", 16) {
                Some("role") => (
                    text("role", 64).is_some_and(|role| {
                        role.chars()
                            .all(|character| character.is_ascii_lowercase() || character == '-')
                    }) && (!target.contains_key("name") || text("name", 256).is_some()),
                    &["kind", "role", "name", "exact", "frame_selector"],
                ),
                Some("label" | "text") => (
                    text("value", 256).is_some(),
                    &["kind", "value", "exact", "frame_selector"],
                ),
                _ => return false,
            };
            required_valid
                && frame_valid
                && exact_valid
                && target.keys().all(|key| allowed.contains(&key.as_str()))
        }
        _ => false,
    }
}

pub(crate) fn tool_arguments_for_display(tool_name: &str, raw: &str) -> String {
    if is_browser_eval_tool_name(tool_name) {
        return serde_json::json!({"tool":"browser_eval","source":"[redacted]"}).to_string();
    }
    if !is_browser_display_tool_name(tool_name) {
        return raw.to_string();
    }
    let Ok(args) = serde_json::from_str::<serde_json::Value>(raw) else {
        return "[browser arguments unavailable]".to_string();
    };
    if is_browser_download_args(tool_name, &args) {
        let mut display = serde_json::json!({"action":"download"});
        if let Some(epoch) = args
            .get("expected_epoch")
            .and_then(serde_json::Value::as_u64)
        {
            display["expected_epoch"] = serde_json::json!(epoch);
        }
        return display.to_string();
    }
    if args.get("data_base64").is_some() {
        return serde_json::json!({"action":"set_file_input","input":"[redacted]"}).to_string();
    }
    if let Some(action) = focused_browser_action(tool_name, &args) {
        return serde_json::json!({"action":action,"input":"[redacted]"}).to_string();
    }
    if args.get("action").and_then(serde_json::Value::as_str) == Some("select_option") {
        return serde_json::json!({"action":"select_option","selection":"[redacted]"}).to_string();
    }
    raw.to_string()
}

pub(super) fn is_browser_download_args(tool_name: &str, args: &serde_json::Value) -> bool {
    is_browser_display_tool_name(tool_name)
        && args.get("action").and_then(serde_json::Value::as_str) == Some("download")
}

pub(crate) fn is_browser_download_display_call(tool_name: &str, arguments: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(arguments)
        .ok()
        .is_some_and(|args| is_browser_download_args(tool_name, &args))
}

pub(crate) fn browser_download_result_for_display(raw: &str, success: bool) -> String {
    let pending = serde_json::from_str::<serde_json::Value>(raw)
        .ok()
        .is_some_and(|payload| {
            payload.get("status").and_then(serde_json::Value::as_str)
                == Some("awaiting_permission_approval")
                || payload.get("permission_request").is_some()
        });
    if pending {
        "Browser download awaiting permission approval"
    } else if success {
        "Browser download completed"
    } else {
        "Browser download failed"
    }
    .to_string()
}

fn has_download_result_key(raw: &str) -> bool {
    if !raw.trim_start().starts_with('{') {
        return false;
    }
    const KEY: &str = "\"data_base64\"";
    raw.match_indices(KEY)
        .any(|(start, _)| raw[start + KEY.len()..].trim_start().starts_with(':'))
}

fn has_select_result_key(raw: &str) -> bool {
    if !raw.trim_start().starts_with('{') {
        return false;
    }
    const KEY: &str = "\"selected_values\"";
    raw.match_indices(KEY)
        .any(|(start, _)| raw[start + KEY.len()..].trim_start().starts_with(':'))
}

pub(crate) fn tool_complete_result_for_display(
    tool_name: &str,
    raw: &str,
    unknown_tool: bool,
) -> String {
    if is_browser_eval_tool_name(tool_name) {
        let pending = serde_json::from_str::<serde_json::Value>(raw)
            .ok()
            .is_some_and(|payload| {
                payload.get("status").and_then(serde_json::Value::as_str)
                    == Some("awaiting_permission_approval")
                    || payload.get("permission_request").is_some()
            });
        return if pending {
            "Browser page JavaScript awaiting permission approval"
        } else {
            "Browser page JavaScript result hidden"
        }
        .to_string();
    }
    if unknown_tool {
        // A dropped ToolStart provides no authority for showing arbitrary
        // result bytes. Recognizable browser states receive fixed labels.
        if let Ok(payload) = serde_json::from_str::<serde_json::Value>(raw) {
            if payload
                .get("pending_dialog")
                .is_some_and(|dialog| !dialog.is_null())
            {
                return "Browser JavaScript dialog pending".to_string();
            }
            if payload.get("status").and_then(serde_json::Value::as_str)
                == Some("awaiting_permission_approval")
                || payload.get("permission_request").is_some()
            {
                return "Tool awaiting permission approval".to_string();
            }
            if payload.get("selected_values").is_some() {
                return "Browser options selected".to_string();
            }
        }
        if raw.contains("awaiting_permission_approval") || raw.contains("permission_request") {
            return "Tool awaiting permission approval".to_string();
        }
        if raw.contains("pending_dialog") || has_select_result_key(raw) {
            return "Browser result unavailable".to_string();
        }
        if has_download_result_key(raw) {
            return "Browser download result hidden".to_string();
        }
        return "Tool result hidden".to_string();
    }
    let browser = is_browser_display_tool_name(tool_name);
    let Ok(payload) = serde_json::from_str::<serde_json::Value>(raw) else {
        return if browser
            && (raw.contains("awaiting_permission_approval") || raw.contains("permission_request"))
        {
            "Browser input awaiting permission approval".to_string()
        } else if browser && (raw.contains("pending_dialog") || has_select_result_key(raw)) {
            "Browser result unavailable".to_string()
        } else if browser && has_download_result_key(raw) {
            "Browser download result hidden".to_string()
        } else if browser && raw.trim_start().starts_with('{') {
            // A truncated JSON result may end before data_base64 appears,
            // leaving a private filename or URL in its prefix. Snapshot text
            // has its own non-JSON envelope and remains visible below.
            "Browser result unavailable".to_string()
        } else {
            raw.to_string()
        };
    };
    let pending_approval = payload.get("status").and_then(serde_json::Value::as_str)
        == Some("awaiting_permission_approval");
    let nested_browser = payload.get("permission_request").is_some_and(|request| {
        request
            .get("tool_name")
            .and_then(serde_json::Value::as_str)
            .is_some_and(is_browser_display_tool_name)
    });
    let approval_clue = pending_approval || payload.get("permission_request").is_some();
    if browser
        && payload
            .get("pending_dialog")
            .is_some_and(|dialog| !dialog.is_null())
    {
        "Browser JavaScript dialog pending".to_string()
    } else if approval_clue && (browser || nested_browser) {
        "Browser input awaiting permission approval".to_string()
    } else if browser && payload.get("selected_values").is_some() {
        "Browser options selected".to_string()
    } else if browser && payload.get("data_base64").is_some() {
        "Browser download completed".to_string()
    } else {
        raw.to_string()
    }
}

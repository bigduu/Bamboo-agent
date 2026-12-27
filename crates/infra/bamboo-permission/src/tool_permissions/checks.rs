use super::*;

type CheckResult = Result<Option<Vec<PermissionContext>>, PermissionError>;

pub(super) fn requested_access(args: &Value) -> CheckResult {
    let reason = required_string_arg(args, "reason")?.trim();
    if reason.is_empty() {
        return Err(PermissionError::InvalidArguments(
            "Missing or invalid 'reason' parameter".to_string(),
        ));
    }
    let permissions = args
        .get("permissions")
        .and_then(Value::as_array)
        .filter(|permissions| !permissions.is_empty())
        .ok_or_else(|| {
            PermissionError::InvalidArguments("Missing or invalid 'permissions' array".to_string())
        })?;
    if permissions.len() > MAX_PROACTIVE_PERMISSION_BATCH {
        return Err(PermissionError::InvalidArguments(format!(
            "'permissions' array cannot contain more than {MAX_PROACTIVE_PERMISSION_BATCH} items"
        )));
    }
    let mut contexts = Vec::with_capacity(permissions.len());
    for (index, permission) in permissions.iter().enumerate() {
        let permission_type = permission
            .get("type")
            .and_then(Value::as_str)
            .and_then(parse_requested_permission_type)
            .ok_or_else(|| {
                PermissionError::InvalidArguments(format!(
                    "permissions[{index}] has an invalid permission type"
                ))
            })?;
        let resource = permission
            .get("resource")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|resource| !resource.is_empty())
            .ok_or_else(|| {
                PermissionError::InvalidArguments(format!(
                    "permissions[{index}] is missing a non-empty resource"
                ))
            })?;
        let description = permission
            .get("description")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|description| !description.is_empty())
            .unwrap_or_else(|| permission_type.description());
        contexts.push(PermissionContext::new(
            permission_type,
            resource,
            format!("Proactive request: {reason} — {description}"),
        ));
    }
    Ok(Some(contexts))
}

pub(super) fn shell(tool_name: &str, args: &Value) -> CheckResult {
    let command = shell_command(tool_name, args)
        .ok_or_else(|| {
            PermissionError::InvalidArguments("Missing or invalid shell command parameter".into())
        })?
        .trim();
    if command.is_empty() {
        return Err(PermissionError::InvalidArguments(
            "Missing or invalid 'command' parameter".to_string(),
        ));
    }

    // AST-based security analysis (bash_security). #560: exactly ONE
    // context per Bash call — the resource is always the bare
    // command, never mangled with a "SECURITY:" prefix, so whitelist
    // patterns and session grants (which glob-match against
    // `ctx.resource`) match uniformly regardless of whether the
    // analysis happened to notice a benign construct (`${…}`, an
    // `if`, a heredoc). The "Dangerous shell pattern" framing is
    // reserved for an actual `Deny` verdict; Allow-level warnings
    // (parameter expansion, control flow, command substitution, …)
    // are folded into the description as an informational note
    // instead of changing the request's identity/severity.
    let security = bash_security::analyze_command(command);
    // #556: AST-based (argv[0] basename), not a substring scan — see
    // `is_delete_command`.
    let is_delete = is_delete_command(command);

    let permission_type = if is_delete {
        PermissionType::DeleteOperation
    } else {
        PermissionType::ExecuteCommand
    };

    let mut description = if is_delete {
        format!("Delete operation via shell: {}", command)
    } else {
        format!("Execute command: {}", command)
    };
    if security.verdict == bash_security::BashVerdict::Deny {
        description = format!(
            "Dangerous shell pattern detected: {} — {}",
            security.summary(),
            description
        );
    } else if security.is_dangerous() {
        description = format!("{} (note: {})", description, security.summary());
    }

    Ok(Some(vec![PermissionContext::new(
        permission_type,
        command,
        description,
    )]))
}

pub(super) fn memory(tool_name: &str, args: &Value) -> CheckResult {
    let action = required_string_arg(args, "action")?
        .trim()
        .to_ascii_lowercase();
    let bamboo_dir = bamboo_config::paths::bamboo_dir();
    let session_memory_dir = bamboo_config::paths::path_to_display_string(
        &bamboo_dir.join("memory").join("v1").join("sessions"),
    );
    let global_memory_dir = bamboo_config::paths::path_to_display_string(
        &bamboo_dir
            .join("memory")
            .join("v1")
            .join("scopes")
            .join("global"),
    );
    let project_memory_dir = bamboo_config::paths::path_to_display_string(
        // The permission classifier has no trusted session context, so
        // it cannot resolve the exact Project or Section. Section uses
        // the Project write gate. The memory tool validates the
        // assignment and binds the actual scope before writing.
        &bamboo_dir.join("projects"),
    );
    let context = |resource: String| {
        PermissionContext::new(
            PermissionType::WriteFile,
            resource.clone(),
            format!("{} action={} in {}", tool_name, action, resource),
        )
    };
    let ambiguous_durable_contexts = || {
        vec![
            context(global_memory_dir.clone()),
            context(project_memory_dir.clone()),
        ]
    };
    let scope = args
        .get("scope")
        .and_then(Value::as_str)
        .map(str::trim)
        .map(str::to_ascii_lowercase);
    let scoped_durable_contexts = || match scope.as_deref() {
        Some("global") => vec![context(global_memory_dir.clone())],
        Some("project" | "section") => vec![context(project_memory_dir.clone())],
        // Invalid/missing scope fails closed at the permission boundary.
        // The tool may later reject the arguments, but no durable write
        // can be authorized by a resource from only one possible scope.
        _ => ambiguous_durable_contexts(),
    };
    let write_contexts = match action.as_str() {
        "session_append" | "session_replace" | "session_clear" => {
            Some(vec![context(session_memory_dir)])
        }
        "write" | "rebuild" => Some(scoped_durable_contexts()),
        // These actions identify existing memories by id(s), so the
        // classifier cannot know whether execution will mutate the
        // Global store or a scope in the assigned Project.
        "merge" | "split" | "consolidate" => Some(ambiguous_durable_contexts()),
        "purge"
            if scope.as_deref() != Some("section")
                && args
                    .get("id")
                    .and_then(Value::as_str)
                    .is_some_and(|id| !id.trim().is_empty()) =>
        {
            Some(ambiguous_durable_contexts())
        }
        "purge" => Some(scoped_durable_contexts()),
        _ => None,
    };
    Ok(write_contexts)
}

pub(super) fn browser_eval(args: &Value) -> CheckResult {
    if args.get("session_id").is_some() || args.get("instance").is_some() {
        return Err(PermissionError::InvalidArguments(
            "browser_eval is bound to the current chat workbench".into(),
        ));
    }
    let code = required_string_arg(args, "code")?;
    if code.trim().is_empty() || code.len() > 8 * 1024 {
        return Err(PermissionError::InvalidArguments(
            "browser_eval code must be nonempty and at most 8 KiB".into(),
        ));
    }
    let epoch = args
        .get("expected_epoch")
        .and_then(Value::as_u64)
        .filter(|epoch| *epoch < ISOLATED_BROWSER_EPOCH)
        .ok_or_else(|| {
            PermissionError::InvalidArguments("browser_eval requires a safe expected_epoch".into())
        })?;
    let expected_url = required_string_arg(args, "expected_url")?;
    if expected_url.len() > 8 * 1024 {
        return Err(PermissionError::InvalidArguments(
            "browser_eval expected_url exceeds 8 KiB".into(),
        ));
    }
    let display_origin = if expected_url == "about:blank" {
        "about:blank".to_string()
    } else {
        let parsed = url::Url::parse(expected_url).map_err(|error| {
            PermissionError::InvalidArguments(format!("invalid browser_eval URL: {error}"))
        })?;
        if !matches!(parsed.scheme(), "http" | "https")
            || !parsed.username().is_empty()
            || parsed.password().is_some()
        {
            return Err(PermissionError::InvalidArguments(
                "browser_eval requires an http(s) URL without credentials or about:blank".into(),
            ));
        }
        parsed.origin().ascii_serialization()
    };
    // JSON tuple encoding keeps the URL and source unambiguous even if
    // either contains delimiter bytes. The persistent keyed digest
    // survives a parked one-shot approval across daemon restarts.
    let fingerprint_input =
        serde_json::to_string(&(expected_url, code)).expect("two strings always serialize as JSON");
    let fingerprint = browser_persistent_fingerprint("browser-eval-v1", &fingerprint_input)?;
    Ok(Some(vec![PermissionContext::new(
        PermissionType::BrowserInteraction,
        format!("browser_eval:{epoch}:{fingerprint}"),
        format!(
            "Execute browser page JavaScript on {display_origin}. {BROWSER_PAGE_TRAFFIC_NOTICE}"
        ),
    )]))
}

pub(super) fn browser(tool_name: &str, args: &Value) -> CheckResult {
    let isolated = isolated_browser_request(args)?;
    let action = required_string_arg(args, "action")?;
    if action != "set_file_input" && args.get("data_base64").is_some() {
        return Err(PermissionError::InvalidArguments(
            "browser file bytes require set_file_input".into(),
        ));
    }
    let mut permissions = match action {
        "close_isolated" if isolated => {
            let epoch = args
                .get("expected_epoch")
                .and_then(Value::as_u64)
                .ok_or_else(|| {
                    PermissionError::InvalidArguments(
                        "close_isolated requires expected_epoch".into(),
                    )
                })?;
            Ok(Some(vec![PermissionContext::new(
                PermissionType::BrowserInteraction,
                format!("browser:{epoch}:close_isolated:instance"),
                "Close this chat's isolated browser",
            )]))
        }
        "navigate" => {
            let raw = required_string_arg(args, "url")?;
            let url = url::Url::parse(raw).map_err(|error| {
                PermissionError::InvalidArguments(format!("invalid browser URL: {error}"))
            })?;
            if !matches!(url.scheme(), "http" | "https")
                || !url.username().is_empty()
                || url.password().is_some()
            {
                return Err(PermissionError::InvalidArguments(
                    "browser navigation requires an http(s) URL without credentials".into(),
                ));
            }
            Ok(Some(vec![PermissionContext::new(
                PermissionType::HttpRequest,
                url.as_str(),
                format!(
                    "Navigate browser to {}. {BROWSER_PAGE_TRAFFIC_NOTICE}",
                    url.origin().ascii_serialization()
                ),
            )]))
        }
        "hover" | "drag" => {
            let epoch = args
                .get("expected_epoch")
                .and_then(Value::as_u64)
                .ok_or_else(|| {
                    PermissionError::InvalidArguments(
                        "browser interaction requires expected_epoch from a snapshot".into(),
                    )
                })?;
            let (target, description) = browser_pointer_target(action, args)?;
            Ok(Some(vec![PermissionContext::new(
                PermissionType::BrowserInteraction,
                format!("browser:{epoch}:{action}:{target}"),
                description,
            )]))
        }
        "dialog_respond" => {
            let epoch = args
                .get("expected_epoch")
                .and_then(Value::as_u64)
                .ok_or_else(|| {
                    PermissionError::InvalidArguments(
                        "browser dialog response requires expected_epoch".into(),
                    )
                })?;
            let dialog_id = required_string_arg(args, "dialog_id")?;
            if dialog_id.len() != 24
                || !dialog_id
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
            {
                return Err(PermissionError::InvalidArguments(
                    "browser dialog_id must be a 24-character lowercase hex ID".into(),
                ));
            }
            let accept = args.get("accept").and_then(Value::as_bool).ok_or_else(|| {
                PermissionError::InvalidArguments("browser dialog response requires accept".into())
            })?;
            let text = match args.get("text") {
                None | Some(Value::Null) => None,
                Some(value) => Some(
                    value
                        .as_str()
                        .filter(|text| text.encode_utf16().count() <= 4096)
                        .ok_or_else(|| {
                            PermissionError::InvalidArguments("invalid browser dialog text".into())
                        })?,
                ),
            };
            if !accept && text.is_some() {
                return Err(PermissionError::InvalidArguments(
                    "dismissed browser dialog cannot include text".into(),
                ));
            }
            let choice = if accept { "accept" } else { "dismiss" };
            let text_identity = match text {
                Some(text) => browser_persistent_fingerprint("dialog-response-v1", text)?,
                None => "none".to_string(),
            };
            Ok(Some(vec![PermissionContext::new(
                PermissionType::BrowserInteraction,
                format!("browser:{epoch}:dialog_respond:{dialog_id}:{choice}:{text_identity}"),
                "Answer pending browser dialog",
            )]))
        }
        "download" => {
            let epoch = args
                .get("expected_epoch")
                .and_then(Value::as_u64)
                .ok_or_else(|| {
                    PermissionError::InvalidArguments(
                        "browser interaction requires expected_epoch from a snapshot".into(),
                    )
                })?;
            let fields = args.as_object().ok_or_else(|| {
                PermissionError::InvalidArguments(
                    "browser download accepts only a CSS selector and expected_epoch".into(),
                )
            })?;
            if fields.keys().any(|key| {
                !matches!(
                    key.as_str(),
                    "action" | "instance" | "selector" | "expected_epoch"
                )
            }) {
                return Err(PermissionError::InvalidArguments(
                    "browser download accepts only a CSS selector and expected_epoch".into(),
                ));
            }
            let selector = browser_pointer_selector(args, "selector")?;
            let fingerprint = browser_persistent_fingerprint("download-selector-v1", selector)?;
            Ok(Some(vec![PermissionContext::new(
                PermissionType::BrowserInteraction,
                format!("browser:{epoch}:download:css:{fingerprint}"),
                "Download from selected browser element",
            )]))
        }
        "set_file_input" => {
            validate_browser_file_input(args)?;
            let epoch = args["expected_epoch"].as_u64().expect("validated epoch");
            let identity = serde_json::json!([
                args["selector"],
                args["filename"],
                args["mime_type"],
                args["data_base64"],
            ]);
            let fingerprint =
                browser_persistent_fingerprint("file-input-v1", &identity.to_string())?;
            Ok(Some(vec![PermissionContext::new(
                PermissionType::BrowserInteraction,
                format!("browser:{epoch}:set_file_input:upload:{fingerprint}"),
                "Set one in-memory browser file input",
            )]))
        }
        "click" | "click_at" | "fill" | "select_option" | "type" | "press" | "key" | "scroll"
        | "history" | "viewport" | "new_tab" | "activate_tab" | "close_tab" => {
            let focused_input = is_focused_browser_input(tool_name, args);
            // Bind remembered grants to the page generation. Navigation
            // increments the epoch, so a selector approved on one site
            // cannot silently carry authority to the next site.
            let epoch = args
                .get("expected_epoch")
                .and_then(Value::as_u64)
                .ok_or_else(|| {
                    PermissionError::InvalidArguments(
                        "browser interaction requires expected_epoch from a snapshot".into(),
                    )
                })?;
            let semantic = if matches!(action, "click" | "fill" | "press") {
                browser_semantic_target(args)?
            } else {
                None
            };
            let target = match action {
                "new_tab" => "new".to_string(),
                "activate_tab" | "close_tab" => browser_tab_id_arg(args)?.to_string(),
                "click" | "fill" => match &semantic {
                    Some((identity, _)) => identity.clone(),
                    None => required_string_arg(args, "selector")?.to_string(),
                },
                "select_option" => {
                    if args.get("target").is_some_and(|value| !value.is_null()) {
                        return Err(PermissionError::InvalidArguments(
                            "browser select_option accepts only a CSS selector".into(),
                        ));
                    }
                    let selector = required_string_arg(args, "selector")?;
                    if selector.trim().is_empty() || selector.encode_utf16().count() > 512 {
                        return Err(PermissionError::InvalidArguments(
                            "browser select requires a bounded CSS selector".into(),
                        ));
                    }
                    let values = args
                        .get("values")
                        .and_then(Value::as_array)
                        .filter(|values| (1..=16).contains(&values.len()))
                        .ok_or_else(|| {
                            PermissionError::InvalidArguments(
                                "browser select requires 1..16 option values".into(),
                            )
                        })?;
                    if values
                        .iter()
                        .any(|value| value.as_str().is_none_or(|value| value.len() > 512))
                    {
                        return Err(PermissionError::InvalidArguments(
                            "browser select option values must be bounded strings".into(),
                        ));
                    }
                    let payload = serde_json::json!([selector, values]).to_string();
                    let fingerprint = browser_persistent_fingerprint("select-option-v1", &payload)?;
                    format!("options:{fingerprint}")
                }
                "press" => match &semantic {
                    Some((identity, _)) => identity.clone(),
                    None => match args.get("selector") {
                        None | Some(Value::Null) => "focused".to_string(),
                        Some(value) => value
                            .as_str()
                            .filter(|selector| !selector.trim().is_empty())
                            .ok_or_else(|| {
                                PermissionError::InvalidArguments(
                                    "browser press selector must be nonempty".into(),
                                )
                            })?
                            .to_string(),
                    },
                },
                "scroll" => args
                    .get("selector")
                    .and_then(Value::as_str)
                    .unwrap_or("page")
                    .to_string(),
                "history" => {
                    let direction = required_string_arg(args, "direction")?;
                    if !matches!(direction, "back" | "forward" | "reload") {
                        return Err(PermissionError::InvalidArguments(
                            "invalid browser history direction".into(),
                        ));
                    }
                    direction.to_string()
                }
                "viewport" => {
                    let width = args.get("width").and_then(Value::as_u64);
                    let height = args.get("height").and_then(Value::as_u64);
                    match (width, height) {
                        (Some(width @ 320..=1200), Some(height @ 240..=1000)) => {
                            format!("{width}x{height}")
                        }
                        _ => {
                            return Err(PermissionError::InvalidArguments(
                                "browser viewport must be within 320..1200 by 240..1000".into(),
                            ));
                        }
                    }
                }
                "click_at" => {
                    let coordinate = |name| {
                        args.get(name)
                            .and_then(Value::as_f64)
                            .filter(|value| value.is_finite() && *value >= 0.0)
                            .ok_or_else(|| {
                                PermissionError::InvalidArguments(format!(
                                    "browser requires nonnegative {name}"
                                ))
                            })
                    };
                    let x = coordinate("x")?;
                    let y = coordinate("y")?;
                    let button = match args.get("button") {
                        None => "left",
                        Some(value) => value.as_str().ok_or_else(|| {
                            PermissionError::InvalidArguments("invalid browser button".into())
                        })?,
                    };
                    if !matches!(button, "left" | "right" | "middle") {
                        return Err(PermissionError::InvalidArguments(
                            "invalid browser button".into(),
                        ));
                    }
                    format!("{x},{y},{button}")
                }
                "type" => {
                    let text = required_string_arg(args, "text")?;
                    format!("focused:{}", browser_focused_type_fingerprint(text)?)
                }
                "key" => {
                    let key = browser_press_key(args)?;
                    browser_persistent_fingerprint("focused-key-v1", key)?
                }
                _ => unreachable!(),
            };
            let description = if action == "select_option" {
                "Select native browser options".to_string()
            } else if action == "type" {
                "Type into focused browser element".to_string()
            } else if focused_input && action == "key" {
                "Send key to focused browser element".to_string()
            } else if focused_input && action == "press" {
                "Press key on focused browser element".to_string()
            } else if let Some((_, semantic_description)) = &semantic {
                format!("Browser {action} on {semantic_description}")
            } else {
                format!("Browser {action} on {target}")
            };
            let target = if action == "fill" && semantic.is_some() {
                let text = required_string_arg(args, "text")?;
                format!("{target}:text:{}", browser_type_fingerprint(text))
            } else if action == "press" {
                let key = browser_press_key(args)?;
                if focused_input {
                    format!(
                        "{target}:key:{}",
                        browser_persistent_fingerprint("focused-press-v1", key)?
                    )
                } else if semantic.is_none() {
                    // CSS selectors are arbitrary text. Prefix their
                    // resource namespace so a selector literally
                    // named `focused` cannot impersonate the private
                    // focused-input marker after restart.
                    format!("css:{target}:key:{}", browser_target_fingerprint(key))
                } else {
                    format!("{target}:key:{}", browser_target_fingerprint(key))
                }
            } else {
                target
            };
            Ok(Some(vec![PermissionContext::new(
                PermissionType::BrowserInteraction,
                format!("browser:{epoch}:{action}:{target}"),
                description,
            )]))
        }
        "tabs" | "snapshot" | "screenshot" => Ok(None),
        _ => Err(PermissionError::InvalidArguments(
            "unknown browser action".into(),
        )),
    }?;
    if isolated {
        for context in permissions.iter_mut().flatten() {
            context
                .operation_description
                .insert_str(0, "Isolated browser · ");
        }
    }
    Ok(permissions)
}

pub(super) fn subagent(args: &Value) -> CheckResult {
    // This gate runs before the compact facade normalizes its intent.
    // Classify the resulting operation, not every missing `action` as
    // a legacy create. Canonical lineage/request checks still run in
    // the tool for parent questions, replies and inspections.
    if args["intent"] == "wait" && args.get("until").is_some_and(Value::is_object) {
        let wait: bamboo_domain::ConditionWait = serde_json::from_value(args["until"].clone())
            .map_err(|_| PermissionError::InvalidArguments("Invalid condition wait".into()))?;
        if wait.conditions.iter().any(|c| c.kind.forge()) {
            return Ok(Some(vec![PermissionContext::new(PermissionType::HttpRequest,
                        "https://api.github.com/graphql","Observe GitHub delivery status for the current workspace origin until the wait deadline")]));
        }
    }
    let Some(action) = subagent_permission_action(args)? else {
        return Ok(None);
    };
    match action.as_str() {
        "create"
            if args.get("action").is_none()
                && args.get("role").and_then(Value::as_str)
                    == Some(bamboo_domain::session::tool_authority::TICKET_CREATOR_ROLE) =>
        {
            // The server binds this reserved role to a one-shot, tool-free
            // draft publisher with its own write-scope and feature checks.
            Ok(None)
        }
        // Spawn / run / drive a child agent = independent compute + full toolset.
        "create" | "run" | "send_message" => Ok(Some(vec![PermissionContext::new(
            PermissionType::ExecuteCommand,
            format!("SubAgent {action}"),
            format!("SubAgent {action}: spawn/run a child agent session"),
        )])),
        // Mutate an already-created child session.
        "update" | "cancel" => Ok(Some(vec![PermissionContext::new(
            PermissionType::WriteFile,
            format!("SubAgent {action}"),
            format!("SubAgent {action}: modify a child session"),
        )])),
        "delete" => Ok(Some(vec![PermissionContext::new(
            PermissionType::DeleteOperation,
            "SubAgent delete",
            "SubAgent delete: remove a child session",
        )])),
        // Wait and read-only actions need no permission context.
        _ => Ok(None),
    }
}

pub(super) fn session_control(args: &Value) -> CheckResult {
    let action = required_string_arg(args, "action")?;
    // Read-only observations grant no execution authority. The Host
    // still validates the original Supervisor and its observation scope.
    if matches!(
        action,
        "scope" | "directory" | "wait_outcomes" | "verify_delivery"
    ) {
        return Ok(None);
    }
    if action == "decide_approval" {
        let target = required_string_arg(args, "target_session_id")?;
        bamboo_domain::validate_supervisor_target_id(target)
            .map_err(|error| PermissionError::InvalidArguments(error.into()))?;
        // The native Host owns the exact timed, one-shot authority.
        // Requiring a second permission request here would delegate
        // the approval of an approval.
        return Ok(None);
    }
    if action == "observe_run" {
        let target = bamboo_domain::SupervisorCurrentUserTarget::deserialize(
            args.get("target_ref").unwrap_or(&Value::Null),
        )
        .map_err(|_| {
            PermissionError::InvalidArguments(
                "session_control observe_run requires a valid target_ref".into(),
            )
        })?;
        let supplied_id = args
            .get("target_session_id")
            .map(|_| required_string_arg(args, "target_session_id"))
            .transpose()?;
        target
            .validate_root_run_target_id(supplied_id)
            .map_err(|error| PermissionError::InvalidArguments(error.into()))?;
        return Ok(None);
    }
    if matches!(action, "wait_run" | "cancel") {
        let target = required_string_arg(args, "target_session_id")?;
        bamboo_domain::validate_supervisor_target_id(target)
            .map_err(|error| PermissionError::InvalidArguments(error.into()))?;
        let run = required_string_arg(args, "expected_run_id")?;
        if !bamboo_domain::valid_session_run_id(run) {
            return Err(PermissionError::InvalidArguments(format!(
                "session_control {action} requires a valid expected_run_id"
            )));
        }
        if action == "wait_run" {
            return Ok(None);
        }
        return Ok(Some(vec![PermissionContext::new(
            PermissionType::ExecuteCommand,
            format!("session_control cancel {target}"),
            "session_control cancel: request cancellation of one exact observed Root run",
        )]));
    }
    if action == "create" {
        let request = args
            .get("request")
            .filter(|request| request.is_object())
            .ok_or_else(|| {
                PermissionError::InvalidArguments("session_control create requires request".into())
            })?;
        return root_creation_permissions(request, "session_control create");
    }
    if action != "followup" {
        return Err(PermissionError::InvalidArguments(
            "unsupported session_control action".into(),
        ));
    }
    let target = required_string_arg(args, "target_session_id")?;
    Ok(Some(vec![PermissionContext::new(
        PermissionType::ExecuteCommand,
        format!("session_control followup {target}"),
        "session_control followup: continue an existing independent Root",
    )]))
}

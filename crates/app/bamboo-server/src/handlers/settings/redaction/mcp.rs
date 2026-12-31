use bamboo_domain::JsonFields;
use bamboo_llm::Config;
use serde_json::{Map, Value};

pub(super) fn redact_mcp_for_api(root: &mut Map<String, Value>, config: &Config) {
    // MCP config may contain credentials in env vars / headers. Do not return either plaintext
    // or encrypted blobs to clients; return presence flags instead.
    //
    // On disk / API we use the mainstream `mcpServers` key (map form). We still support
    // older installs that may have been serialized as `mcp` (legacy list form).
    if let Some(mcp_servers) = root.object_field_mut("mcpServers") {
        redact_mcp_servers_map(mcp_servers);
    } else if let Some(mcp) = root.object_field_mut("mcp") {
        redact_legacy_mcp(mcp, config);
    }
}

fn redact_mcp_servers_map(mcp_servers: &mut Map<String, Value>) {
    for (_server_id, server_cfg) in mcp_servers.iter_mut() {
        let Some(server_obj) = server_cfg.as_object_mut() else {
            continue;
        };

        if server_obj.get("command").is_some() {
            redact_stdio_server(server_obj);
        }

        if server_obj.get("url").is_some() {
            redact_sse_server(server_obj);
        }
    }
}

fn mark_configured(fields: &mut Map<String, Value>) {
    for value in fields.values_mut() {
        *value = Value::Bool(true);
    }
}

fn encrypted_environment(server: &mut Map<String, Value>) -> Map<String, Value> {
    let Some(Value::Object(mut env)) = server.remove("env_encrypted") else {
        return Map::new();
    };
    mark_configured(&mut env);
    env
}

fn redact_stdio_server(server: &mut Map<String, Value>) {
    let encrypted = encrypted_environment(server);
    if let Some(env) = server.object_field_mut("env") {
        mark_configured(env);
    } else if !encrypted.is_empty() {
        server.insert("env".into(), Value::Object(encrypted));
    }
}

fn redact_sse_server(server: &mut Map<String, Value>) {
    if let Some(headers) = server.object_field_mut("headers") {
        mark_configured(headers);
    }
    redact_header_list(server);
}

fn redact_legacy_mcp(mcp: &mut Map<String, Value>, config: &Config) {
    // Legacy list-form redaction (best-effort).
    if let Some(servers) = mcp.array_field_mut("servers") {
        for server in servers.iter_mut() {
            let Some(server_obj) = server.as_object_mut() else {
                continue;
            };
            let server_id = server_obj.str_field("id").unwrap_or_default().to_string();

            let Some(transport) = server_obj.object_field_mut("transport") else {
                continue;
            };

            let transport_type = transport.str_field("type").unwrap_or_default();

            match transport_type {
                "stdio" => redact_legacy_stdio_transport(transport, &server_id, config),
                "streamable_http" => redact_header_list(transport),
                _ => {}
            }
        }
    }
}

fn redact_legacy_stdio_transport(
    transport: &mut Map<String, Value>,
    server_id: &str,
    config: &Config,
) {
    let mut env = encrypted_environment(transport);
    if env.is_empty() {
        let runtime = config
            .mcp
            .servers
            .iter()
            .find(|server| server.id == server_id);
        if let Some(bamboo_mcp::TransportConfig::Stdio(stdio)) = runtime.map(|s| &s.transport) {
            env.extend(stdio.env.keys().map(|key| (key.clone(), Value::Bool(true))));
        }
    }
    transport.insert("env".into(), Value::Object(env));
}

fn redact_header_list(transport: &mut Map<String, Value>) {
    if let Some(headers) = transport.array_field_mut("headers") {
        for header in headers.iter_mut() {
            let Some(header_obj) = header.as_object_mut() else {
                continue;
            };
            header_obj.remove("value_encrypted");
            header_obj.remove("value");
            header_obj.remove("credential_ref");
            header_obj.insert("configured".to_string(), Value::Bool(true));
        }
    }
}

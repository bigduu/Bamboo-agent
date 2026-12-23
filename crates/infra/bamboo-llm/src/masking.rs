//! Last-moment outbound masking of the serialized provider request.
//!
//! Scan text at its wire position. Preserve protocol identifiers, signatures,
//! schema constraints and opaque media. Inside supported tool documents, scan
//! string values irrespective of key names. Keys and protocol tokens can carry
//! private data and remain outside this text-only policy.

mod activity;
pub use activity::Activity;
mod encoded;
mod policy;
mod restore;
use policy::Scan;
pub use policy::{is_hold, MEDIA_HOLD, VISION_HOLD};
pub use policy::{preview, Hold, Preview, Report};
pub(crate) use policy::{Conversation, ProviderMasking};
pub use restore::Restore;

use bamboo_config::KeywordMaskingConfig;
use serde_json::Value;

/// Wire keys outside tool documents whose direct string values are identifiers,
/// enums, names, signatures, opaque/binary blobs the wire protocol matches on.
/// Masking these would break tool-call correlation, routing, role/type dispatch,
/// thinking-signature verification, or corrupt base64/encrypted payloads, so their
/// direct string value is never masked. (Nested objects/arrays under such a key are
/// still scanned normally — only the immediate string is exempt.)
///
/// ASSUMPTION: these positions carry protocol tokens (IDs, enums, names, MIME
/// types, URIs, base64) — NOT user free text. A secret deliberately embedded in one
/// of them (e.g. a credential in a `url`/`fileUri` query string) therefore ships
/// UNMASKED; that is an accepted trade-off (masking these would corrupt the wire).
/// Both snake_case (OpenAI/Anthropic) and camelCase (Gemini) spellings are listed so
/// the exemption is consistent across wire formats.
const STRUCTURAL_KEYS: &[&str] = &[
    // Identifiers / correlation
    "id",
    "call_id",
    "tool_call_id",
    "tool_use_id", // Anthropic tool-result correlation
    "item_id",
    "response_id",
    "previous_response_id",
    "tool_id",
    "file_id",
    "container_id",
    // Enums / structure
    "type",
    "role",
    "object",
    "finish_reason",
    "status",
    "index",
    // Routing / dispatch
    "model",
    "name",
    "url",
    "fileUri", // Gemini file URI (aligns with `url`)
    // Opaque / verification / binary
    "signature",
    "encrypted_content",
    "encrypted_index",
    "data",
    "media_type",
    "mimeType", // Gemini MIME type (aligns with `media_type`)
];

/// Mask the final request copy. The caller's transcript and executable tool
/// arguments are never rewritten by this pass.
pub fn mask_outbound_body(
    body: &mut Value,
    config: &KeywordMaskingConfig,
) -> Result<(), crate::provider::LLMError> {
    ProviderMasking::from(config.clone()).apply(body, "standalone", "standalone")
}

/// Context belongs to the wire position, never to a key inside a user document.
/// Array elements inherit the position of their containing field.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Context {
    Root,
    Message,
    ToolMessage,
    ContentBlock,
    SignedThinking,
    ToolUse,
    ResultBlock,
    SearchBlock,
    SearchResult,
    ToolReference,
    ReplayTools,
    ResponseCall,
    ResponseOutput,
    ToolResult,
    ToolCall,
    Function,
    ResponseItem,
    ResponseIdentity,
    Reasoning,
    ToolChoice,
    CacheControl,
    ImageReference,
    GeminiThinking,
    ResponsePart,
    GeminiContent,
    GeminiControl,
    GeminiPart,
    GeminiFunction,
    Tool,
    Format,
    Schema,
    SchemaMap,
    Document,
    Encoded,
    Opaque,
    Other,
}

impl Context {
    fn is_media(self, map: &serde_json::Map<String, Value>) -> bool {
        match self {
            Self::ContentBlock | Self::ToolResult | Self::ResponsePart | Self::ResponseItem => {
                matches!(
                    map.get("type").and_then(Value::as_str),
                    Some(
                        "image"
                            | "image_url"
                            | "document"
                            | "file"
                            | "input_audio"
                            | "input_image"
                            | "input_file"
                            | "audio"
                            | "video"
                    )
                )
            }
            Self::GeminiPart | Self::GeminiFunction => [
                "inlineData",
                "fileData",
                "inline_data",
                "file_data",
                "parts",
            ]
            .iter()
            .any(|key| map.contains_key(*key)),
            _ => false,
        }
    }
    fn object(self, parent: &serde_json::Map<String, Value>) -> Self {
        use Context::*;
        let kind = parent.get("type").and_then(Value::as_str);
        match (self, kind) {
            (Message, _)
                if matches!(
                    parent.get("role").and_then(Value::as_str),
                    Some("tool" | "function")
                ) =>
            {
                ToolMessage
            }
            (ContentBlock, Some("thinking"))
                if parent
                    .get("signature")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty()) =>
            {
                SignedThinking
            }
            (ContentBlock, Some("tool_use" | "server_tool_use")) => ToolUse,
            (ContentBlock, Some("tool_result")) => ResultBlock,
            (ContentBlock, Some("tool_search_tool_result")) => SearchBlock,
            (ToolResult, Some("tool_reference")) => ToolReference,
            (ResponseItem, Some("tool_search_output" | "additional_tools")) => ReplayTools,
            (ResponseItem, Some("function_call" | "tool_search_call")) => ResponseCall,
            (ResponseItem, Some("function_call_output")) => ResponseOutput,
            _ => self,
        }
    }

    fn child(self, key: &str, value: &Value) -> Self {
        use Context::*;
        match (self, key) {
            // Native tool arguments and results are data, even when their keys
            // happen to be called name, signature, type, data or id.
            (Document | Encoded, _) => Document,
            (
                Root,
                "tool_choice"
                | "function_call"
                | "reasoning_effort"
                | "service_tier"
                | "truncation"
                | "parallel_tool_calls"
                | "prompt_cache_retention",
            ) if value.is_string() => Opaque,
            (Root, "include" | "modalities")
                if value
                    .as_array()
                    .is_some_and(|a| a.iter().all(Value::is_string)) =>
            {
                Opaque
            }
            (Root, "system") => ContentBlock,
            (
                Root | ContentBlock | SignedThinking | ToolUse | ResultBlock | SearchBlock | Tool,
                "cache_control",
            )
            | (Root, "prompt_cache_options")
            | (ResponsePart | ToolResult, "prompt_cache_breakpoint") => CacheControl,
            (CacheControl, "ttl" | "mode") if value.is_string() => Opaque,
            (ContentBlock | ToolResult, "image_url") if value.is_object() => ImageReference,
            (ImageReference | ResponsePart | ToolResult, "detail") if value.is_string() => Opaque,
            (Root, "tool_choice") | (ToolChoice, "allowed_tools") => ToolChoice,
            (ToolChoice, "mode") if value.is_string() => Opaque,
            (Format, "thinkingConfig" | "thinking_config") => GeminiThinking,
            (GeminiThinking, "thinkingLevel" | "thinking_level") if value.is_string() => Opaque,
            (Root, "reasoning") => Reasoning,
            (Reasoning, "effort" | "summary" | "generate_summary") if value.is_string() => Opaque,
            (Format, "effort" | "verbosity") if value.is_string() => Opaque,
            (Root, "messages") => Message,
            (Message, "tool_calls") => ToolCall,
            (ToolCall, "function") | (Message, "function_call") => Function,
            (Function, "arguments") => Encoded,
            (ToolMessage, "content") => ToolResult,
            (Message, "content") => ContentBlock,
            (SignedThinking, "thinking") => Opaque,
            (ToolUse, "input") => Document,
            (ResultBlock, "content") => ToolResult,
            (SearchBlock, "content") => SearchResult,
            (SearchResult, "tool_references") => ToolResult,
            (ToolReference, "tool_name") if value.is_string() => Opaque,
            (ToolResult, "text") => ToolResult,
            (Root, "input") => ResponseItem,
            (ResponseItem, "content") => ResponsePart,
            (ToolResult | ResponsePart, "image_url" | "file_data" | "file_id" | "file_url")
                if value.is_string() =>
            {
                Opaque
            }
            (ResponseCall, "arguments") => Encoded,
            (ResponseCall | ResponseItem | ReplayTools, "agent") | (ResponseCall, "caller") => {
                ResponseIdentity
            }
            (ResponseIdentity, "agent_name" | "caller_id") if value.is_string() => Opaque,
            (ResponseCall, "namespace")
            | (ResponseItem, "phase")
            | (ResponseCall | ReplayTools, "created_by")
                if value.is_string() =>
            {
                Opaque
            }
            (ReplayTools, "tools") => Tool,
            (ResponseCall | ReplayTools | Tool, "execution") if value.is_string() => Opaque,
            (ResponseOutput, "output") => ToolResult,
            (Root, "toolConfig" | "tool_config")
            | (GeminiControl, "functionCallingConfig" | "function_calling_config") => GeminiControl,
            (GeminiControl, "mode" | "allowedFunctionNames" | "allowed_function_names") => Opaque,
            (Root, "contents") => GeminiContent,
            (GeminiContent, "parts") => GeminiPart,
            (GeminiPart, "functionCall" | "functionResponse") => GeminiFunction,
            (GeminiPart, "thoughtSignature") => Opaque,
            (GeminiFunction, "args" | "response") => Document,
            (Root, "tools" | "functions")
            | (Tool, "tools" | "function" | "functionDeclarations" | "function_declarations") => {
                Tool
            }
            (Tool, "allowed_callers") => Opaque,
            (
                Tool,
                "parameters"
                | "parametersJsonSchema"
                | "parameters_json_schema"
                | "input_schema"
                | "output_schema",
            ) => Schema,
            (
                Root,
                "response_format" | "text" | "generationConfig" | "generation_config"
                | "output_config",
            )
            | (Format, "json_schema" | "format") => Format,
            (Format, "schema" | "responseSchema" | "responseJsonSchema") => Schema,
            (SchemaMap, _) => Schema,
            (
                Schema,
                "properties" | "patternProperties" | "$defs" | "definitions" | "dependentSchemas",
            ) => SchemaMap,
            (Schema, "title" | "description" | "examples" | "default" | "$comment") => Document,
            (
                Schema,
                "type" | "enum" | "const" | "required" | "dependentRequired" | "propertyOrdering",
            ) => Opaque,
            (
                Schema,
                "pattern" | "format" | "$ref" | "$id" | "$schema" | "$anchor" | "$dynamicRef"
                | "$dynamicAnchor" | "contentEncoding" | "contentMediaType",
            ) => Opaque,
            (Schema, _) => Schema,
            (_, key) if value.is_string() && STRUCTURAL_KEYS.contains(&key) => Opaque,
            _ => Other,
        }
    }
}

fn mask_value(value: &mut Value, config: &mut Scan<'_>, context: Context) {
    if config.stopped() {
        return;
    }
    match value {
        // Bare numeric tool output is plain text and may itself match a rule.
        Value::String(text)
            if context == Context::Encoded
                || (context == Context::ToolResult
                    && text.trim_start().starts_with(['{', '[', '"'])) =>
        {
            encoded::mask(text, config, context == Context::Encoded);
        }
        Value::String(text) => {
            let masked = config.apply_masking(text);
            if masked != *text {
                *text = masked;
            }
        }
        Value::Array(items) => {
            for item in items {
                mask_value(item, config, context);
            }
        }
        Value::Object(map) => {
            if context.is_media(map) {
                config.unsupported(Hold::UncheckedMedia);
                if config.stopped() {
                    return;
                }
            }
            let object = context.object(map);
            for (key, value) in map.iter_mut() {
                let child = object.child(key, value);
                if child == Context::Document && context == Context::Document {
                    if let Value::String(text) = value {
                        *text = config.apply_field(Some(key), text);
                        continue;
                    }
                }
                if child != Context::Opaque {
                    mask_value(value, config, child);
                }
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_config::keyword_masking::{KeywordEntry, MatchType};
    use serde_json::json;

    fn config(pattern: &str) -> KeywordMaskingConfig {
        KeywordMaskingConfig {
            presets_v2: None,
            entries: vec![KeywordEntry {
                pattern: pattern.to_string(),
                match_type: MatchType::Exact,
                enabled: true,
            }],
        }
    }

    #[test]
    fn masking_preserves_protocol_cache_and_image_controls_only_on_wire() {
        let cfg: KeywordMaskingConfig = serde_json::from_value(json!({"presets_v2":{
            "actions":{"username":"mask"},"accounts":["1h","explicit","low","reasoning"]
        }}))
        .unwrap();
        let cache = json!({"type":"ephemeral","ttl":"1h"});
        let mut body = json!({
            "include":["reasoning.encrypted_content"],
            "system":[{"type":"text","text":"system","cache_control":cache}],
            "tools":[{"cache_control":cache}],
            "prompt_cache_options":{"mode":"explicit"},
            "input":[{"content":[{"type":"input_text","prompt_cache_breakpoint":{"mode":"explicit"}}]}],
            "messages":[{"content":[
                {"type":"image_url","image_url":{"url":"fixture","detail":"low"}},
                {"type":"text","text":"text","cache_control":cache}
            ]}]
        });
        let controls = body.clone();
        mask_outbound_body(&mut body, &cfg).unwrap();
        assert_eq!(body, controls);

        let mut tool = json!({"messages":[{"content":[{"type":"tool_use","input":controls}]}]});
        mask_outbound_body(&mut tool, &cfg).unwrap();
        let data = &tool["messages"][0]["content"][0]["input"];
        for path in [
            "/include/0",
            "/system/0/cache_control/ttl",
            "/tools/0/cache_control/ttl",
            "/prompt_cache_options/mode",
            "/input/0/content/0/prompt_cache_breakpoint/mode",
            "/messages/0/content/0/image_url/detail",
            "/messages/0/content/1/cache_control/ttl",
        ] {
            assert!(
                data.pointer(path)
                    .unwrap()
                    .as_str()
                    .unwrap()
                    .starts_with("[USER_"),
                "{path}"
            );
        }
    }

    #[test]
    fn masking_keeps_gemini_thinking_level_and_both_allowed_tool_modes() {
        let cfg: KeywordMaskingConfig = serde_json::from_value(json!({"presets_v2":{
            "actions":{"username":"mask"},"accounts":["auto","LOW"]
        }}))
        .unwrap();
        for choice in [
            json!({"type":"allowed_tools","mode":"auto","tools":[]}),
            json!({"type":"allowed_tools","allowed_tools":{"mode":"auto","tools":[]}}),
        ] {
            let generation = json!({"thinkingConfig":{"thinkingLevel":"LOW"}});
            let mut body = json!({"generationConfig": generation, "tool_choice": choice,
            "contents":[{"parts":[{"functionCall":{"args":{
                "generationConfig":generation, "tool_choice":choice
            }}}]}]});
            mask_outbound_body(&mut body, &cfg).unwrap();
            assert_eq!(body["generationConfig"], generation);
            assert_eq!(body["tool_choice"], choice);
            let args = &body["contents"][0]["parts"][0]["functionCall"]["args"];
            assert!(args["generationConfig"]["thinkingConfig"]["thinkingLevel"]
                .as_str()
                .unwrap()
                .starts_with("[USER_"));
            assert!(args["tool_choice"]
                .get("allowed_tools")
                .unwrap_or(&args["tool_choice"])["mode"]
                .as_str()
                .unwrap()
                .starts_with("[USER_"));
        }
    }

    #[test]
    fn masking_tool_selection_and_effort_are_protocol_controls() {
        let cfg: KeywordMaskingConfig = serde_json::from_value(json!({"presets_v2":{
            "actions":{"username":"mask"},"accounts":["auto","low"]
        }}))
        .unwrap();
        let mut body = json!({"tool_choice":"auto","reasoning":{"effort":"low"},"reasoning_effort":"low",
            "input":[{"type":"function_call","arguments":r#"{"tool_choice":"auto","reasoning":{"effort":"low"}}"#}]});
        mask_outbound_body(&mut body, &cfg).unwrap();
        assert_eq!(body["tool_choice"], "auto");
        assert_eq!(body["reasoning"]["effort"], "low");
        assert_eq!(body["reasoning_effort"], "low");
        let args: Value =
            serde_json::from_str(body["input"][0]["arguments"].as_str().unwrap()).unwrap();
        assert!(args["tool_choice"].as_str().unwrap().starts_with("[USER_"));
        assert!(args["reasoning"]["effort"]
            .as_str()
            .unwrap()
            .starts_with("[USER_"));
    }

    #[test]
    fn masks_content_and_tool_call_arguments_but_not_structural_fields() {
        // A Responses-style input array carrying a secret in BOTH message content
        // and a function_call's arguments — the field the old masking missed.
        let mut body = json!({
            "model": "gpt-secret-5",
            "instructions": "system has a secret",
            "input": [
                { "type": "message", "role": "user", "content": "a secret here" },
                {
                    "type": "function_call",
                    "call_id": "call_secret_1",
                    "name": "secret_tool",
                    "arguments": "{\"q\":\"the secret value\"}"
                },
                { "type": "function_call_output", "call_id": "call_secret_1", "output": "secret output" }
            ]
        });
        mask_outbound_body(&mut body, &config("secret")).unwrap();

        // Structural fields preserved (correlation, routing, dispatch, enums).
        assert_eq!(body["model"], "gpt-secret-5"); // model id untouched
        assert_eq!(body["input"][1]["call_id"], "call_secret_1");
        assert_eq!(body["input"][2]["call_id"], "call_secret_1");
        assert_eq!(body["input"][1]["name"], "secret_tool"); // tool name untouched
        assert_eq!(body["input"][0]["role"], "user");
        assert_eq!(body["input"][1]["type"], "function_call");
        // Text values masked everywhere they appear.
        assert_eq!(body["instructions"], "system has a [MASKED]");
        assert_eq!(body["input"][0]["content"], "a [MASKED] here");
        assert_eq!(
            body["input"][1]["arguments"],
            "{\"q\":\"the [MASKED] value\"}"
        );
        assert_eq!(body["input"][2]["output"], "[MASKED] output");
    }

    #[test]
    fn masks_typed_content_array_text_but_not_image_url_or_signature() {
        let mut body = json!({
            "messages": [{
                "role": "assistant",
                "content": [
                    { "type": "text", "text": "secret text" },
                    { "type": "image_url", "image_url": { "url": "https://x/secret.png" } }
                ],
                "tool_calls": [{
                    "id": "tc_1",
                    "type": "function",
                    "function": { "name": "secret_fn", "arguments": "secret args" }
                }]
            }],
            "thinking": { "type": "thinking", "signature": "secret-signature-blob" }
        });
        mask_outbound_body(&mut body, &config("secret")).unwrap();

        assert_eq!(body["messages"][0]["content"][0]["text"], "[MASKED] text");
        // url under structural key "url" untouched (don't corrupt the link).
        assert_eq!(
            body["messages"][0]["content"][1]["image_url"]["url"],
            "https://x/secret.png"
        );
        // tool_calls: arguments masked, id/name preserved.
        assert_eq!(body["messages"][0]["tool_calls"][0]["id"], "tc_1");
        assert_eq!(
            body["messages"][0]["tool_calls"][0]["function"]["name"],
            "secret_fn"
        );
        assert_eq!(
            body["messages"][0]["tool_calls"][0]["function"]["arguments"],
            "[MASKED] args"
        );
        // thinking signature (verification blob) untouched.
        assert_eq!(body["thinking"]["signature"], "secret-signature-blob");
    }

    #[test]
    fn preserves_signed_thinking_while_masking_other_anthropic_native_values() {
        let mut body = json!({
            "messages": [{
                "role": "assistant",
                "content": [
                    {
                        "type": "thinking",
                        "thinking": "secret private reasoning",
                        "signature": "secret-signature-blob"
                    },
                    {
                        "type": "server_tool_use",
                        "id": "srv_1",
                        "name": "tool_search_tool_regex",
                        "input": { "pattern": "secret weather" }
                    },
                    {
                        "type": "tool_use",
                        "id": "tool_1",
                        "name": "get_weather",
                        "input": {
                            "value": "secret city",
                            "thinking": "secret user-controlled thought"
                        }
                    }
                ]
            }]
        });
        mask_outbound_body(&mut body, &config("secret")).unwrap();

        let content = body["messages"][0]["content"].as_array().unwrap();
        assert_eq!(content[0]["thinking"], "secret private reasoning");
        assert_eq!(content[0]["signature"], "secret-signature-blob");
        assert_eq!(content[1]["input"]["pattern"], "[MASKED] weather");
        assert_eq!(content[2]["input"]["value"], "[MASKED] city");
        assert_eq!(
            content[2]["input"]["thinking"],
            "[MASKED] user-controlled thought"
        );
    }

    #[test]
    fn is_idempotent_and_noop_when_disabled() {
        let mut body = json!({ "content": "a secret" });
        let disabled = KeywordMaskingConfig::default();
        mask_outbound_body(&mut body, &disabled).unwrap();
        assert_eq!(body["content"], "a secret", "no entries → no-op");

        let cfg = config("secret");
        mask_outbound_body(&mut body, &cfg).unwrap();
        assert_eq!(body["content"], "a [MASKED]");
        // Second pass changes nothing (the keyword is already gone).
        mask_outbound_body(&mut body, &cfg).unwrap();
        assert_eq!(body["content"], "a [MASKED]");
    }

    #[test]
    fn gemini_camelcase_structural_keys_are_exempt_like_snake_case() {
        // Gemini serializes to camelCase; mimeType/fileUri are the binary/URI routing
        // tokens that align with OpenAI/Anthropic's media_type/url and must be exempt
        // (matching across wire formats), while surrounding text is still masked.
        let mut body = json!({
            "contents": [{
                "role": "user",
                "parts": [
                    { "text": "a secret prompt" },
                    { "inlineData": { "mimeType": "secret/type", "data": "c2VjcmV0" } },
                    { "fileData": { "mimeType": "x/secret", "fileUri": "gs://b/secret.png" } }
                ]
            }]
        });
        mask_outbound_body(&mut body, &config("secret")).unwrap();
        let part = |i: usize| &body["contents"][0]["parts"][i];
        assert_eq!(part(0)["text"], "a [MASKED] prompt"); // free text masked
        assert_eq!(part(1)["inlineData"]["mimeType"], "secret/type"); // exempt
        assert_eq!(part(1)["inlineData"]["data"], "c2VjcmV0"); // base64 exempt
        assert_eq!(part(2)["fileData"]["mimeType"], "x/secret"); // exempt
        assert_eq!(part(2)["fileData"]["fileUri"], "gs://b/secret.png"); // exempt
    }

    #[test]
    fn masks_decoded_values_without_rewriting_json_syntax_or_keys() {
        let args = r#" { "secret" : ["se\u0063ret",{"name":"secret\"!"}], "secret":1234567890123456789012345, "a":1.200e+2 } "#;
        let expected = r#" { "secret" : ["[MASKED]",{"name":"[MASKED]\"!"}], "secret":1234567890123456789012345, "a":1.200e+2 } "#;
        let mut body = json!({
            "input":[{"type":"function_call","arguments":args},{"type":"function_call_output","output":args}],
            "messages":[
                {"role":"assistant","tool_calls":[{"function":{"arguments":args}}]},
                {"role":"assistant","function_call":{"arguments":args}},
                {"role":"tool","content":args}
            ]
        });
        mask_outbound_body(&mut body, &config("secret")).unwrap();
        assert_eq!(body["input"][0]["arguments"], expected);
        assert_eq!(body["input"][1]["output"], expected);
        assert_eq!(
            body["messages"][0]["tool_calls"][0]["function"]["arguments"],
            expected
        );
        assert_eq!(body["messages"][1]["function_call"]["arguments"], expected);
        assert_eq!(body["messages"][2]["content"], expected);
    }

    #[test]
    fn preserves_unmodified_escapes_and_masks_non_json_tool_text() {
        let original = r#"{"a":"\u4e2d","b":"c:\/path"}"#;
        let mut body = json!({"input":[
            {"type":"function_call","arguments":original},
            {"type":"function_call","arguments":r#"{"x":"secret""#},
            {"type":"function_call_output","output":"raw secret"},
            {"type":"message","content":"secret"}
        ]});
        mask_outbound_body(&mut body, &config("secret")).unwrap();
        assert_eq!(body["input"][0]["arguments"], original);
        assert_eq!(body["input"][1]["arguments"], r#"{"x":"[MASKED]""#);
        assert_eq!(body["input"][2]["output"], "raw [MASKED]");
        assert_eq!(body["input"][3]["content"], "[MASKED]");
    }

    #[test]
    fn distinguishes_tool_result_text_from_opaque_media_and_control_fields() {
        let mut body = json!({
            "input":[
                {"type":"function_call_output","output":[
                    {"type":"input_text","text":r#"{"123":"123"}"#},
                    {"type":"input_image","image_url":"data:image/png;base64,1234"}
                ]},
                {"type":"message","content":[{"type":"input_image","image_url":"https://example.invalid/123"}]}
            ],
            "messages":[{"role":"tool","content":"123"}],
            "toolConfig":{"functionCallingConfig":{"mode":"ANY","allowedFunctionNames":["fn_123"]}}
        });
        mask_outbound_body(&mut body, &config("123")).unwrap();
        assert_eq!(
            body["input"][0]["output"][0]["text"],
            r#"{"123":"[MASKED]"}"#
        );
        assert_eq!(
            body["input"][0]["output"][1]["image_url"],
            "data:image/png;base64,1234"
        );
        assert_eq!(
            body["input"][1]["content"][0]["image_url"],
            "https://example.invalid/123"
        );
        assert_eq!(body["messages"][0]["content"], "[MASKED]");
        assert_eq!(
            body["toolConfig"]["functionCallingConfig"]["allowedFunctionNames"][0],
            "fn_123"
        );
    }

    #[test]
    fn tool_documents_cannot_claim_wire_exemptions() {
        let doc = json!({"name":"secret","nested":[{"type":"thinking","signature":"secret","thinking":"secret","data":"secret"}]});
        let mut body = json!({
            "messages":[{"content":[{"type":"tool_use","name":"secret","input":doc}]}],
            "contents":[{"parts":[
                {"functionCall":{"name":"secret","args":doc},"thoughtSignature":"secret"},
                {"functionResponse":{"name":"secret","response":doc}}
            ]}]
        });
        mask_outbound_body(&mut body, &config("secret")).unwrap();
        let block = &body["messages"][0]["content"][0];
        let parts = &body["contents"][0]["parts"];
        for value in [
            &block["input"],
            &parts[0]["functionCall"]["args"],
            &parts[1]["functionResponse"]["response"],
        ] {
            assert_eq!(value["name"], "[MASKED]");
            assert!(!value.to_string().contains("secret"));
        }
        assert_eq!(block["name"], "secret");
        assert_eq!(parts[0]["functionCall"]["name"], "secret");
        assert_eq!(parts[0]["thoughtSignature"], "secret");
    }

    #[test]
    fn search_execution_is_a_wire_token_and_arguments_are_data() {
        let mut body = json!({
            "tools":[{"type":"tool_search","execution":"client"}],
            "input":[
                {"type":"tool_search_call","execution":"client","arguments":{"name":"client"}},
                {"type":"tool_search_output","execution":"client","tools":[]}
            ]
        });
        mask_outbound_body(&mut body, &config("client")).unwrap();
        assert_eq!(body["tools"][0]["execution"], "client");
        assert_eq!(body["input"][0]["execution"], "client");
        assert_eq!(body["input"][1]["execution"], "client");
        assert_eq!(body["input"][0]["arguments"]["name"], "[MASKED]");
    }

    #[test]
    fn replay_preserves_nested_tool_output_schemas_and_caller_metadata() {
        let schema = json!({"type":"object","properties":{"direct":{"type":"string"}},"required":["direct"]});
        let tool = json!({"type":"function","name":"direct","allowed_callers":["direct"],"parameters":schema,"output_schema":schema});
        let mut body = json!({"input":[
            {"type":"tool_search_output","tools":[tool,{"type":"namespace","name":"direct","tools":[tool]}]},
            {"type":"function_call","namespace":"direct","name":"direct","created_by":"direct",
             "caller":{"type":"programmatic","caller_id":"direct"},"agent":{"agent_name":"direct"},
             "arguments":r#"{"allowed_callers":["direct"],"namespace":"direct"}"#}
        ]});
        let original = body.clone();
        mask_outbound_body(&mut body, &config("direct")).unwrap();
        assert_eq!(body["input"][0], original["input"][0]);
        let call = &body["input"][1];
        for key in ["name", "namespace", "caller", "agent", "created_by"] {
            assert_eq!(call[key], original["input"][1][key]);
        }
        assert_eq!(
            call["arguments"],
            r#"{"allowed_callers":["[MASKED]"],"namespace":"[MASKED]"}"#
        );
    }

    #[test]
    fn replayed_declarations_keep_the_same_constraints_as_root_tools() {
        let tool = json!({"type":"function","name":"fixture","parameters":{
            "type":"object","properties":{"fixture":{"type":"string","description":"fixture"}},"required":["fixture"]
        }});
        let mut body = json!({"tools":[tool],"input":[
            {"type":"tool_search_output","execution":"client","tools":[tool]},
            {"type":"additional_tools","role":"developer","tools":[tool]}
        ]});
        mask_outbound_body(&mut body, &config("fixture")).unwrap();
        for item in body["input"].as_array().unwrap() {
            assert_eq!(item["tools"], body["tools"]);
        }
        let params = &body["tools"][0]["parameters"];
        assert_eq!(params["required"][0], "fixture");
        assert_eq!(params["properties"]["fixture"]["description"], "[MASKED]");
    }

    #[test]
    fn preserves_native_tool_references_only_in_protocol_positions() {
        let reference = json!({"type":"tool_reference","tool_name":"get_weather"});
        let mut body = json!({"messages":[{"content":[
            {"type":"tool_result","content":[reference,{"type":"text","text":"weather"}]},
            {"type":"tool_search_tool_result","content":{"type":"tool_search_tool_search_result","tool_references":[reference]}},
            {"type":"tool_use","input":reference}
        ]}]});
        mask_outbound_body(&mut body, &config("weather")).unwrap();
        let blocks = &body["messages"][0]["content"];
        assert_eq!(blocks[0]["content"][0], reference);
        assert_eq!(blocks[0]["content"][1]["text"], "[MASKED]");
        assert_eq!(blocks[1]["content"]["tool_references"][0], reference);
        assert_eq!(blocks[2]["input"]["tool_name"], "get_[MASKED]");
    }

    #[test]
    fn preserves_gemini_tool_selection_aliases() {
        let mut body = json!({"tool_config":{"function_calling_config":{"mode":"ANY","allowed_function_names":["fixture"]}}});
        let original = body.clone();
        mask_outbound_body(&mut body, &config("fixture")).unwrap();
        assert_eq!(body, original);
    }

    #[test]
    fn schema_tokens_survive_while_descriptions_are_scanned() {
        let schema = json!({"type":"object","properties":{"secret":{
            "type":"string","description":"secret","enum":["secret"],"pattern":"secret"
        }},"required":["secret"]});
        let mut body = json!({"tools":[
            {"type":"function","function":{"name":"secret","parameters":schema}},
            {"type":"function","name":"secret","parameters":schema},
            {"name":"secret","input_schema":schema},
            {"functionDeclarations":[{"name":"secret","parameters":schema}]}
        ]});
        mask_outbound_body(&mut body, &config("secret")).unwrap();
        let mut expected = schema;
        expected["properties"]["secret"]["description"] = json!("[MASKED]");
        let tools = &body["tools"];
        assert_eq!(tools[0]["function"]["parameters"], expected);
        assert_eq!(tools[1]["parameters"], expected);
        assert_eq!(tools[2]["input_schema"], expected);
        assert_eq!(tools[3]["functionDeclarations"][0]["parameters"], expected);
    }

    #[test]
    fn exempts_anthropic_tool_use_id_but_masks_tool_result_text() {
        // Anthropic correlates a tool_result to its tool_use via `tool_use_id`;
        // masking that opaque id would break correlation, so it is exempt while the
        // result text is masked.
        let mut body = json!({
            "messages": [{
                "role": "user",
                "content": [{
                    "type": "tool_result",
                    "tool_use_id": "toolu_secret123",
                    "content": "the secret result"
                }]
            }]
        });
        mask_outbound_body(&mut body, &config("secret")).unwrap();
        let block = &body["messages"][0]["content"][0];
        assert_eq!(block["tool_use_id"], "toolu_secret123"); // correlation id exempt
        assert_eq!(block["content"], "the [MASKED] result"); // result text masked
    }
}

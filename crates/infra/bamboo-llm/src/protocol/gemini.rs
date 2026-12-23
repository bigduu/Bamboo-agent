//! Google Gemini protocol conversion implementation.
//!
//! Gemini API has a unique format:
//! - Messages are called "contents"
//! - Role is "user" or "model" (not "assistant")
//! - Content is an array of "parts"
//! - System instructions are separate from messages
//!
//! # Example Gemini Request
//! ```json
//! {
//!   "contents": [
//!     {
//!       "role": "user",
//!       "parts": [{"text": "Hello"}]
//!     }
//!   ],
//!   "systemInstruction": {
//!     "parts": [{"text": "You are helpful"}]
//!   },
//!   "tools": [...]
//! }
//! ```

use crate::protocol::{FromProvider, ProtocolError, ProtocolResult, ToProvider};
use bamboo_domain::{FunctionCall, ToolCall};
use bamboo_domain::{FunctionSchema, ToolSchema};
use bamboo_domain::{Message, Role};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet, VecDeque};

/// Gemini protocol converter.
pub struct GeminiProtocol;

// ============================================================================
// Gemini API Types
// ============================================================================

/// Gemini request format
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GeminiRequest {
    /// Conversation history
    pub contents: Vec<GeminiContent>,
    /// System instructions (extracted from system messages)
    #[serde(
        skip_serializing_if = "Option::is_none",
        rename = "systemInstruction",
        alias = "system_instruction",
        default,
        deserialize_with = "deserialize_system_instruction"
    )]
    pub system_instruction: Option<GeminiContent>,
    /// Available tools
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tools: Option<Vec<GeminiTool>>,
    /// Generation config (temperature, max_tokens, etc.)
    #[serde(
        skip_serializing_if = "Option::is_none",
        rename = "generationConfig",
        alias = "generation_config"
    )]
    pub generation_config: Option<Value>,
}

// Only the dedicated systemInstruction field may omit its role. Ordinary
// conversation turns still require a role, and cannot inherit this default.
fn deserialize_system_instruction<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<GeminiContent>, D::Error> {
    #[derive(Deserialize)]
    struct Instruction {
        parts: Vec<GeminiPart>,
    }
    Ok(
        Option::<Instruction>::deserialize(deserializer)?.map(|instruction| GeminiContent {
            role: "system".into(),
            parts: instruction.parts,
        }),
    )
}

/// Gemini message/content format
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GeminiContent {
    /// "user" or "model" (not "assistant")
    pub role: String,
    /// Array of content parts
    pub parts: Vec<GeminiPart>,
}

/// Gemini content part
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GeminiPart {
    /// Text content
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// Inline base64 image content.
    #[serde(
        skip_serializing_if = "Option::is_none",
        rename = "inlineData",
        alias = "inline_data"
    )]
    pub inline_data: Option<GeminiInlineData>,
    /// File/URL-based image reference.
    #[serde(
        skip_serializing_if = "Option::is_none",
        rename = "fileData",
        alias = "file_data"
    )]
    pub file_data: Option<GeminiFileData>,
    /// Function call (for model responses)
    #[serde(
        skip_serializing_if = "Option::is_none",
        rename = "functionCall",
        alias = "function_call"
    )]
    pub function_call: Option<GeminiFunctionCall>,
    /// Function response (for user/tool messages)
    #[serde(
        skip_serializing_if = "Option::is_none",
        rename = "functionResponse",
        alias = "function_response"
    )]
    pub function_response: Option<GeminiFunctionResponse>,
}

/// Gemini inline image payload.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GeminiInlineData {
    #[serde(rename = "mimeType", alias = "mime_type")]
    pub mime_type: String,
    pub data: String,
}

/// Gemini file image payload.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GeminiFileData {
    #[serde(rename = "fileUri", alias = "file_uri")]
    pub file_uri: String,
    #[serde(
        skip_serializing_if = "Option::is_none",
        rename = "mimeType",
        alias = "mime_type"
    )]
    pub mime_type: Option<String>,
}

/// Gemini function call
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GeminiFunctionCall {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub name: String,
    pub args: Value,
}

/// Gemini function response
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GeminiFunctionResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub name: String,
    pub response: Value,
}

pub(crate) fn normalize_function_response(content: &str) -> Value {
    match serde_json::from_str(content) {
        Ok(Value::Object(response)) => Value::Object(response),
        Ok(response) => serde_json::json!({ "result": response }),
        Err(_) => serde_json::json!({ "result": content }),
    }
}

/// Gemini tool definition
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GeminiTool {
    #[serde(rename = "functionDeclarations", alias = "function_declarations")]
    pub function_declarations: Vec<GeminiFunctionDeclaration>,
}

/// Gemini function declaration (tool schema)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GeminiFunctionDeclaration {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Full JSON Schema for function parameters, sent as `parametersJsonSchema`.
    /// This field supports the complete JSON Schema spec (including
    /// `additionalProperties`, `anyOf`, `$ref`, etc.) unlike the older
    /// `parameters` field which only accepts an OpenAPI 3.0.3 subset.
    #[serde(
        skip_serializing_if = "Option::is_none",
        rename = "parametersJsonSchema",
        alias = "parameters_json_schema"
    )]
    pub parameters_json_schema: Option<Value>,
    /// Legacy OpenAPI 3.0.3 `parameters` field. Accepted on deserialization
    /// for backwards compatibility but not serialized by the internal →
    /// Gemini direction.
    #[serde(
        skip_serializing_if = "Option::is_none",
        rename = "parameters",
        alias = "parameters"
    )]
    pub parameters: Option<Value>,
}

/// Gemini response format
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GeminiResponse {
    pub candidates: Vec<GeminiCandidate>,
}

/// Gemini response candidate
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GeminiCandidate {
    pub content: GeminiContent,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finish_reason: Option<String>,
}

// ============================================================================
// Gemini → Internal (FromProvider)
// ============================================================================

impl GeminiRequest {
    /// Convert one request at a time so function responses can refer to calls
    /// in the preceding model turn, including several results in one content.
    pub fn into_messages(self) -> ProtocolResult<Vec<Message>> {
        let mut messages = Vec::with_capacity(self.contents.len() + 1);
        if let Some(system) = self.system_instruction {
            let mut text = String::new();
            for part in system.parts {
                if part.function_call.is_some()
                    || part.function_response.is_some()
                    || part.inline_data.is_some()
                    || part.file_data.is_some()
                {
                    return Err(ProtocolError::InvalidContent(
                        "systemInstruction requires text parts".into(),
                    ));
                }
                text.push_str(&part.text.ok_or_else(|| {
                    ProtocolError::MissingField("systemInstruction.parts.text".into())
                })?);
            }
            if !text.is_empty() {
                messages.push(Message::system(text));
            }
        }

        let mut pending = PendingCalls::default();
        let mut follow_ups = Vec::new();
        let mut contents = self.contents.into_iter();
        while let Some(mut content) = contents.next() {
            let has_results = content
                .parts
                .iter()
                .any(|part| part.function_response.is_some());
            if has_results {
                pending.extract_results(&mut content, &mut messages)?;
                if content.parts.is_empty() {
                    continue;
                }
            }
            let msg = Message::from_provider(content)?;
            if has_results && msg.tool_calls.is_none() {
                // Keep parallel results together before any accompanying user text.
                follow_ups.push(msg);
                continue;
            }
            messages.append(&mut follow_ups);
            pending = PendingCalls::from_turn(&msg, contents.as_slice())?;
            messages.push(msg);
        }
        messages.extend(follow_ups);
        Ok(messages)
    }
}

#[derive(Default)]
struct PendingCalls {
    by_id: HashMap<String, String>,
    by_name: HashMap<String, VecDeque<String>>,
}

impl PendingCalls {
    fn from_turn(msg: &Message, following: &[GeminiContent]) -> ProtocolResult<Self> {
        let mut pending = Self::default();
        let Some(calls) = &msg.tool_calls else {
            return Ok(pending);
        };
        // A legacy result may precede an explicit ID in this batch.
        let explicit: HashSet<_> = following
            .iter()
            .take_while(|c| c.parts.iter().any(|part| part.function_response.is_some()))
            .flat_map(|c| &c.parts)
            .filter_map(|part| part.function_response.as_ref()?.id.as_deref())
            .collect();
        for call in calls {
            if msg.role != Role::Assistant
                || call.id.trim().is_empty()
                || pending
                    .by_id
                    .insert(call.id.clone(), call.function.name.clone())
                    .is_some()
            {
                return Err(ProtocolError::InvalidToolCall(
                    "invalid or duplicate functionCall ID".into(),
                ));
            }
            if explicit.contains(call.id.as_str()) {
                continue;
            }
            pending
                .by_name
                .entry(call.function.name.clone())
                .or_default()
                .push_back(call.id.clone());
        }
        Ok(pending)
    }

    fn take_id(&mut self, response: &GeminiFunctionResponse) -> ProtocolResult<String> {
        let id = match &response.id {
            Some(id) => Some(id.clone()),
            None => self
                .by_name
                .get_mut(&response.name)
                .and_then(VecDeque::pop_front),
        };
        if let Some(id) = id {
            if self.by_id.remove(&id).as_ref() == Some(&response.name) {
                return Ok(id);
            }
        }
        Err(ProtocolError::InvalidToolCall(
            "unmatched functionResponse".into(),
        ))
    }

    fn extract_results(
        &mut self,
        content: &mut GeminiContent,
        messages: &mut Vec<Message>,
    ) -> ProtocolResult<()> {
        if content.role != "user" && content.role != "function" {
            return Err(ProtocolError::InvalidRole(content.role.clone()));
        }
        let mut parts = std::mem::take(&mut content.parts).into_iter().peekable();
        while let Some(part) = parts.next() {
            let Some(response) = part.function_response else {
                content.parts.push(part);
                continue;
            };
            if part.text.is_some()
                || part.inline_data.is_some()
                || part.file_data.is_some()
                || part.function_call.is_some()
            {
                return Err(ProtocolError::InvalidContent(
                    "mixed functionResponse part".into(),
                ));
            }
            let mut result = Message::tool_result(
                self.take_id(&response)?,
                serde_json::to_string(&response.response)?,
            );
            // The writer emits a tool's images immediately after its response.
            let mut images = Vec::new();
            while let Some(image) = parts.next_if(|p| {
                p.text.is_none()
                    && p.function_call.is_none()
                    && p.function_response.is_none()
                    && (p.inline_data.is_some() || p.file_data.is_some())
            }) {
                images.push(image);
            }
            if !images.is_empty() {
                result.content_parts = Message::from_provider(GeminiContent {
                    role: "user".into(),
                    parts: images,
                })?
                .content_parts;
            }
            messages.push(result);
        }
        Ok(())
    }
}

impl FromProvider<GeminiContent> for Message {
    fn from_provider(content: GeminiContent) -> ProtocolResult<Self> {
        let role = match content.role.as_str() {
            "user" => Role::User,
            "model" => Role::Assistant,
            "system" => Role::System,
            _ => return Err(ProtocolError::InvalidRole(content.role)),
        };

        // Extract text/image content and tool calls from parts.
        let mut text_parts = Vec::new();
        let mut content_parts = Vec::new();
        let mut tool_calls = Vec::new();
        let mut has_image_parts = false;

        for part in content.parts {
            if let Some(text) = part.text {
                text_parts.push(text.clone());
                content_parts.push(bamboo_domain::MessagePart::Text { text });
            }

            if let Some(inline_data) = part.inline_data {
                if let Some(url) = inline_data_to_data_url(&inline_data) {
                    has_image_parts = true;
                    content_parts.push(bamboo_domain::MessagePart::ImageUrl {
                        image_url: bamboo_domain::ImageUrlRef { url, detail: None },
                    });
                }
            }

            if let Some(file_data) = part.file_data {
                let file_uri = file_data.file_uri.trim();
                if !file_uri.is_empty() {
                    has_image_parts = true;
                    content_parts.push(bamboo_domain::MessagePart::ImageUrl {
                        image_url: bamboo_domain::ImageUrlRef {
                            url: file_uri.to_string(),
                            detail: None,
                        },
                    });
                }
            }

            if let Some(func_call) = part.function_call {
                tool_calls.push(ToolCall {
                    id: func_call
                        .id
                        .unwrap_or_else(|| format!("gemini_{}", uuid::Uuid::new_v4())),
                    tool_type: "function".to_string(),
                    function: FunctionCall {
                        name: func_call.name,
                        arguments: serde_json::to_string(&func_call.args).unwrap_or_default(),
                    },
                });
            }

            if let Some(func_response) = part.function_response {
                // Tool response becomes a tool message
                return Ok(Message::tool_result(
                    func_response
                        .id
                        .unwrap_or_else(|| format!("gemini_tool_{}", func_response.name)),
                    serde_json::to_string(&func_response.response).unwrap_or_default(),
                ));
            }
        }

        let content_text = text_parts.join("");

        Ok(Message {
            id: String::new(),
            role,
            content: content_text,
            reasoning: None,
            reasoning_signature: None,
            content_parts: has_image_parts.then_some(content_parts),
            image_ocr: None,
            phase: None,
            tool_calls: if tool_calls.is_empty() {
                None
            } else {
                Some(tool_calls)
            },
            tool_call_id: None,
            tool_success: None,
            compressed: false,
            compressed_by_event_id: None,
            never_compress: false,
            compression_level: 0,
            created_at: chrono::Utc::now(),
            metadata: None,
        })
    }
}

impl FromProvider<GeminiTool> for ToolSchema {
    fn from_provider(tool: GeminiTool) -> ProtocolResult<Self> {
        // Gemini tools can have multiple function declarations
        // We'll convert the first one
        let func = tool
            .function_declarations
            .into_iter()
            .next()
            .ok_or_else(|| ProtocolError::InvalidToolCall("Empty tool declarations".to_string()))?;

        let parameters = func
            .parameters_json_schema
            .or(func.parameters)
            .unwrap_or(Value::Null);

        Ok(ToolSchema {
            schema_type: "function".to_string(),
            function: FunctionSchema {
                name: func.name,
                description: func.description.unwrap_or_default(),
                parameters,
            },
        })
    }
}

// ============================================================================
// Internal → Gemini (ToProvider)
// ============================================================================

/// Convert internal messages to Gemini request format.
///
/// Note: Gemini extracts system messages to `system_instruction` field.
pub struct GeminiRequestBuilder;

impl ToProvider<GeminiRequest> for Vec<Message> {
    fn to_provider(&self) -> ProtocolResult<GeminiRequest> {
        crate::image_budget::validate_tool_image_budget(self)
            .map_err(ProtocolError::InvalidContent)?;
        let mut system_texts = Vec::new();
        let mut names = HashMap::new();
        let mut contents = Vec::new();

        for msg in self {
            match msg.role {
                Role::System => {
                    let trimmed = msg.content.trim();
                    if !trimmed.is_empty() {
                        system_texts.push(trimmed.to_string());
                    }
                }
                _ => {
                    for call in msg.tool_calls.iter().flatten() {
                        names.insert(call.id.as_str(), call.function.name.as_str());
                    }
                    let mut content: GeminiContent = msg.to_provider()?;
                    // A bare tool message only has its ID. Restore the function
                    // name from this history when forwarding back to Gemini.
                    if let Some(result) = content
                        .parts
                        .iter_mut()
                        .find_map(|p| p.function_response.as_mut())
                    {
                        if let Some(name) = names.remove(result.name.as_str()) {
                            result.id = Some(std::mem::replace(&mut result.name, name.to_owned()));
                        }
                    }
                    contents.push(content);
                }
            }
        }

        let system_instruction = if system_texts.is_empty() {
            None
        } else {
            Some(GeminiContent {
                role: "system".to_string(),
                parts: vec![GeminiPart {
                    text: Some(system_texts.join("\n\n")),
                    inline_data: None,
                    file_data: None,
                    function_call: None,
                    function_response: None,
                }],
            })
        };

        Ok(GeminiRequest {
            contents,
            system_instruction,
            tools: None,
            generation_config: None,
        })
    }
}

impl ToProvider<GeminiContent> for Message {
    fn to_provider(&self) -> ProtocolResult<GeminiContent> {
        // Handle tool messages specially
        if self.role == Role::Tool {
            let tool_name = self
                .tool_call_id
                .clone()
                .ok_or_else(|| ProtocolError::MissingField("tool_call_id".to_string()))?;

            let mut parts = vec![GeminiPart {
                text: None,
                inline_data: None,
                file_data: None,
                function_call: None,
                function_response: Some(GeminiFunctionResponse {
                    id: None,
                    name: tool_name,
                    // Gemini's functionResponse.response field is a protobuf
                    // Struct, so scalar, array, and plain-text tool results
                    // must be wrapped in an object before serialization.
                    response: normalize_function_response(&self.content),
                }),
            }];
            // Relay tool images alongside the function response using the
            // same native image parts as user attachments. The result text
            // already lives inside functionResponse, so do not duplicate it.
            if let Some(content_parts) = self.content_parts.as_ref() {
                parts.extend(content_parts.iter().filter_map(|part| match part {
                    bamboo_domain::MessagePart::ImageUrl { .. } => {
                        message_content_part_to_gemini_part(part)
                    }
                    _ => None,
                }));
            }
            return Ok(GeminiContent {
                role: "user".to_string(),
                parts,
            });
        }

        let role = match self.role {
            Role::User => "user",
            Role::Assistant => "model",
            Role::System => "system",
            Role::Tool => "user", // Already handled above, but kept for completeness
        };

        let mut parts = Vec::new();

        // Preserve multimodal parts (text + images) when available.
        if let Some(content_parts) = self.content_parts.as_ref() {
            for part in content_parts {
                if let Some(gemini_part) = message_content_part_to_gemini_part(part) {
                    parts.push(gemini_part);
                }
            }
        }

        // Fall back to text projection if there are no explicit parts.
        if parts.is_empty() && !self.content.is_empty() {
            parts.push(GeminiPart {
                text: Some(self.content.clone()),
                inline_data: None,
                file_data: None,
                function_call: None,
                function_response: None,
            });
        }

        // Add tool calls as function_call parts
        if let Some(tool_calls) = &self.tool_calls {
            for tc in tool_calls {
                let args: Value = serde_json::from_str(&tc.function.arguments)
                    .unwrap_or_else(|_| Value::Object(serde_json::Map::new()));

                parts.push(GeminiPart {
                    text: None,
                    inline_data: None,
                    file_data: None,
                    function_call: Some(GeminiFunctionCall {
                        id: Some(tc.id.clone()),
                        name: tc.function.name.clone(),
                        args,
                    }),
                    function_response: None,
                });
            }
        }

        // Ensure at least one part
        if parts.is_empty() {
            parts.push(GeminiPart {
                text: Some(String::new()),
                inline_data: None,
                file_data: None,
                function_call: None,
                function_response: None,
            });
        }

        Ok(GeminiContent {
            role: role.to_string(),
            parts,
        })
    }
}

impl ToProvider<GeminiTool> for ToolSchema {
    fn to_provider(&self) -> ProtocolResult<GeminiTool> {
        Ok(GeminiTool {
            function_declarations: vec![GeminiFunctionDeclaration {
                name: self.function.name.clone(),
                description: Some(self.function.description.clone()),
                parameters_json_schema: Some(
                    crate::providers::common::tool_schema::canonicalize_json_value(
                        &self.function.parameters,
                    ),
                ),
                parameters: None,
            }],
        })
    }
}

// ============================================================================
// Batch conversion for tools
// ============================================================================

impl ToProvider<Vec<GeminiTool>> for Vec<ToolSchema> {
    fn to_provider(&self) -> ProtocolResult<Vec<GeminiTool>> {
        // Gemini groups all function declarations into a single tool
        let declarations: Vec<GeminiFunctionDeclaration> = self
            .iter()
            .map(|schema| GeminiFunctionDeclaration {
                name: schema.function.name.clone(),
                description: Some(schema.function.description.clone()),
                parameters_json_schema: Some(
                    crate::providers::common::tool_schema::canonicalize_json_value(
                        &schema.function.parameters,
                    ),
                ),
                parameters: None,
            })
            .collect();

        if declarations.is_empty() {
            Ok(vec![])
        } else {
            Ok(vec![GeminiTool {
                function_declarations: declarations,
            }])
        }
    }
}

fn message_content_part_to_gemini_part(part: &bamboo_domain::MessagePart) -> Option<GeminiPart> {
    match part {
        bamboo_domain::MessagePart::Text { text } => Some(GeminiPart {
            text: Some(text.clone()),
            inline_data: None,
            file_data: None,
            function_call: None,
            function_response: None,
        }),
        bamboo_domain::MessagePart::ImageUrl { image_url } => {
            image_url_to_gemini_part(&image_url.url)
        }
    }
}

fn image_url_to_gemini_part(url: &str) -> Option<GeminiPart> {
    let trimmed = url.trim();
    if trimmed.is_empty() {
        return None;
    }

    if let Some((mime_type, data)) = parse_data_url_base64(trimmed) {
        return Some(GeminiPart {
            text: None,
            inline_data: Some(GeminiInlineData { mime_type, data }),
            file_data: None,
            function_call: None,
            function_response: None,
        });
    }

    Some(GeminiPart {
        text: None,
        inline_data: None,
        file_data: Some(GeminiFileData {
            file_uri: trimmed.to_string(),
            mime_type: None,
        }),
        function_call: None,
        function_response: None,
    })
}

pub(crate) fn parse_data_url_base64(url: &str) -> Option<(String, String)> {
    let rest = url.strip_prefix("data:")?;
    let (meta, data) = rest.split_once(',')?;
    let data = data.trim();
    if data.is_empty() {
        return None;
    }

    let mut mime_type = "application/octet-stream";
    let mut is_base64 = false;
    for (idx, seg) in meta.split(';').enumerate() {
        let segment = seg.trim();
        if idx == 0 && !segment.is_empty() && !segment.eq_ignore_ascii_case("base64") {
            mime_type = segment;
        }
        if segment.eq_ignore_ascii_case("base64") {
            is_base64 = true;
        }
    }

    if !is_base64 {
        return None;
    }

    Some((mime_type.to_string(), data.to_string()))
}

fn inline_data_to_data_url(inline: &GeminiInlineData) -> Option<String> {
    let mime_type = inline.mime_type.trim();
    let data = inline.data.trim();
    if mime_type.is_empty() || data.is_empty() {
        return None;
    }
    Some(format!("data:{mime_type};base64,{data}"))
}

// ============================================================================
// Extension trait for ergonomic conversion
// ============================================================================

/// Extension trait for Gemini conversion
pub trait GeminiExt: Sized {
    fn into_internal(self) -> ProtocolResult<Message>;
    fn to_gemini(&self) -> ProtocolResult<GeminiContent>;
}

impl GeminiExt for GeminiContent {
    fn into_internal(self) -> ProtocolResult<Message> {
        Message::from_provider(self)
    }

    fn to_gemini(&self) -> ProtocolResult<GeminiContent> {
        Ok(self.clone())
    }
}

impl GeminiExt for Message {
    fn into_internal(self) -> ProtocolResult<Message> {
        Ok(self)
    }

    fn to_gemini(&self) -> ProtocolResult<GeminiContent> {
        self.to_provider()
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{ContentPart, ImageUrl};
    use bamboo_domain::MessagePart;

    #[test]
    fn system_instruction_default_is_confined_to_the_dedicated_field() {
        use serde_json::json;
        let chat = json!({"parts":[{"text":"hello"}]});
        assert!(serde_json::from_value::<GeminiRequest>(json!({"contents":[chat]})).is_err());
        let mut request: GeminiRequest = serde_json::from_value(json!({
            "system_instruction":{"parts":[{"text":"one "},{"text":"two"}]},
            "contents":[{"role":"user","parts":[{"text":"hello"}]}]
        }))
        .unwrap();
        let messages = request.clone().into_messages().unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].role, Role::System);
        assert_eq!(messages[0].content, "one two");
        request.system_instruction.as_mut().unwrap().parts = serde_json::from_value(json!([
            {"functionCall":{"name":"wrong","args":{}}}
        ]))
        .unwrap();
        assert!(matches!(
            request.into_messages(),
            Err(ProtocolError::InvalidContent(_))
        ));
    }

    #[test]
    fn parallel_responses_use_explicit_ids_then_remaining_calls_in_order() {
        use serde_json::json;
        let request: GeminiRequest = serde_json::from_value(json!({"contents":[
            {"role":"model","parts":[
                {"functionCall":{"id":"a","name":"search","args":{}}},
                {"functionCall":{"id":"b","name":"search","args":{}}},
                {"functionCall":{"name":"search","args":{}}}
            ]},
            {"role":"user","parts":[
                {"functionResponse":{"id":"b","name":"search","response":{"value":1}}},
                {"functionResponse":{"name":"search","response":{"value":2}}}
            ]},
            {"role":"user","parts":[
                {"functionResponse":{"name":"search","response":{"value":3}}},
                {"text":"continue"}
            ]}
        ]}))
        .unwrap();
        let messages = request.into_messages().unwrap();
        let [model, first, second, third, user] = messages.as_slice() else {
            panic!("lost a result or user part")
        };
        let generated = &model.tool_calls.as_ref().unwrap()[2].id;
        assert!(!generated.is_empty());
        assert_eq!(first.tool_call_id.as_deref(), Some("b"));
        assert_eq!(second.tool_call_id.as_deref(), Some("a"));
        assert_eq!(third.tool_call_id.as_ref(), Some(generated));
        assert_eq!(user.content, "continue");
        let round_trip: GeminiRequest = messages.to_provider().unwrap();
        let wire = serde_json::to_value(round_trip).unwrap();
        assert_eq!(
            wire["contents"][0]["parts"][2]["functionCall"]["id"],
            generated.as_str()
        );
        assert_eq!(
            wire["contents"][1]["parts"][0]["functionResponse"],
            json!({"id":"b","name":"search","response":{"value":1}})
        );
    }

    #[test]
    fn tool_images_stay_with_the_result_between_parallel_calls() {
        use serde_json::json;
        let request: GeminiRequest = serde_json::from_value(json!({"contents":[
            {"role":"model","parts":[
                {"functionCall":{"id":"a","name":"view","args":{}}},
                {"functionCall":{"id":"b","name":"view","args":{}}}
            ]},
            {"role":"user","parts":[
                {"functionResponse":{"id":"a","name":"view","response":{}}},
                {"inlineData":{"mimeType":"image/png","data":"AAAA"}},
                {"fileData":{"mimeType":"image/png","fileUri":"https://example.com/image.png"}}
            ]},
            {"role":"user","parts":[{"functionResponse":{"id":"b","name":"view","response":{}}}]}
        ]}))
        .unwrap();
        let messages = request.into_messages().unwrap();
        let [_, first, second] = messages.as_slice() else {
            panic!("tool images must not create a user turn")
        };
        assert_eq!(first.tool_call_id.as_deref(), Some("a"));
        assert_eq!(second.tool_call_id.as_deref(), Some("b"));
        assert!(second.content_parts.is_none());
        let wire: GeminiRequest = messages.to_provider().unwrap();
        let parts = &wire.contents[1].parts;
        assert_eq!(parts[1].inline_data.as_ref().unwrap().data, "AAAA");
        assert_eq!(
            parts[2].file_data.as_ref().unwrap().file_uri,
            "https://example.com/image.png"
        );
    }

    #[test]
    fn legacy_responses_leave_explicit_ids_for_later_results() {
        use serde_json::json;
        let request: GeminiRequest = serde_json::from_value(json!({"contents":[
            {"role":"model","parts":[
                {"functionCall":{"id":"a","name":"search","args":{}}},
                {"functionCall":{"id":"b","name":"search","args":{}}}
            ]},
            {"role":"user","parts":[
                {"functionResponse":{"name":"search","response":{}}},
                {"text":"summarize the results"}
            ]},
            {"role":"user","parts":[{"functionResponse":{"id":"a","name":"search","response":{}}}]}
        ]}))
        .unwrap();
        let messages = request.into_messages().unwrap();
        assert_eq!(messages[1].tool_call_id.as_deref(), Some("b"));
        assert_eq!(messages[2].tool_call_id.as_deref(), Some("a"));
        assert_eq!(messages[3].role, Role::User);
        assert_eq!(messages[3].content, "summarize the results");
        let wire: GeminiRequest = messages.to_provider().unwrap();
        assert_eq!(wire.into_messages().unwrap().len(), 4);
    }

    #[test]
    fn mismatched_or_reused_results_cannot_claim_a_call() {
        use serde_json::json;
        let call = json!({"functionCall":{"id":"one","name":"lookup","args":{}}});
        let reply = json!({"functionResponse":{"id":"one","name":"lookup","response":{}}});
        for (calls, results) in [
            (json!([call, call]), json!([reply])),
            (json!([call]), json!([reply, reply])),
            (
                json!([call]),
                json!([{"functionResponse":{"id":"other","name":"lookup","response":{}}}]),
            ),
            (
                json!([call]),
                json!([{"functionResponse":{"id":"one","name":"other","response":{}}}]),
            ),
        ] {
            let request: GeminiRequest = serde_json::from_value(json!({"contents":[
                {"role":"model","parts":calls},{"role":"user","parts":results}
            ]}))
            .unwrap();
            assert!(matches!(
                request.into_messages(),
                Err(ProtocolError::InvalidToolCall(_))
            ));
        }
    }

    #[test]
    fn test_gemini_to_internal_user_message() {
        let gemini = GeminiContent {
            role: "user".to_string(),
            parts: vec![GeminiPart {
                text: Some("Hello".to_string()),
                inline_data: None,
                file_data: None,
                function_call: None,
                function_response: None,
            }],
        };

        let internal: Message = Message::from_provider(gemini).unwrap();

        assert_eq!(internal.role, Role::User);
        assert_eq!(internal.content, "Hello");
        assert!(internal.tool_calls.is_none());
    }

    #[test]
    fn test_internal_to_gemini_user_message() {
        let internal = Message::user("Hello");

        let gemini: GeminiContent = internal.to_provider().unwrap();

        assert_eq!(gemini.role, "user");
        assert_eq!(gemini.parts.len(), 1);
        assert_eq!(gemini.parts[0].text, Some("Hello".to_string()));
    }

    #[test]
    fn vision_tool_images_reach_native_gemini_request() {
        let messages = vec![Message::tool_result_with_images(
            "view-image",
            "loaded two images",
            true,
            vec![
                bamboo_domain::ToolResultImage {
                    mime_type: "image/png".into(),
                    data: "FIRST".into(),
                },
                bamboo_domain::ToolResultImage {
                    mime_type: "image/jpeg".into(),
                    data: "SECOND".into(),
                },
            ],
        )];
        let request: GeminiRequest = messages.to_provider().unwrap();
        let wire = serde_json::to_value(request).unwrap();
        let parts = wire["contents"][0]["parts"].as_array().unwrap();
        assert_eq!(parts.len(), 3);
        assert_eq!(parts[0]["functionResponse"]["name"], "view-image");
        assert_eq!(parts[1]["inlineData"]["mimeType"], "image/png");
        assert_eq!(parts[1]["inlineData"]["data"], "FIRST");
        assert_eq!(parts[2]["inlineData"]["data"], "SECOND");
    }

    #[test]
    fn test_internal_to_gemini_with_data_url_image_part() {
        let internal = Message::user_with_parts(
            "describe",
            vec![
                ContentPart::Text {
                    text: "describe".to_string(),
                },
                ContentPart::ImageUrl {
                    image_url: ImageUrl {
                        url: "data:image/png;base64,AAAA".to_string(),
                        detail: None,
                    },
                },
            ]
            .into_iter()
            .map(Into::into)
            .collect(),
        );

        let gemini: GeminiContent = internal.to_provider().unwrap();

        assert_eq!(gemini.parts.len(), 2);
        assert_eq!(gemini.parts[0].text, Some("describe".to_string()));
        let inline = gemini.parts[1]
            .inline_data
            .as_ref()
            .expect("inlineData should be present");
        assert_eq!(inline.mime_type, "image/png");
        assert_eq!(inline.data, "AAAA");
        assert!(gemini.parts[1].file_data.is_none());
    }

    #[test]
    fn test_gemini_to_internal_model_message() {
        let gemini = GeminiContent {
            role: "model".to_string(),
            parts: vec![GeminiPart {
                text: Some("Hello there!".to_string()),
                inline_data: None,
                file_data: None,
                function_call: None,
                function_response: None,
            }],
        };

        let internal: Message = Message::from_provider(gemini).unwrap();

        assert_eq!(internal.role, Role::Assistant);
        assert_eq!(internal.content, "Hello there!");
    }

    #[test]
    fn test_gemini_to_internal_with_inline_data_image() {
        let gemini = GeminiContent {
            role: "user".to_string(),
            parts: vec![GeminiPart {
                text: Some("look".to_string()),
                inline_data: Some(GeminiInlineData {
                    mime_type: "image/png".to_string(),
                    data: "BBBB".to_string(),
                }),
                file_data: None,
                function_call: None,
                function_response: None,
            }],
        };

        let internal: Message = Message::from_provider(gemini).unwrap();
        assert_eq!(internal.content, "look");
        let parts = internal
            .content_parts
            .as_ref()
            .expect("content_parts should preserve image");
        assert!(parts.iter().any(|part| {
            matches!(
                part,
                MessagePart::ImageUrl { image_url }
                if image_url.url == "data:image/png;base64,BBBB"
            )
        }));
    }

    #[test]
    fn test_internal_to_gemini_with_tool_call() {
        let tool_call = ToolCall {
            id: "call_1".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "search".to_string(),
                arguments: r#"{"q":"test"}"#.to_string(),
            },
        };

        let internal = Message::assistant("Let me search", Some(vec![tool_call]));

        let gemini: GeminiContent = internal.to_provider().unwrap();

        assert_eq!(gemini.role, "model");
        assert_eq!(gemini.parts.len(), 2);
        assert_eq!(gemini.parts[0].text, Some("Let me search".to_string()));
        assert!(gemini.parts[1].function_call.is_some());

        let func_call = gemini.parts[1].function_call.as_ref().unwrap();
        assert_eq!(func_call.name, "search");
        assert_eq!(func_call.args, serde_json::json!({"q": "test"}));
    }

    #[test]
    fn test_gemini_to_internal_with_tool_call() {
        let gemini = GeminiContent {
            role: "model".to_string(),
            parts: vec![GeminiPart {
                text: None,
                inline_data: None,
                file_data: None,
                function_call: Some(GeminiFunctionCall {
                    id: None,
                    name: "search".to_string(),
                    args: serde_json::json!({"q": "test"}),
                }),
                function_response: None,
            }],
        };

        let internal: Message = Message::from_provider(gemini).unwrap();

        assert_eq!(internal.role, Role::Assistant);
        assert!(internal.tool_calls.is_some());

        let tool_calls = internal.tool_calls.unwrap();
        assert_eq!(tool_calls.len(), 1);
        assert_eq!(tool_calls[0].function.name, "search");
    }

    #[test]
    fn test_system_message_extraction() {
        let messages = vec![Message::system("You are helpful"), Message::user("Hello")];

        let request: GeminiRequest = messages.to_provider().unwrap();

        assert!(request.system_instruction.is_some());
        let sys = request.system_instruction.unwrap();
        assert_eq!(sys.role, "system");
        assert_eq!(sys.parts[0].text, Some("You are helpful".to_string()));

        assert_eq!(request.contents.len(), 1);
        assert_eq!(request.contents[0].role, "user");
    }

    #[test]
    fn test_multiple_system_messages_are_joined() {
        let messages = vec![
            Message::system("You are helpful"),
            Message::system("Use tools when needed"),
            Message::user("Hello"),
        ];

        let request: GeminiRequest = messages.to_provider().unwrap();

        let sys = request
            .system_instruction
            .expect("system instruction should be present");
        assert_eq!(sys.role, "system");
        assert_eq!(
            sys.parts[0].text.as_deref(),
            Some("You are helpful\n\nUse tools when needed")
        );
        assert_eq!(request.contents.len(), 1);
        assert_eq!(request.contents[0].role, "user");
    }

    #[test]
    fn test_tool_response_conversion() {
        let internal = Message::tool_result("search_tool", r#"{"result": "ok"}"#);

        let gemini: GeminiContent = internal.to_provider().unwrap();

        assert_eq!(gemini.role, "user");
        assert!(gemini.parts[0].function_response.is_some());

        let func_resp = gemini.parts[0].function_response.as_ref().unwrap();
        assert_eq!(func_resp.name, "search_tool");
        assert_eq!(func_resp.response, serde_json::json!({ "result": "ok" }));
    }

    #[test]
    fn test_plain_text_tool_response_is_wrapped_in_object() {
        let internal = Message::tool_result("read_file", "plain text output");

        let gemini: GeminiContent = internal.to_provider().unwrap();

        let func_resp = gemini.parts[0].function_response.as_ref().unwrap();
        assert_eq!(
            func_resp.response,
            serde_json::json!({ "result": "plain text output" })
        );
    }

    #[test]
    fn test_non_object_json_tool_response_is_wrapped_in_object() {
        let internal = Message::tool_result("list_items", r#"["first", "second"]"#);

        let gemini: GeminiContent = internal.to_provider().unwrap();

        let func_resp = gemini.parts[0].function_response.as_ref().unwrap();
        assert_eq!(
            func_resp.response,
            serde_json::json!({ "result": ["first", "second"] })
        );
    }

    #[test]
    fn test_tool_schema_conversion() {
        let gemini_tool = GeminiTool {
            function_declarations: vec![GeminiFunctionDeclaration {
                name: "search".to_string(),
                description: Some("Search the web".to_string()),
                parameters_json_schema: Some(serde_json::json!({
                    "type": "object",
                    "properties": {
                        "q": { "type": "string" }
                    }
                })),
                parameters: None,
            }],
        };

        // Gemini → Internal
        let internal_schema: ToolSchema = ToolSchema::from_provider(gemini_tool.clone()).unwrap();
        assert_eq!(internal_schema.function.name, "search");

        // Internal → Gemini
        let roundtrip: GeminiTool = internal_schema.to_provider().unwrap();
        assert_eq!(roundtrip.function_declarations.len(), 1);
        assert_eq!(roundtrip.function_declarations[0].name, "search");
    }

    #[test]
    fn test_multiple_tools_grouped() {
        let tools = vec![
            ToolSchema {
                schema_type: "function".to_string(),
                function: FunctionSchema {
                    name: "search".to_string(),
                    description: "Search".to_string(),
                    parameters: serde_json::json!({"type": "object"}),
                },
            },
            ToolSchema {
                schema_type: "function".to_string(),
                function: FunctionSchema {
                    name: "read".to_string(),
                    description: "Read file".to_string(),
                    parameters: serde_json::json!({"type": "object"}),
                },
            },
        ];

        let gemini_tools: Vec<GeminiTool> = tools.to_provider().unwrap();

        // Gemini groups all tools into one
        assert_eq!(gemini_tools.len(), 1);
        assert_eq!(gemini_tools[0].function_declarations.len(), 2);
        assert_eq!(gemini_tools[0].function_declarations[0].name, "search");
        assert_eq!(gemini_tools[0].function_declarations[1].name, "read");
    }

    #[test]
    fn test_invalid_role_error() {
        let gemini = GeminiContent {
            role: "invalid_role".to_string(),
            parts: vec![GeminiPart {
                text: Some("test".to_string()),
                inline_data: None,
                file_data: None,
                function_call: None,
                function_response: None,
            }],
        };

        let result: ProtocolResult<Message> = Message::from_provider(gemini);
        assert!(matches!(result, Err(ProtocolError::InvalidRole(_))));
    }

    #[test]
    fn test_to_provider_uses_parameters_json_schema_field() {
        let tool = ToolSchema {
            schema_type: "function".to_string(),
            function: FunctionSchema {
                name: "bash".to_string(),
                description: "Run a command".to_string(),
                parameters: serde_json::json!({
                    "type": "object",
                    "properties": {
                        "command": { "type": "string" }
                    },
                    "required": ["command"],
                    "additionalProperties": false
                }),
            },
        };

        let gemini_tool: GeminiTool = tool.to_provider().unwrap();
        let decl = &gemini_tool.function_declarations[0];

        // Must use parametersJsonSchema, NOT the legacy parameters field
        assert!(
            decl.parameters_json_schema.is_some(),
            "parameters_json_schema should be set"
        );
        assert!(
            decl.parameters.is_none(),
            "legacy parameters field should be None"
        );

        // additionalProperties should be preserved (Gemini accepts it in this field)
        let schema = decl.parameters_json_schema.as_ref().unwrap();
        assert_eq!(schema["additionalProperties"], false);
        assert_eq!(schema["properties"]["command"]["type"], "string");
    }

    #[test]
    fn test_to_provider_serializes_as_parameters_json_schema() {
        let tool = ToolSchema {
            schema_type: "function".to_string(),
            function: FunctionSchema {
                name: "read".to_string(),
                description: "Read a file".to_string(),
                parameters: serde_json::json!({
                    "type": "object",
                    "properties": {
                        "path": { "type": "string" }
                    },
                    "additionalProperties": false
                }),
            },
        };

        let gemini_tool: GeminiTool = tool.to_provider().unwrap();
        let json = serde_json::to_string(&gemini_tool).unwrap();

        assert!(
            json.contains("parametersJsonSchema"),
            "serialized JSON should use 'parametersJsonSchema', got: {json}"
        );
        assert!(
            !json.contains("\"parameters\":"),
            "legacy 'parameters' field should not appear in output, got: {json}"
        );
        assert!(
            json.contains("additionalProperties"),
            "additionalProperties should be preserved in parametersJsonSchema, got: {json}"
        );
    }

    #[test]
    fn test_batch_to_provider_uses_parameters_json_schema() {
        let tools = vec![
            ToolSchema {
                schema_type: "function".to_string(),
                function: FunctionSchema {
                    name: "bash".to_string(),
                    description: "Run".to_string(),
                    parameters: serde_json::json!({
                        "type": "object",
                        "properties": { "command": { "type": "string" } },
                        "additionalProperties": false
                    }),
                },
            },
            ToolSchema {
                schema_type: "function".to_string(),
                function: FunctionSchema {
                    name: "read".to_string(),
                    description: "Read".to_string(),
                    parameters: serde_json::json!({
                        "type": "object",
                        "properties": {
                            "path": { "type": "string" },
                            "options": {
                                "type": "object",
                                "properties": {
                                    "encoding": { "type": "string" }
                                },
                                "additionalProperties": false
                            }
                        },
                        "additionalProperties": false
                    }),
                },
            },
        ];

        let gemini_tools: Vec<GeminiTool> = tools.to_provider().unwrap();
        let serialized = serde_json::to_string(&gemini_tools).unwrap();

        assert!(
            serialized.contains("parametersJsonSchema"),
            "should use parametersJsonSchema, got: {serialized}"
        );
        assert!(
            serialized.contains("additionalProperties"),
            "additionalProperties should be preserved, got: {serialized}"
        );
    }

    #[test]
    fn test_from_provider_prefers_parameters_json_schema_over_parameters() {
        let tool_with_both = GeminiTool {
            function_declarations: vec![GeminiFunctionDeclaration {
                name: "search".to_string(),
                description: Some("Search".to_string()),
                parameters_json_schema: Some(serde_json::json!({
                    "type": "object",
                    "properties": { "q": { "type": "string" } }
                })),
                parameters: Some(serde_json::json!({
                    "type": "object",
                    "properties": { "query": { "type": "string" } }
                })),
            }],
        };

        let schema: ToolSchema = ToolSchema::from_provider(tool_with_both).unwrap();
        // Should pick parametersJsonSchema
        assert_eq!(
            schema.function.parameters["properties"]["q"]["type"],
            "string"
        );
    }

    #[test]
    fn test_from_provider_falls_back_to_legacy_parameters() {
        let legacy_tool = GeminiTool {
            function_declarations: vec![GeminiFunctionDeclaration {
                name: "legacy".to_string(),
                description: Some("Legacy tool".to_string()),
                parameters_json_schema: None,
                parameters: Some(serde_json::json!({
                    "type": "object",
                    "properties": { "x": { "type": "integer" } }
                })),
            }],
        };

        let schema: ToolSchema = ToolSchema::from_provider(legacy_tool).unwrap();
        assert_eq!(
            schema.function.parameters["properties"]["x"]["type"],
            "integer"
        );
    }

    #[test]
    fn test_from_provider_handles_empty_parameters() {
        let tool_no_params = GeminiTool {
            function_declarations: vec![GeminiFunctionDeclaration {
                name: "ping".to_string(),
                description: Some("Ping".to_string()),
                parameters_json_schema: None,
                parameters: None,
            }],
        };

        let schema: ToolSchema = ToolSchema::from_provider(tool_no_params).unwrap();
        assert_eq!(schema.function.name, "ping");
        assert!(schema.function.parameters.is_null());
    }

    #[test]
    fn test_tool_roundtrip_preserves_additional_properties() {
        let tool = ToolSchema {
            schema_type: "function".to_string(),
            function: FunctionSchema {
                name: "edit".to_string(),
                description: "Edit a file".to_string(),
                parameters: serde_json::json!({
                    "type": "object",
                    "properties": {
                        "path": { "type": "string" },
                        "content": { "type": "string" }
                    },
                    "required": ["path"],
                    "additionalProperties": false
                }),
            },
        };

        // Internal → Gemini
        let gemini: GeminiTool = tool.to_provider().unwrap();

        // Gemini → Internal
        let roundtrip: ToolSchema = ToolSchema::from_provider(gemini).unwrap();

        assert_eq!(roundtrip.function.name, "edit");
        assert_eq!(roundtrip.function.parameters["additionalProperties"], false);
        assert_eq!(
            roundtrip.function.parameters["required"],
            serde_json::json!(["path"])
        );
    }

    #[test]
    fn test_empty_parts_has_default() {
        let internal = Message::assistant("", None);

        let gemini: GeminiContent = internal.to_provider().unwrap();

        // Should have at least one part with empty text
        assert_eq!(gemini.parts.len(), 1);
        assert_eq!(gemini.parts[0].text, Some(String::new()));
    }
}

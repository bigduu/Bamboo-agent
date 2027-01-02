//! Core type definitions for the tool system.

use serde::{Deserialize, Serialize};

/// Raw UTF-8 limit for an explicit Child answer recovery read.
pub const MAX_RECOVERABLE_RESULT_BYTES: usize = 32 * 1024;
/// A control byte can become seven bytes when the logical JSON is escaped
/// again in ToolResult. Leave room for identity fields and the tool wrapper.
pub const FULL_RESULT_WIRE_BYTES: usize = 8 * MAX_RECOVERABLE_RESULT_BYTES;

/// An image produced by a tool (e.g. an MCP `screenshot`), carried alongside the
/// textual result so it can be forwarded to vision-capable models. `data` is raw
/// base64 (no `data:` prefix).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct ToolResultImage {
    pub mime_type: String,
    pub data: String,
}

/// Represents the result of executing a tool.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ToolResult {
    pub success: bool,
    pub result: String,
    pub display_preference: Option<String>,
    /// Images returned by the tool (e.g. screenshots). Empty for the vast
    /// majority of tools; populated only by image-producing tools like MCP
    /// `screenshot`. Defaults to empty so existing serialized results load.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub images: Vec<ToolResultImage>,
}

impl ToolResult {
    /// Construct a text-only result (no images). Convenience for the common case.
    pub fn text(success: bool, result: impl Into<String>) -> Self {
        Self {
            success,
            result: result.into(),
            display_preference: None,
            images: Vec::new(),
        }
    }

    /// A successful structured result with the JSON display hint.
    pub fn json(value: serde_json::Value) -> Self {
        Self::text(true, value.to_string()).with_display_preference("json")
    }

    /// Attach the caller's display hint without changing the result payload.
    pub fn with_display_preference(mut self, preference: impl Into<String>) -> Self {
        self.display_preference = Some(preference.into());
        self
    }
}

/// Schema definition for a tool.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolSchema {
    #[serde(rename = "type")]
    pub schema_type: String,
    pub function: FunctionSchema,
}

impl ToolSchema {
    /// Describe a function with its original JSON parameter schema.
    pub fn function(
        name: impl Into<String>,
        description: impl Into<String>,
        parameters: serde_json::Value,
    ) -> Self {
        Self {
            schema_type: "function".into(),
            function: FunctionSchema {
                name: name.into(),
                description: description.into(),
                parameters,
            },
        }
    }
}

/// Function metadata for tool schema definition.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FunctionSchema {
    pub name: String,
    pub description: String,
    pub parameters: serde_json::Value,
}

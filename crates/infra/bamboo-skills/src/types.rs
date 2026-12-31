//! Skill types and shared data structures.

use serde::{Deserialize, Serialize};

/// Unique identifier for a skill (kebab-case)
pub type SkillId = String;

/// Complete definition of a skill
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SkillDefinition {
    /// Unique identifier (kebab-case)
    pub id: SkillId,

    /// Display name
    pub name: String,

    /// Human-readable description
    pub description: String,

    /// Normalized optional catalog summary from frontmatter or agents/openai.yaml.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub short_description: Option<String>,

    /// Optional license information from SKILL.md frontmatter
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub license: Option<String>,

    /// Optional compatibility notes from SKILL.md frontmatter
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compatibility: Option<String>,

    /// Optional arbitrary metadata from SKILL.md frontmatter
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<serde_json::Value>,

    /// Prompt fragment injected into system prompt
    pub prompt: String,

    /// Built-in tool references (format: "tool")
    #[serde(default)]
    pub tool_refs: Vec<String>,
}

impl SkillDefinition {
    /// Create a new skill definition.
    pub fn new(
        id: impl Into<String>,
        name: impl Into<String>,
        description: impl Into<String>,
        prompt: impl Into<String>,
    ) -> Self {
        Self {
            id: id.into(),
            name: name.into(),
            description: description.into(),
            short_description: None,
            license: None,
            compatibility: None,
            metadata: None,
            prompt: prompt.into(),
            tool_refs: Vec::new(),
        }
    }

    /// Add a tool reference
    pub fn with_tool_ref(mut self, tool_ref: impl Into<String>) -> Self {
        self.tool_refs.push(tool_ref.into());
        self
    }

    /// Check if this is a built-in skill (based on id prefix).
    pub fn is_builtin(&self) -> bool {
        self.id.starts_with("builtin-") || self.id.starts_with("system-")
    }
}

/// Configuration for skill store persistence
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SkillStoreConfig {
    /// Global skills directory (for example: `${BAMBOO_DATA_DIR}/skills`).
    pub skills_dir: std::path::PathBuf,
    /// Optional workspace root used for workspace-local skills discovery.
    ///
    /// When set, Bamboo also discovers skills from:
    /// - `<project_dir>/.bamboo/skills`
    /// - `<project_dir>/.bamboo/skills-<active_mode>` (when `active_mode` is set)
    ///
    /// This compatibility field predates first-class Project identity. It is a
    /// workspace overlay, not the stable Project home. New callers should use
    /// `SkillManager::store_for_project_workspace`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_dir: Option<std::path::PathBuf>,
    /// Optional active mode slug for mode-specific skill overrides.
    ///
    /// When set, Bamboo also discovers:
    /// - `${BAMBOO_DATA_DIR}/skills-<active_mode>`
    /// - `<project_dir>/.bamboo/skills-<active_mode>` (if project_dir is set)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_mode: Option<String>,
}

impl SkillStoreConfig {
    /// Use an explicit skill directory without project or mode overlays.
    pub fn for_directory(skills_dir: std::path::PathBuf) -> Self {
        Self {
            skills_dir,
            project_dir: None,
            active_mode: None,
        }
    }
}

impl Default for SkillStoreConfig {
    fn default() -> Self {
        // Resolve the data root only when no directory was supplied.
        Self::for_directory(bamboo_config::paths::bamboo_dir().join("skills"))
    }
}

/// Filter options for listing skills
#[derive(Debug, Clone, Default)]
pub struct SkillFilter {
    /// Search in name and description
    pub search: Option<String>,
}

impl SkillFilter {
    /// Create a new empty filter
    pub fn new() -> Self {
        Self::default()
    }

    /// Set search query
    pub fn with_search(mut self, search: impl Into<String>) -> Self {
        self.search = Some(search.into());
        self
    }

    /// Check if a skill matches this filter
    pub fn matches(&self, skill: &SkillDefinition) -> bool {
        if let Some(ref search) = self.search {
            let search_lower = search.to_lowercase();
            if !skill.name.to_lowercase().contains(&search_lower)
                && !skill.description.to_lowercase().contains(&search_lower)
            {
                return false;
            }
        }

        true
    }
}

/// Error types for skill operations
#[derive(Debug, thiserror::Error)]
pub enum SkillError {
    #[error("Skill not found: {0}")]
    NotFound(SkillId),

    #[error("Skill already exists: {0}")]
    AlreadyExists(SkillId),

    #[error("Invalid skill ID: {0}")]
    InvalidId(String),

    #[error("Validation error: {0}")]
    Validation(String),

    #[error("Storage error: {0}")]
    Storage(String),

    #[error(
        "Storage error: global workflow snapshot budget exceeded ({projected} > {limit} bytes)"
    )]
    PublicationBudgetExceeded { projected: usize, limit: usize },

    #[error("Read-only: {0}")]
    ReadOnly(String),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("YAML error: {0}")]
    Yaml(#[from] serde_yaml::Error),
}

/// Result type for skill operations
pub type SkillResult<T> = Result<T, SkillError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skill_definition_preserves_legacy_and_optional_fields() {
        let legacy = serde_json::json!({
            "id": "test-id", "name": "Test", "description": "Desc", "prompt": "Prompt"
        });
        let skill = SkillDefinition::new("test-id", "Test", "Desc", "Prompt");
        assert_eq!(
            serde_json::from_value::<SkillDefinition>(legacy.clone()).unwrap(),
            skill
        );
        assert!(skill.tool_refs.is_empty());
        let mut skill = skill.with_tool_ref("bash").with_tool_ref("read");
        skill.short_description = Some("Short description".into());
        skill.license = Some("MIT".into());
        skill.metadata = Some(serde_json::json!({"key": "value"}));

        let mut expected = legacy;
        expected["tool_refs"] = serde_json::json!(["bash", "read"]);
        expected["short_description"] = "Short description".into();
        expected["license"] = "MIT".into();
        expected["metadata"] = serde_json::json!({"key": "value"});
        assert_eq!(serde_json::to_value(&skill).unwrap(), expected);
        assert_eq!(
            serde_json::from_value::<SkillDefinition>(expected).unwrap(),
            skill
        );
    }

    #[test]
    fn test_skill_definition_is_builtin() {
        for (id, expected) in [
            ("builtin-test", true),
            ("system-test", true),
            ("custom-test", false),
            ("custom-builtin-test", false),
            ("systematic", false),
        ] {
            assert_eq!(
                SkillDefinition::new(id, "", "", "").is_builtin(),
                expected,
                "{id}"
            );
        }
    }

    #[test]
    fn test_skill_store_config_default() {
        let config = SkillStoreConfig::default();
        assert_eq!(
            config.skills_dir,
            bamboo_config::paths::bamboo_dir().join("skills")
        );
        assert!(config.project_dir.is_none() && config.active_mode.is_none());
    }

    #[test]
    fn skill_search_matches_name_or_description_only() {
        let skill =
            SkillDefinition::new("hidden-id", "Test Skill", "Search here", "private prompt");
        assert!(SkillFilter::new().matches(&skill));
        for (query, expected) in [
            ("test", true),
            ("SKILL", true),
            ("sEaRcH", true),
            ("xyz", false),
            ("hidden-id", false),
            ("private", false),
        ] {
            assert_eq!(
                SkillFilter::new().with_search(query).matches(&skill),
                expected,
                "{query}"
            );
        }
    }

    #[test]
    fn skill_errors_keep_the_missing_id_and_io_source() {
        use std::error::Error;
        assert!(SkillError::NotFound("skill-123".into())
            .to_string()
            .contains("skill-123"));
        let err = SkillError::from(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "file not found",
        ));
        assert_eq!(err.source().unwrap().to_string(), "file not found");
    }
}

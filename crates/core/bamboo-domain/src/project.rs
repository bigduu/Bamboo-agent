//! Stable Project identity and persistence DTOs.
//!
//! A Project is deliberately not derived from a workspace path. Workspaces are
//! mutable execution contexts, while [`ProjectId`] is the opaque durable key
//! used by sessions and Project-shared resources.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

// Sidebar snapshots must not be rewritten by v2 binaries that discard the
// unknown field when serializing an ordinary Project metadata update.
pub const PROJECT_MANIFEST_SCHEMA_VERSION: u32 = 3;
pub const PROJECT_INDEX_SCHEMA_VERSION: u32 = 3;

fn initial_project_revision() -> u64 {
    1
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("invalid project id: {0}")]
pub struct InvalidProjectId(pub String);

/// A workspace alone cannot select a Project. Archived registrations still
/// reserve the path but are not offered as destinations for new Sessions.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("workspace '{workspace}' requires an explicit matching Project, candidates: {candidate_project_ids:?}")]
pub struct WorkspaceAmbiguity {
    pub workspace: String,
    pub session_project_id: Option<ProjectId>,
    pub candidate_project_ids: Vec<ProjectId>,
}

/// Opaque, path-safe, stable Project identity.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProjectId(String);

impl ProjectId {
    pub const MAX_LEN: usize = 64;

    pub fn new() -> Self {
        Self(Uuid::new_v4().to_string())
    }

    pub fn parse(value: impl Into<String>) -> Result<Self, InvalidProjectId> {
        let value = value.into();
        let valid = !value.is_empty()
            && value.len() <= Self::MAX_LEN
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_');
        if valid {
            Ok(Self(value))
        } else {
            Err(InvalidProjectId(value))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_string(self) -> String {
        self.0
    }
}

impl Default for ProjectId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for ProjectId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl AsRef<str> for ProjectId {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl FromStr for ProjectId {
    type Err = InvalidProjectId;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

impl TryFrom<String> for ProjectId {
    type Error = InvalidProjectId;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl From<ProjectId> for String {
    fn from(value: ProjectId) -> Self {
        value.into_string()
    }
}

impl Serialize for ProjectId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for ProjectId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::parse(value).map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectStatus {
    #[default]
    Active,
    Archived,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectPathStatus {
    Configured,
    NeedsSelection,
    #[default]
    NeedsConfiguration,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceBinding {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_common_dir: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkContextWorkspace {
    Registered,
    Descendant,
}

impl WorkspaceBinding {
    /// A workspace identified solely by its path, without extra Git metadata.
    pub fn path_only(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            label: None,
            git_common_dir: None,
        }
    }

    /// Match the declared Project scope of an adopted Work workspace. A
    /// descendant has no registry metadata of its own. The Host must verify
    /// its canonical ownership and checkout identity before dispatch.
    pub fn match_work_context(
        &self,
        project_path: Option<&str>,
        bindings: &[Self],
    ) -> Option<WorkContextWorkspace> {
        if let Some(binding) = bindings.iter().find(|binding| binding.path == self.path) {
            return (binding == self).then_some(WorkContextWorkspace::Registered);
        }
        if self.label.is_some() || self.git_common_dir.is_some() {
            return None;
        }
        if project_path == Some(self.path.as_str()) {
            return Some(WorkContextWorkspace::Registered);
        }
        let path = std::path::Path::new(&self.path);
        if !path.is_absolute()
            || path
                .components()
                .any(|component| component == std::path::Component::ParentDir)
        {
            return None;
        }
        project_path
            .into_iter()
            .chain(bindings.iter().map(|binding| binding.path.as_str()))
            .map(std::path::Path::new)
            .any(|root| root.is_absolute() && path.starts_with(root))
            .then_some(WorkContextWorkspace::Descendant)
    }
}

/// Ordered, user-created sidebar bucket. The ID is stable across renames.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectSidebarSection {
    pub id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// Project-owned presentation state, independent from session execution metadata.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectSidebar {
    pub sections: Vec<ProjectSidebarSection>,
    /// Only explicit mappings assign a root to a bucket. Null records an
    /// explicit move to "No section"; creating a bucket never assigns roots.
    pub session_sections: BTreeMap<String, Option<String>>,
    pub hidden_legacy: bool,
}

/// A server-verified Section assignment for one lifetime of a Root.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectSidebarSectionBinding {
    pub section_id: String,
    pub root_birth_token: String,
}

/// Authoritative `${BAMBOO_DATA_DIR}/projects/<id>/project.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectManifest {
    pub schema_version: u32,
    pub id: ProjectId,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Optional user-defined sidebar grouping. Sections are derived from the
    /// Projects that reference them, so an empty Section has no durable row of
    /// its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub section: Option<String>,
    /// `None` means no sidebar has been saved/imported yet. Serialize explicit
    /// null so clients can distinguish support from an older backend.
    #[serde(default)]
    pub sidebar: Option<ProjectSidebar>,
    /// Root IDs mapped to the lifetimes authorized by the sidebar CAS.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub sidebar_section_bindings: BTreeMap<String, ProjectSidebarSectionBinding>,

    #[serde(default)]
    pub status: ProjectStatus,
    /// Canonical user source/work folder used when an assigned session has no
    /// explicit or persisted workspace. This is distinct from Bamboo's private
    /// `${BAMBOO_DATA_DIR}/projects/<id>` Project home.
    ///
    /// Legacy v1 manifests may remain unconfigured (`None`) until the user
    /// selects a path. New active Projects must be created with this field.
    #[serde(default)]
    pub project_path: Option<String>,
    /// Explicit migration/configuration state. Consumers must not infer a
    /// primary path from `workspace_bindings` ordering or labels.
    #[serde(default)]
    pub project_path_status: ProjectPathStatus,
    /// Default workspace choice for a user starting a new Project chat in the
    /// UI. API callers and Supervisor dispatches choose their workspace explicitly.
    #[serde(default)]
    pub new_chat_worktree: bool,
    /// Additional registered workspaces/worktrees. `project_path` is itself an
    /// authoritative registered root and is not duplicated in this collection.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workspace_bindings: Vec<WorkspaceBinding>,
    /// CAS token for metadata and workspace binding updates.
    #[serde(default = "initial_project_revision")]
    pub revision: u64,
    /// Revision of the Project-shared resource inventory.
    #[serde(default = "initial_project_revision")]
    pub resource_revision: u64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl ProjectManifest {
    /// Find the current named Section of this exact Root lifetime.
    pub async fn resolve_root_section(
        &self,
        root: &crate::Session,
        storage: &dyn crate::storage::Storage,
    ) -> Option<&ProjectSidebarSection> {
        if self.status != ProjectStatus::Active
            || root.kind != crate::SessionKind::Root
            || root.parent_session_id.is_some()
            || root.spawn_depth != 0
            || (!root.root_session_id.is_empty() && root.root_session_id != root.id)
            || root.project_id_meta().as_deref().map(str::trim) != Some(self.id.as_str())
        {
            return None;
        }

        let sidebar = self.sidebar.as_ref()?;
        let section_id = sidebar.session_sections.get(&root.id)?.as_deref()?;
        let section = sidebar
            .sections
            .iter()
            .find(|section| section.id == section_id)?;
        let birth_token = root.root_mode_birth_token();
        let authorized = match self.sidebar_section_bindings.get(&root.id) {
            Some(binding) => {
                binding.section_id == section.id && binding.root_birth_token == birth_token
            }
            None => storage
                .first_root_lifetime_matches(&root.id, &birth_token)
                .await
                .ok()?,
        };
        authorized.then_some(section)
    }

    pub fn new(
        id: ProjectId,
        name: impl Into<String>,
        description: Option<String>,
        now: DateTime<Utc>,
    ) -> Self {
        Self {
            schema_version: PROJECT_MANIFEST_SCHEMA_VERSION,
            id,
            name: name.into(),
            description,
            section: None,
            sidebar: None,
            sidebar_section_bindings: BTreeMap::new(),

            status: ProjectStatus::Active,
            project_path: None,
            project_path_status: ProjectPathStatus::NeedsConfiguration,
            new_chat_worktree: false,
            workspace_bindings: Vec::new(),
            revision: 1,
            resource_revision: 1,
            created_at: now,
            updated_at: now,
        }
    }

    /// Every workspace root owned by this Project, with the primary
    /// `project_path` first when configured.
    pub fn workspace_roots(&self) -> impl Iterator<Item = &str> {
        self.project_path.iter().map(String::as_str).chain(
            self.workspace_bindings
                .iter()
                .map(|binding| binding.path.as_str()),
        )
    }

    /// Test a canonical path against this Project's declared workspace roots.
    pub fn contains_workspace_path(&self, path: &std::path::Path) -> bool {
        self.workspace_roots().any(|root| path.starts_with(root))
    }

    pub fn workspace_count(&self) -> usize {
        usize::from(self.project_path.is_some()) + self.workspace_bindings.len()
    }

    /// Keep the public Project representation free of server-owned bindings.
    pub fn into_public_view(mut self) -> Self {
        self.sidebar_section_bindings.clear();

        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectIndexEntry {
    pub id: ProjectId,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub section: Option<String>,
    #[serde(default)]
    pub sidebar: Option<ProjectSidebar>,
    pub status: ProjectStatus,
    #[serde(default)]
    pub project_path: Option<String>,
    #[serde(default)]
    pub project_path_status: ProjectPathStatus,
    pub revision: u64,
    pub resource_revision: u64,
    pub workspace_count: usize,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl From<&ProjectManifest> for ProjectIndexEntry {
    fn from(manifest: &ProjectManifest) -> Self {
        Self {
            id: manifest.id.clone(),
            name: manifest.name.clone(),
            description: manifest.description.clone(),
            section: manifest.section.clone(),
            sidebar: manifest.sidebar.clone(),
            status: manifest.status,
            project_path: manifest.project_path.clone(),
            project_path_status: manifest.project_path_status,
            revision: manifest.revision,
            resource_revision: manifest.resource_revision,
            workspace_count: manifest.workspace_count(),
            created_at: manifest.created_at,
            updated_at: manifest.updated_at,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectIndex {
    pub schema_version: u32,
    pub revision: u64,
    pub updated_at: DateTime<Utc>,
    pub projects: BTreeMap<ProjectId, ProjectIndexEntry>,
}

impl ProjectIndex {
    pub fn empty(now: DateTime<Utc>) -> Self {
        Self {
            schema_version: PROJECT_INDEX_SCHEMA_VERSION,
            revision: 0,
            updated_at: now,
            projects: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectResourceKind {
    Settings,
    Skills,
    Commands,
    Memory,
    Artifacts,
    State,
}

/// Redacted inventory entry. It intentionally contains no file contents,
/// environment values, headers, credential references, or secrets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectResourceEntry {
    pub kind: ProjectResourceKind,
    pub present: bool,
    pub item_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectResourceSummary {
    pub project_id: ProjectId,
    pub resource_revision: u64,
    pub resources: Vec<ProjectResourceEntry>,
}

/// Legacy session input for the migration dry-run seam. Callers may provide
/// canonical/Git evidence explicitly; the server can enrich only omitted
/// evidence from a readable `workspace_path`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LegacySessionProjectInput {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub canonical_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_common_dir: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LegacyProjectMatchBasis {
    ExactCanonicalBinding,
    GitCommonDir,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LegacyProjectAssignment {
    pub session_id: String,
    pub project_id: ProjectId,
    pub basis: LegacyProjectMatchBasis,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LegacyProjectSuggestion {
    pub basis: LegacyProjectMatchBasis,
    pub session_ids: Vec<String>,
    pub workspace_paths: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LegacyProjectUnassigned {
    pub session_id: String,
    pub reason: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LegacyProjectDryRunReport {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub assignments: Vec<LegacyProjectAssignment>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub suggestions: Vec<LegacyProjectSuggestion>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unassigned: Vec<LegacyProjectUnassigned>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn project_id_is_opaque_and_path_safe() {
        for valid in ["01JABCDEF0123456789ABCDEFG", "uuid-like_value-1"] {
            let id: ProjectId = valid.parse().unwrap();
            assert_eq!(id.as_str(), valid);
            let encoded = serde_json::to_string(&id).unwrap();
            assert_eq!(serde_json::from_str::<ProjectId>(&encoded).unwrap(), id);
        }

        for invalid in ["", ".", "..", "../escape", "a/b", r"a\b", "with space"] {
            assert!(invalid.parse::<ProjectId>().is_err(), "{invalid}");
        }
    }

    #[test]
    fn old_manager_binding_is_ignored_and_not_written_back() {
        let project = ProjectManifest::new(ProjectId::new(), "Legacy", None, Utc::now());
        let mut stored = serde_json::to_value(&project).unwrap();
        stored["project_manager"] = serde_json::json!({"session_id": "removed"});
        let decoded: ProjectManifest = serde_json::from_value(stored).unwrap();
        assert_eq!(decoded, project);
        assert!(serde_json::to_value(&decoded)
            .unwrap()
            .get("project_manager")
            .is_none());
    }

    #[test]
    fn manifest_additive_fields_have_safe_defaults() {
        let value = serde_json::json!({
            "schema_version": 1,
            "id": "01JABCDEF0123456789ABCDEFG",
            "name": "Zenith",
            "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-01T00:00:00Z"
        });
        let manifest: ProjectManifest = serde_json::from_value(value).unwrap();
        assert_eq!(manifest.status, ProjectStatus::Active);
        assert!(manifest.section.is_none());
        assert!(manifest.sidebar.is_none());
        assert!(manifest.project_path.is_none());
        assert_eq!(
            manifest.project_path_status,
            ProjectPathStatus::NeedsConfiguration
        );
        assert!(manifest.workspace_bindings.is_empty());
        assert_eq!(manifest.revision, 1);
        assert_eq!(manifest.resource_revision, 1);
        assert_eq!(
            serde_json::to_value(&manifest).unwrap().get("sidebar"),
            Some(&serde_json::Value::Null)
        );
        assert_eq!(
            serde_json::to_value(ProjectIndexEntry::from(&manifest))
                .unwrap()
                .get("sidebar"),
            Some(&serde_json::Value::Null)
        );
    }

    #[test]
    fn sidebar_public_serde_roundtrip_preserves_empty_buckets_and_explicit_clearing() {
        let sidebar = ProjectSidebar {
            sections: vec![ProjectSidebarSection {
                id: "section:2d567c47-a081-4a8d-9c9e-246bce470c9f".into(),
                name: "Support".into(),
                description: None,
            }],
            session_sections: BTreeMap::from([("root".into(), None)]),
            hidden_legacy: true,
        };
        let encoded = serde_json::to_value(&sidebar).unwrap();
        assert!(encoded["session_sections"]["root"].is_null());
        assert_eq!(
            serde_json::from_value::<ProjectSidebar>(encoded).unwrap(),
            sidebar
        );
    }
}

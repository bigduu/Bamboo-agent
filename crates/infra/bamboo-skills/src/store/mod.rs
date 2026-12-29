//! Skill store with in-memory cache and markdown persistence.
//!
//! This module provides the central storage and management system for skills.
//! Skills are loaded from Markdown files on disk and cached in memory for
//! fast access during agent execution.
//!
//! # Architecture
//!
//! The skill store uses a dual-layer architecture:
//! 1. **Disk Storage**: Skills are persisted as Markdown files in the skills directory
//! 2. **In-Memory Cache**: Loaded skills are cached in a `RwLock<HashMap>` for fast access
//!
//! # Skill Discovery
//!
//! On initialization, the store:
//! 1. Scans the skills directory for `SKILL.md` files
//! 2. Parses frontmatter and content for each skill
//! 3. Loads skills into the in-memory cache
//! 4. Creates built-in skills if the directory is empty
//!
//! # Read-Only Design
//!
//! Skills are designed to be edited as Markdown files directly, not through
//! the API. All modification methods return `SkillError::ReadOnly`.
//!
//! # Example
//!
//! ```rust,ignore
//! use bamboo_agent::skill::{SkillStore, SkillStoreConfig};
//! use std::path::PathBuf;
//!
//! #[tokio::main]
//! async fn main() {
//!     let config = SkillStoreConfig {
//!         skills_dir: PathBuf::from("./skills"),
//!         ..Default::default()
//!     };
//!
//!     let store = SkillStore::new(config);
//!     store.initialize().await.expect("Failed to initialize");
//!
//!     // List all skills
//!     let skills = store.list_skills(None, false).await;
//!     for skill in skills {
//!         println!("{}: {}", skill.name, skill.description);
//!     }
//! }
//! ```

pub mod builtin;
mod catalog_watcher;
pub mod parser;
mod quality;
mod refresh;
pub mod storage;

pub use quality::SkillQuality;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
mod codex_frontmatter;

use std::hash::Hash;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use sha2::{Digest, Sha256};
use tokio::sync::RwLock;
use tracing::info;

use self::catalog_watcher::CatalogWatcher;
use crate::catalog::{
    entry_from_skill, legacy_migration_status, load_bundle_metadata,
    workflow_catalog_content_digest, LegacyWorkflowMigrationStatus, ShadowedWorkflowCandidate,
    WorkflowCatalogEntry, WorkflowCatalogEvent, WorkflowCatalogEventKind, WorkflowCatalogSnapshot,
    WorkflowKind, WorkflowStatus,
};
use crate::progressive::source::{
    CandidateKey, CapturedSkill, CapturedSources, SourceBinding, SourceBudgetExhausted, SourcePool,
};
use crate::store::builtin::{archive_exact_legacy_materialization, load_builtin_skill_bundles};
use crate::store::parser::render_skill_markdown;
use crate::store::storage::{
    discover_plugin_skill_dirs, ensure_skills_dir, read_skill_file_bounded, write_skill_file,
    FailedSkillRecord, LoadedSkillRecord, SkillDirectorySource, SkillDiscoveryDir,
};
use crate::types::{
    SkillDefinition, SkillError, SkillFilter, SkillId, SkillResult, SkillStoreConfig,
};

/// A refreshed existing mode store; no publication guard or resource is retained.
/// Preparation completes before the host takes configuration/Session owners.
pub struct PreparedSkillInputStore {
    store: Arc<SkillStore>,
    mode: Option<String>,
}

/// Sealed current-publication borrow. Only correlated data can be inspected;
/// Source handles and auxiliary/policy owners never escape its lifetime.
pub struct CurrentSkillInputPublication<'a> {
    inputs: Vec<crate::progressive::CurrentSkillInput<'a>>,
    store: &'a SkillStore,
    bindings: &'a HashMap<SkillId, SourceBinding>,
    resources: &'a HashMap<SkillId, SkillResourceSnapshot>,
    auxiliary_identities: Vec<(&'a str, &'a str, String)>,
}
impl CurrentSkillInputPublication<'_> {
    pub fn inputs(&self) -> &[crate::progressive::CurrentSkillInput<'_>] {
        &self.inputs
    }
    /// Synchronous charged validation after the host's final fallible read.
    pub fn validate_current(&self) -> SkillResult<()> {
        for input in &self.inputs {
            let id = &input.selection.id;
            self.bindings
                .get(id)
                .ok_or_else(|| {
                    SkillError::Validation("Skill source binding is unavailable".into())
                })?
                .validate_charged(
                    &self.store.retained_budget.sources,
                    self.resources.get(id).ok_or_else(|| {
                        SkillError::Validation("Skill resources are unavailable".into())
                    })?,
                    self.store.snapshot_limits.max_file_bytes,
                    &self.store.retained_budget.selected,
                )
                .map_err(|error| SkillError::Validation(error.to_string()))?;
        }
        for (id, path, expected) in &self.auxiliary_identities {
            let (identity, _) = self.bindings[*id]
                .selected(
                    &self.store.retained_budget.sources,
                    Path::new(path),
                    Some(self.resources[*id][*path].as_slice()),
                    self.store.snapshot_limits.max_file_bytes,
                    &self.store.retained_budget.selected,
                    false,
                )
                .map_err(|error| SkillError::Validation(error.to_string()))?;
            if &identity != expected {
                return Err(SkillError::Validation(
                    "Skill auxiliary Source changed during preparation".into(),
                ));
            }
        }
        Ok(())
    }
}
impl PreparedSkillInputStore {
    /// Check the existing mode store's immutable scope, without exposing a
    /// handle or changing legacy alias caching used by pinned activations.
    pub fn validate_scope(
        &self,
        project_home: Option<&Path>,
        workspace: Option<&Path>,
    ) -> SkillResult<()> {
        if self.store.project_home_dir.as_deref() != project_home
            || self.store.workspace_overlay_dir.as_deref() != workspace
        {
            return Err(SkillError::Validation(
                "Skill current-input store does not match the host scope".into(),
            ));
        }
        Ok(())
    }

    /// The host acquires its existing Session owner before entering this seam.
    /// Its callback may await one final direct storage read, then must validate
    /// Source and render synchronously. A final Source check precedes success.
    pub async fn with_current_inputs<T>(
        &self,
        access: &crate::progressive::SkillCatalogEligibility,
        selections: &[crate::WorkflowSelection],
        finish: impl for<'a> FnOnce(
            &'a CurrentSkillInputPublication<'a>,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = SkillResult<T>> + Send + 'a>,
        >,
    ) -> SkillResult<T> {
        let store = &self.store;
        let _operation = store.retained_budget.selected.operation()?;
        let _publication = store.snapshot_publish_lock.read().await;
        let skill_catalog = store.skill_catalog.read().await;
        let catalog = &skill_catalog.snapshot;
        let definitions = store.skills.read().await;
        let sources = store.instruction_sources.read().await;
        let resources = store.skill_resources.read().await;
        // Validate restriction syntax even for an ordinary input with no selection.
        crate::progressive::eligible_metadata(&[], access)?;
        let mut ids = BTreeSet::new();
        let mut locators = Vec::new();
        for selection in selections {
            if !ids.insert(&selection.id)
                || !access.explicit.contains(&selection.id)
                || access.deny_all
                || access.disabled.contains(&selection.id)
                || access
                    .ceiling
                    .as_ref()
                    .is_some_and(|ids| !ids.contains(&selection.id))
            {
                return Err(SkillError::Validation(
                    "Skill selection is duplicate or denied".into(),
                ));
            }
            let entry = catalog
                .entries
                .iter()
                .find(|entry| entry.id == selection.id)
                .ok_or_else(|| SkillError::Validation("selected Skill is unavailable".into()))?;
            if !entry.winner
                || entry.legacy
                || entry.kind != WorkflowKind::Instruction
                || entry.status != WorkflowStatus::Valid
                || entry.source != selection.source
                || entry.revision != selection.revision
                || entry.revision == 0
                || catalog.revision == 0
                || entry.invocation_policy["explicit"].as_bool() != Some(true)
            {
                return Err(SkillError::Validation(
                    "selected Skill publication does not match".into(),
                ));
            }
            let binding = sources.get(&selection.id).ok_or_else(|| {
                SkillError::Validation("selected Skill has no current Source".into())
            })?;
            locators.push(binding.main_locator());
        }
        let inputs = selections
            .iter()
            .zip(&locators)
            .map(|(selection, locator)| {
                Ok(crate::progressive::CurrentSkillInput {
                    selection,
                    definition: definitions.get(&selection.id).ok_or_else(|| {
                        SkillError::Validation("selected definition is unavailable".into())
                    })?,
                    catalog_entry: catalog
                        .entries
                        .iter()
                        .find(|entry| entry.id == selection.id)
                        .expect("validated catalog entry"),
                    revision: selection.revision,
                    catalog_revision: catalog.revision,
                    mode: self.mode.as_deref(),
                    main_resource: locator,
                })
            })
            .collect::<SkillResult<Vec<_>>>()?;
        // Borrow current auxiliary bytes and capture only charged probe
        // identities. A physical or raw change across the final host await
        // must fail, even when the normalized definition is unchanged.
        let mut auxiliary_identities = Vec::new();
        for input in &inputs {
            let id = input.selection.id.as_str();
            let auxiliary = resources
                .get(id)
                .ok_or_else(|| SkillError::Validation("Skill resources are unavailable".into()))?;
            for (path, bytes) in auxiliary.iter() {
                let (identity, _) = sources.bindings[id]
                    .selected(
                        &store.retained_budget.sources,
                        Path::new(path),
                        Some(bytes.as_slice()),
                        store.snapshot_limits.max_file_bytes,
                        &store.retained_budget.selected,
                        false,
                    )
                    .map_err(|error| SkillError::Validation(error.to_string()))?;
                auxiliary_identities.push((id, path.as_str(), identity));
            }
        }
        let publication = CurrentSkillInputPublication {
            inputs,
            store,
            bindings: &sources.bindings,
            resources: &resources,
            auxiliary_identities,
        };
        let result = finish(&publication).await?;
        publication.validate_current()?;
        Ok(result)
    }
}

struct ProgressiveSources {
    packages: HashMap<SkillId, (SourceBinding, SkillResourceSnapshot)>,
    budget: Arc<RetainedResourceBudget>,
    limit: usize,
    // Drop the retained resource maps before releasing their publication charge.
    _publication: tokio::sync::OwnedRwLockReadGuard<PublicationLease>,
}

static SKILL_PROBE_WORKERS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);

const MAX_PINNED_SKILL_ACTIVATIONS: usize = 256;
const MAX_WORKFLOW_FILE_BYTES: usize = 8 * 1024 * 1024;
const MAX_WORKFLOW_SKILL_BYTES: usize = 32 * 1024 * 1024;
const MAX_WORKFLOW_PUBLICATION_BYTES: usize = 128 * 1024 * 1024;
const MAX_RETAINED_WORKFLOW_BYTES: usize = 256 * 1024 * 1024;
pub(crate) const MAX_WORKFLOW_RESOURCES_PER_SKILL: usize = 1024;
const MAX_WORKFLOW_RESOURCES_PER_PUBLICATION: usize = 4096;
pub(crate) const MAX_WORKFLOW_RESOURCE_PATH_BYTES: usize = 1024;
const MAX_WORKFLOWS_PER_PUBLICATION: usize = 1024;
const MAX_CACHED_WORKSPACE_STORES: usize = 64;
const MAX_CACHED_WORKSPACE_ALIASES: usize = 256;
const MAX_CACHED_MODE_STORES: usize = 16;
static NEXT_SKILL_STORE_TOKEN: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Copy)]
pub(crate) struct SkillSnapshotLimits {
    pub(crate) max_file_bytes: usize,
    pub(crate) max_skill_bytes: usize,
    pub(crate) max_publication_bytes: usize,
    pub(crate) max_retained_bytes: usize,
}

impl Default for SkillSnapshotLimits {
    fn default() -> Self {
        Self {
            max_file_bytes: MAX_WORKFLOW_FILE_BYTES,
            max_skill_bytes: MAX_WORKFLOW_SKILL_BYTES,
            max_publication_bytes: MAX_WORKFLOW_PUBLICATION_BYTES,
            max_retained_bytes: MAX_RETAINED_WORKFLOW_BYTES,
        }
    }
}

#[derive(Debug, Clone)]
struct ActivationBudgetCharge {
    definition_bytes: usize,
    resources: Vec<(usize, usize)>,
}

#[derive(Debug, Default)]
struct RetainedResourceBudgetState {
    total_bytes: usize,
    activations: HashMap<String, ActivationBudgetCharge>,
    publications: HashMap<u64, ActivationBudgetCharge>,
    resources: HashMap<usize, (usize, usize)>,
}

#[derive(Debug, Default)]
struct RetainedResourceBudget {
    state: Mutex<RetainedResourceBudgetState>,
    sources: Arc<SourcePool>,
    linked_library_root: Option<Arc<crate::progressive::source::LinkedLibraryRoot>>,
    selected: Arc<crate::progressive::read::SelectedBudget>,
    // Cold admission may add cached stores. Hot reloads can only reclaim them.
    scoped_admission: Arc<RwLock<()>>,
    publication_revision: AtomicU64,
    instruction_revisions: Mutex<HashMap<[u8; 32], Weak<u64>>>,
}

struct PublicationLease {
    budget: Arc<RetainedResourceBudget>,
    store_token: u64,
}

impl Drop for PublicationLease {
    fn drop(&mut self) {
        self.budget.release_publication(self.store_token);
    }
}

impl RetainedResourceBudget {
    fn next_publication_revision(&self) -> u64 {
        self.publication_revision.fetch_add(1, Ordering::Relaxed) + 1
    }

    fn share_instruction_revisions(
        &self,
        entries: &mut [WorkflowCatalogEntry],
        bindings: &HashMap<SkillId, SourceBinding>,
    ) -> Vec<Arc<u64>> {
        let mut revisions = self
            .instruction_revisions
            .lock()
            .expect("Instruction revision lock");
        revisions.retain(|_, revision| revision.strong_count() != 0);
        entries
            .iter_mut()
            .filter(|entry| {
                entry.winner
                    && !entry.legacy
                    && entry.kind == WorkflowKind::Instruction
                    && entry.status == WorkflowStatus::Valid
            })
            .filter_map(|entry| {
                let binding = bindings.get(&entry.id)?;
                let identity = Sha256::new()
                    .chain_update(binding.metadata_identity())
                    .chain_update(entry.content_digest.as_bytes())
                    .finalize()
                    .into();
                let shared = revisions.entry(identity).or_default();
                let revision = shared.upgrade().unwrap_or_else(|| {
                    let revision = Arc::new(entry.revision);
                    *shared = Arc::downgrade(&revision);
                    revision
                });
                entry.revision = *revision;
                Some(revision)
            })
            .collect()
    }

    fn replace(
        &self,
        activation_id: &str,
        definition_bytes: usize,
        resources: Vec<(usize, usize)>,
        limit: usize,
    ) -> SkillResult<()> {
        let mut state = self.state.lock().expect("workflow retained budget lock");
        if !state.activations.contains_key(activation_id)
            && state.activations.len() >= MAX_PINNED_SKILL_ACTIVATIONS
        {
            return Err(SkillError::Storage(format!(
                "global active workflow snapshot capacity ({MAX_PINNED_SKILL_ACTIVATIONS}) reached"
            )));
        }
        let old = state.activations.get(activation_id);
        let old_definition_bytes = old.map(|charge| charge.definition_bytes).unwrap_or(0);
        let old_resource_ids: HashSet<usize> = old
            .map(|charge| charge.resources.iter().map(|(id, _)| *id).collect())
            .unwrap_or_default();
        let mut projected = state.total_bytes.saturating_sub(old_definition_bytes);
        for resource_id in &old_resource_ids {
            if state
                .resources
                .get(resource_id)
                .is_some_and(|(_, references)| *references == 1)
            {
                projected = projected.saturating_sub(state.resources[resource_id].0);
            }
        }
        projected = projected.saturating_add(definition_bytes);
        for (resource_id, bytes) in &resources {
            let remains_after_replace =
                state
                    .resources
                    .get(resource_id)
                    .is_some_and(|(_, references)| {
                        *references > usize::from(old_resource_ids.contains(resource_id))
                    });
            if !remains_after_replace {
                projected = projected.saturating_add(*bytes);
            }
        }
        if projected > limit {
            return Err(SkillError::Storage(format!(
                "retained workflow snapshot budget exceeded ({projected} > {limit} bytes)"
            )));
        }

        if let Some(old) = state.activations.remove(activation_id) {
            state.total_bytes = state.total_bytes.saturating_sub(old.definition_bytes);
            for (resource_id, _) in old.resources {
                if let Some((bytes, references)) = state.resources.get_mut(&resource_id) {
                    *references -= 1;
                    if *references == 0 {
                        let bytes = *bytes;
                        state.resources.remove(&resource_id);
                        state.total_bytes = state.total_bytes.saturating_sub(bytes);
                    }
                }
            }
        }
        state.total_bytes = state.total_bytes.saturating_add(definition_bytes);
        for (resource_id, bytes) in &resources {
            if !state.resources.contains_key(resource_id) {
                state.total_bytes = state.total_bytes.saturating_add(*bytes);
                state.resources.insert(*resource_id, (*bytes, 0));
            }
            state
                .resources
                .get_mut(resource_id)
                .expect("retained resource charge")
                .1 += 1;
        }
        state.activations.insert(
            activation_id.to_string(),
            ActivationBudgetCharge {
                definition_bytes,
                resources,
            },
        );
        Ok(())
    }

    fn release(&self, activation_id: &str) {
        let mut state = self.state.lock().expect("workflow retained budget lock");
        let Some(old) = state.activations.remove(activation_id) else {
            return;
        };
        state.total_bytes = state.total_bytes.saturating_sub(old.definition_bytes);
        for (resource_id, _) in old.resources {
            if let Some((bytes, references)) = state.resources.get_mut(&resource_id) {
                *references -= 1;
                if *references == 0 {
                    let bytes = *bytes;
                    state.resources.remove(&resource_id);
                    state.total_bytes = state.total_bytes.saturating_sub(bytes);
                }
            }
        }
    }

    fn replace_publication(
        &self,
        store_token: u64,
        definition_bytes: usize,
        resources: &[(usize, usize)],
        limit: usize,
    ) -> SkillResult<()> {
        let mut state = self.state.lock().expect("workflow retained budget lock");
        let old = state.publications.get(&store_token);
        let old_definition_bytes = old.map(|charge| charge.definition_bytes).unwrap_or(0);
        let old_resource_ids: HashSet<usize> = old
            .map(|charge| charge.resources.iter().map(|(id, _)| *id).collect())
            .unwrap_or_default();
        let mut projected = state.total_bytes.saturating_sub(old_definition_bytes);
        for resource_id in &old_resource_ids {
            if state
                .resources
                .get(resource_id)
                .is_some_and(|(_, refs)| *refs == 1)
            {
                projected = projected.saturating_sub(state.resources[resource_id].0);
            }
        }
        projected = projected.saturating_add(definition_bytes);
        for (resource_id, bytes) in resources {
            let remains = state.resources.get(resource_id).is_some_and(|(_, refs)| {
                *refs > usize::from(old_resource_ids.contains(resource_id))
            });
            if !remains {
                projected = projected.saturating_add(*bytes);
            }
        }
        if projected > limit {
            return Err(SkillError::PublicationBudgetExceeded { projected, limit });
        }
        if let Some(old) = state.publications.remove(&store_token) {
            Self::remove_charge(&mut state, old);
        }
        Self::add_charge(&mut state, definition_bytes, resources);
        state.publications.insert(
            store_token,
            ActivationBudgetCharge {
                definition_bytes,
                resources: resources.to_vec(),
            },
        );
        Ok(())
    }

    #[cfg(test)]
    fn retained_bytes(&self) -> usize {
        self.state
            .lock()
            .expect("workflow retained budget lock")
            .total_bytes
    }

    fn release_publication(&self, store_token: u64) {
        let mut state = self.state.lock().expect("workflow retained budget lock");
        if let Some(old) = state.publications.remove(&store_token) {
            Self::remove_charge(&mut state, old);
        }
    }

    fn remove_charge(state: &mut RetainedResourceBudgetState, charge: ActivationBudgetCharge) {
        state.total_bytes = state.total_bytes.saturating_sub(charge.definition_bytes);
        for (resource_id, _) in charge.resources {
            if let Some((bytes, references)) = state.resources.get_mut(&resource_id) {
                *references -= 1;
                if *references == 0 {
                    let bytes = *bytes;
                    state.resources.remove(&resource_id);
                    state.total_bytes = state.total_bytes.saturating_sub(bytes);
                }
            }
        }
    }

    fn add_charge(
        state: &mut RetainedResourceBudgetState,
        definition_bytes: usize,
        resources: &[(usize, usize)],
    ) {
        state.total_bytes = state.total_bytes.saturating_add(definition_bytes);
        for (resource_id, bytes) in resources {
            if !state.resources.contains_key(resource_id) {
                state.total_bytes = state.total_bytes.saturating_add(*bytes);
                state.resources.insert(*resource_id, (*bytes, 0));
            }
            state
                .resources
                .get_mut(resource_id)
                .expect("resource charge")
                .1 += 1;
        }
    }
}

pub(crate) type SkillResourceSnapshot = std::sync::Arc<HashMap<String, std::sync::Arc<Vec<u8>>>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillActivationDescriptor {
    pub catalog_revision: u64,
    pub skill_revisions: BTreeMap<SkillId, u64>,
    pub selected_skill_mode: Option<String>,
}

/// Serializable immutable activation payload. This is intentionally separate
/// from the in-memory Arc graph so a session can restore the exact workflow
/// revision after a server restart without consulting a newer catalog.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SkillActivationSnapshot {
    pub catalog_revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_skill_mode: Option<String>,
    pub skills: BTreeMap<SkillId, SkillActivationSnapshotEntry>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SkillActivationSnapshotEntry {
    pub definition: SkillDefinition,
    pub catalog_entry: WorkflowCatalogEntry,
    pub revision: u64,
    #[serde(default)]
    pub resources: BTreeMap<String, Vec<u8>>,
}

#[derive(Debug, Clone)]
struct PinnedSkillDefinition {
    definition: Arc<SkillDefinition>,
    catalog_entry: WorkflowCatalogEntry,
    root: PathBuf,
    revision: u64,
    resources: SkillResourceSnapshot,
}

#[derive(Debug, Clone)]
struct PinnedSkillActivation {
    catalog_revision: u64,
    selected_skill_mode: Option<String>,
    restored_from_durable_snapshot: bool,
    skills: HashMap<SkillId, PinnedSkillDefinition>,
}

impl PinnedSkillActivation {
    fn descriptor(&self) -> SkillActivationDescriptor {
        SkillActivationDescriptor {
            catalog_revision: self.catalog_revision,
            skill_revisions: self
                .skills
                .iter()
                .map(|(id, skill)| (id.clone(), skill.revision))
                .collect(),
            selected_skill_mode: self.selected_skill_mode.clone(),
        }
    }

    fn catalog_entries(&self) -> Vec<WorkflowCatalogEntry> {
        let mut entries = self
            .skills
            .values()
            .map(|skill| skill.catalog_entry.clone())
            .collect::<Vec<_>>();
        entries.sort_by(|left, right| left.id.cmp(&right.id));
        entries
    }
}

#[derive(Debug, Default)]
struct PinnedSkillActivations {
    by_id: HashMap<String, PinnedSkillActivation>,
}

impl PinnedSkillActivations {
    fn insert(
        &mut self,
        activation_id: String,
        activation: PinnedSkillActivation,
    ) -> SkillResult<()> {
        if !self.by_id.contains_key(&activation_id)
            && self.by_id.len() >= MAX_PINNED_SKILL_ACTIVATIONS
        {
            return Err(SkillError::Storage(format!(
                "active workflow snapshot capacity ({MAX_PINNED_SKILL_ACTIVATIONS}) reached"
            )));
        }
        self.by_id.insert(activation_id, activation);
        Ok(())
    }

    fn remove(&mut self, activation_id: &str) -> Option<PinnedSkillActivation> {
        self.by_id.remove(activation_id)
    }
}

fn invalid_placeholder(
    id: &str,
    source: SkillDirectorySource,
    revision: u64,
    error: &str,
    migration_status: Option<LegacyWorkflowMigrationStatus>,
) -> WorkflowCatalogEntry {
    WorkflowCatalogEntry {
        id: id.to_string(),
        name: id.to_string(),
        description: "Invalid workflow bundle".to_string(),
        kind: WorkflowKind::Instruction,
        source: source.into(),
        revision,
        content_digest: String::new(),
        version: "1".to_string(),
        invocation_policy: serde_json::json!({"explicit": false, "automatic": false}),
        argument_schema: serde_json::json!({"type": "object"}),
        status: WorkflowStatus::Invalid,
        legacy: migration_status.is_some(),
        migration_status,
        last_error: Some(error.to_string()),
        winner: true,
        shadowed_candidates: Vec::new(),
    }
}

fn assign_catalog_content_digests(
    entries: &mut [WorkflowCatalogEntry],
    definitions: &HashMap<SkillId, SkillDefinition>,
    resources: &HashMap<SkillId, SkillResourceSnapshot>,
) {
    for entry in entries {
        // An invalid last-known-good entry is cloned from its previous exact
        // publication. Preserve that identity until a valid replacement wins.
        if entry.status == WorkflowStatus::Invalid && !entry.content_digest.is_empty() {
            continue;
        }
        entry.content_digest = workflow_catalog_content_digest(
            entry,
            definitions.get(&entry.id),
            resources
                .get(&entry.id)
                .into_iter()
                .flat_map(|resources| resources.iter())
                .map(|(path, bytes)| (path.as_str(), bytes.as_slice())),
        );
    }
}

fn stable_workspace_hash(path: &Path) -> u64 {
    const OFFSET: u64 = 0xcbf29ce484222325;
    const PRIME: u64 = 0x100000001b3;
    path.as_os_str()
        .to_string_lossy()
        .as_bytes()
        .iter()
        .fold(OFFSET, |hash, byte| {
            (hash ^ u64::from(*byte)).wrapping_mul(PRIME)
        })
}

#[derive(Debug, Clone, Default)]
struct SkillCatalogPublication {
    snapshot: WorkflowCatalogSnapshot,
    quality: Arc<HashMap<SkillId, SkillQuality>>,
    legacy_resource_fallbacks: HashSet<SkillId>,
    /// Other scoped publications reuse a revision only while its exact
    /// captured source and content have a live publication owner.
    _instruction_revisions: Vec<Arc<u64>>,
}

#[derive(Debug, Clone, Default)]
struct InstructionSourcePublication {
    bindings: HashMap<SkillId, SourceBinding>,
    available: bool,
}

impl InstructionSourcePublication {
    fn get(&self, id: &str) -> Option<&SourceBinding> {
        if self.available {
            self.bindings.get(id)
        } else {
            None
        }
    }
}

#[derive(Debug, Default)]
struct WorkflowCatalogPublication {
    snapshot: WorkflowCatalogSnapshot,
    executable_ids: HashSet<SkillId>,
}

impl WorkflowCatalogPublication {
    fn executable_snapshot(&self) -> WorkflowCatalogSnapshot {
        WorkflowCatalogSnapshot {
            revision: self.snapshot.revision,
            entries: self
                .snapshot
                .entries
                .iter()
                .filter(|entry| entry.winner && self.executable_ids.contains(&entry.id))
                .cloned()
                .collect(),
        }
    }
}

fn read_published_run_definition(
    entry: &WorkflowCatalogEntry,
    bytes: &[u8],
) -> SkillResult<Option<bamboo_domain::WorkflowRunDefinition>> {
    let value: serde_yaml::Value = serde_yaml::from_slice(bytes)
        .map_err(|_| SkillError::Validation("invalid pinned workflow yaml".into()))?;
    if value.get("workflow_schema").is_none() {
        return Ok(None);
    }
    let definition: bamboo_domain::WorkflowRunDefinition = serde_yaml::from_slice(bytes)
        .map_err(|_| SkillError::Validation("invalid pinned workflow definition".into()))?;
    bamboo_domain::CompiledWorkflow::compile(definition.clone())
        .map_err(|_| SkillError::Validation("invalid pinned workflow definition".into()))?;
    if definition.id != entry.id || definition.revision != entry.revision {
        return Err(SkillError::Validation(
            "workflow identity does not match its catalog entry".into(),
        ));
    }
    Ok(Some(definition))
}

struct PreviousCatalog<'a> {
    roots: &'a HashMap<SkillId, PathBuf>,
    definitions: &'a HashMap<SkillId, SkillDefinition>,
    resources: &'a HashMap<SkillId, SkillResourceSnapshot>,
    catalog: &'a WorkflowCatalogSnapshot,
    legacy_resource_fallbacks: &'a HashSet<SkillId>,
}

impl PreviousCatalog<'_> {
    fn bundle(
        &self,
        entry: &WorkflowCatalogEntry,
        root: &Path,
    ) -> Option<(
        &WorkflowCatalogEntry,
        &SkillDefinition,
        &SkillResourceSnapshot,
    )> {
        let id = &entry.id;
        if self.roots.get(id)?.as_path() != root {
            return None;
        }
        let old_entry = self
            .catalog
            .entries
            .iter()
            .find(|old| old.id == *id && old.source == entry.source)?;
        Some((
            old_entry,
            self.definitions.get(id)?,
            self.resources.get(id)?,
        ))
    }
}

fn definition_bytes(definition: Option<&SkillDefinition>) -> usize {
    definition
        .and_then(|definition| serde_json::to_vec(definition).ok())
        .map(|bytes| bytes.len())
        .unwrap_or(0)
}

async fn snapshot_skill_resources(
    roots: &mut HashMap<SkillId, PathBuf>,
    definitions: &mut HashMap<SkillId, SkillDefinition>,
    catalog_entries: &mut [WorkflowCatalogEntry],
    previous: PreviousCatalog<'_>,
    limits: SkillSnapshotLimits,
    captures: &HashMap<SkillId, Arc<CapturedSkill>>,
    source_pool: &Arc<SourcePool>,
    authored_headers: &storage::AuthoredHeaders,
    reusable_roots: &HashSet<PathBuf>,
) -> SkillResult<(HashMap<SkillId, SkillResourceSnapshot>, HashSet<SkillId>)> {
    let mut snapshots = HashMap::with_capacity(roots.len());
    let mut legacy_resource_fallbacks = HashSet::new();
    let mut publication_bytes = 0usize;
    let mut publication_resource_count = 0usize;
    for entry in catalog_entries {
        let skill_id = entry.id.clone();
        let Some(root) = roots.get(&skill_id) else {
            continue;
        };
        let unchanged = reusable_roots
            .contains(root)
            .then(|| previous.bundle(entry, root))
            .flatten()
            .filter(|(old, _, _)| old.status == WorkflowStatus::Valid)
            .zip(captures.get(&skill_id));
        let captured = if let Some(((_, definition, resources), capture)) = unchanged {
            let bytes = definition_bytes(Some(definition))
                .saturating_add(capture.main_bytes)
                .saturating_add(resources.values().map(|v| v.len()).sum());
            Some(Ok((resources.clone(), bytes)))
        } else if entry.status == WorkflowStatus::Valid {
            let definition_size = definition_bytes(definitions.get(&skill_id));
            #[cfg(unix)]
            let linked = if let Some(capture) = captures
                .get(&skill_id)
                .filter(|capture| capture.binding.is_linked())
            {
                let capture = capture.clone();
                let pool = source_pool.clone();
                Some(
                    tokio::task::spawn_blocking(move || -> SkillResult<_> {
                        let fixed = definition_size.saturating_add(capture.main_bytes);
                        if fixed > limits.max_skill_bytes {
                            return Err(SkillError::Storage(
                                "linked Skill exceeds per-skill limit".into(),
                            ));
                        }
                        let resources = capture.binding.linked_resources(
                            &pool,
                            MAX_WORKFLOW_RESOURCES_PER_SKILL,
                            MAX_WORKFLOW_RESOURCE_PATH_BYTES,
                            limits.max_file_bytes,
                            limits.max_skill_bytes.saturating_sub(fixed),
                        )?;
                        let bytes = fixed.saturating_add(resources.values().map(|v| v.len()).sum());
                        Ok((Arc::new(resources), bytes))
                    })
                    .await
                    .map_err(|error| SkillError::Storage(error.to_string()))?,
                )
            } else {
                None
            };
            #[cfg(not(unix))]
            let linked = {
                let _ = source_pool;
                None
            };
            Some(match linked {
                Some(result) => result,
                None => {
                    snapshot_bundle_resources(
                        root,
                        definition_size,
                        limits,
                        captures.get(&skill_id).map(Arc::as_ref),
                        authored_headers.get(root),
                    )
                    .await
                }
            })
        } else {
            None
        };
        let (resources, skill_bytes) = match captured {
            Some(Ok(snapshot)) => snapshot,
            Some(Err(SkillError::Io(error)))
                if SourceBudgetExhausted::from_io(&error).is_some() =>
            {
                return Err(error.into());
            }
            rejected => {
                if captures
                    .get(&skill_id)
                    .is_some_and(|capture| capture.binding.is_linked())
                {
                    roots.remove(&skill_id);
                    definitions.remove(&skill_id);
                    entry.status = WorkflowStatus::Invalid;
                    entry.last_error = Some("Linked Skill resources could not be captured".into());
                    continue;
                }
                // An invalid winner still shadows lower-priority sources. Only
                // the same source's complete last-known-good bundle may be reused.
                let old_bundle = previous.bundle(entry, root);
                if let Some(Err(error)) = rejected {
                    if let Some((old_entry, definition, _)) = old_bundle {
                        // Preserve legacy admission only when the last publication
                        // could already admit this exact bundle.
                        if old_entry.status == WorkflowStatus::Valid
                            || previous.legacy_resource_fallbacks.contains(&skill_id)
                        {
                            legacy_resource_fallbacks.insert(skill_id.clone());
                        }
                        let shadowed = std::mem::take(&mut entry.shadowed_candidates);
                        *entry = old_entry.clone();
                        entry.shadowed_candidates = shadowed;
                        definitions.insert(skill_id.clone(), definition.clone());
                    }
                    entry.status = WorkflowStatus::Invalid;
                    entry.last_error = Some(error.to_string());
                }
                let Some((_, definition, resources)) = old_bundle else {
                    roots.remove(&skill_id);
                    definitions.remove(&skill_id);
                    continue;
                };
                let bytes = definition_bytes(Some(definition))
                    .saturating_add(resources.values().map(|bytes| bytes.len()).sum());
                (resources.clone(), bytes)
            }
        };
        publication_bytes = publication_bytes.saturating_add(skill_bytes);
        if publication_bytes > limits.max_publication_bytes {
            return Err(SkillError::Storage(format!(
                "workflow catalog publication exceeds limit ({publication_bytes} > {} bytes)",
                limits.max_publication_bytes
            )));
        }
        publication_resource_count = publication_resource_count.saturating_add(resources.len());
        if publication_resource_count > MAX_WORKFLOW_RESOURCES_PER_PUBLICATION {
            return Err(SkillError::Storage(format!(
                "workflow catalog resource count exceeds limit ({publication_resource_count} > {MAX_WORKFLOW_RESOURCES_PER_PUBLICATION})"
            )));
        }
        snapshots.insert(skill_id, resources);
    }
    Ok((snapshots, legacy_resource_fallbacks))
}

async fn snapshot_bundle_resources(
    root: &Path,
    definition_bytes: usize,
    limits: SkillSnapshotLimits,
    capture: Option<&CapturedSkill>,
    authored_header: Option<&std::fs::Metadata>,
) -> SkillResult<(SkillResourceSnapshot, usize)> {
    let skill_markdown_bytes = tokio::fs::metadata(root.join("SKILL.md"))
        .await
        .map(|metadata| metadata.len() as usize)
        .unwrap_or(0);
    if skill_markdown_bytes > limits.max_file_bytes {
        return Err(SkillError::Storage(format!(
            "SKILL.md exceeds per-file limit ({skill_markdown_bytes} > {} bytes)",
            limits.max_file_bytes
        )));
    }
    let paths = crate::resource_helpers::list_skill_resource_paths_async(
        root,
        MAX_WORKFLOW_RESOURCES_PER_SKILL,
        MAX_WORKFLOW_RESOURCE_PATH_BYTES,
    )
    .await?;
    let mut resources = HashMap::with_capacity(paths.len());
    let mut resource_bytes = 0usize;
    for relative_path in paths {
        if let Some(bytes) = capture.and_then(|capture| capture.policies.get(&relative_path)) {
            resource_bytes = resource_bytes.saturating_add(bytes.len());
            resources.insert(relative_path, bytes.clone());
            continue;
        }
        let bytes = read_skill_file_bounded(
            &root.join(&relative_path),
            "resource",
            limits.max_file_bytes,
        )
        .await?;
        resource_bytes = resource_bytes.saturating_add(bytes.len());
        let projected_skill_bytes = definition_bytes
            .saturating_add(skill_markdown_bytes)
            .saturating_add(resource_bytes);
        if projected_skill_bytes > limits.max_skill_bytes {
            return Err(SkillError::Storage(format!(
                "snapshot exceeds per-skill limit ({projected_skill_bytes} > {} bytes)",
                limits.max_skill_bytes
            )));
        }
        resources.insert(relative_path, std::sync::Arc::new(bytes));
    }
    let skill_bytes = definition_bytes
        .saturating_add(skill_markdown_bytes)
        .saturating_add(resource_bytes);
    if skill_bytes > limits.max_skill_bytes {
        return Err(SkillError::Storage(format!(
            "snapshot exceeds per-skill limit ({skill_bytes} > {} bytes)",
            limits.max_skill_bytes
        )));
    }
    // A directory exchange during discovery can leave an old header and new
    // resources. Route that bundle through the same isolated fallback as a bad resource.
    if let Some(header) = authored_header {
        storage::verify_authored_header(root, header).await?;
    }
    Ok((Arc::new(resources), skill_bytes))
}

fn skill_metadata_flag(skill: &SkillDefinition, name: &str) -> bool {
    skill.metadata.as_ref().is_some_and(|metadata| {
        metadata.get(name).and_then(serde_json::Value::as_bool) == Some(true)
    })
}

fn loaded_record_is_workflow(record: &LoadedSkillRecord, captures: &CapturedSources) -> bool {
    if captures
        .get(&CandidateKey::for_record(record))
        .is_some_and(|capture| capture.binding.is_linked())
    {
        // This source can never enter the ambient legacy Workflow reader,
        // regardless of metadata supplied in its authored frontmatter.
        return false;
    }
    // Explicit user-requested migration materializes a real Skill. The
    // read-only source adapter remains a separate Workflow with the same ID.
    if skill_metadata_flag(&record.skill, "legacy_migration") {
        return false;
    }
    if skill_metadata_flag(&record.skill, "legacy_adapter")
        || skill_metadata_flag(&record.skill, "legacy_import")
    {
        return true;
    }
    if let Some(captured) = captures.get(&CandidateKey::for_record(record)) {
        return captured.metadata.kind == WorkflowKind::Orchestration;
    }
    // Uncaptured non-legacy records use the explicit workflow.yaml path or were
    // confirmed as Orchestration by the legacy loader after capture failed.
    // This compatibility partition cannot grant ordinary source authority.
    true
}

async fn failed_record_is_workflow(
    record: &FailedSkillRecord,
    previous_workflow_roots: &HashMap<SkillId, PathBuf>,
) -> bool {
    if record
        .skill_root
        .extension()
        .and_then(|value| value.to_str())
        == Some("md")
        || tokio::fs::try_exists(record.skill_root.join("workflow.yaml"))
            .await
            .unwrap_or(false)
    {
        return true;
    }
    record
        .skill_id
        .as_ref()
        .is_some_and(|id| previous_workflow_roots.get(id) == Some(&record.skill_root))
}

fn preserve_catalog_entry_revisions(
    entries: &mut [WorkflowCatalogEntry],
    previous_catalog: &WorkflowCatalogSnapshot,
    definition_changed: &HashSet<String>,
) {
    for entry in entries {
        let Some(previous) = previous_catalog
            .entries
            .iter()
            .find(|previous| previous.id == entry.id)
        else {
            continue;
        };
        let mut comparable = entry.clone();
        comparable.revision = previous.revision;
        if !definition_changed.contains(&entry.id) && comparable == *previous {
            entry.revision = previous.revision;
        }
    }
}

/// Persistent storage for skills with in-memory caching.
///
/// Manages a collection of skills loaded from Markdown files on disk.
/// Uses a `RwLock<HashMap>` for thread-safe concurrent access.
///
/// # Thread Safety
///
/// All operations use async/await with `RwLock` to allow multiple readers
/// or a single writer, ensuring safe concurrent access from multiple tasks.
///
/// # Example
///
/// ```rust,ignore
/// let store = SkillStore::new(SkillStoreConfig::default());
/// store.initialize().await?;
///
/// // Get a specific skill
/// let skill = store.get_skill("my-skill").await?;
/// println!("Skill: {}", skill.name);
/// ```
type ProjectWorkspaceStoreKey = (String, PathBuf, Option<PathBuf>);
type SharedSkillStore = std::sync::Arc<SkillStore>;
type SharedScopedSkillStores = Arc<RwLock<ScopedSkillStores>>;

#[derive(Clone, Copy)]
enum CachePressure {
    Slots,
    PublicationBytes,
}

#[derive(Default)]
struct ScopedSkillStores {
    modes: HashMap<String, SharedSkillStore>,
    workspaces: HashMap<PathBuf, SharedSkillStore>,
    projects: HashMap<ProjectWorkspaceStoreKey, SharedSkillStore>,
}

impl ScopedSkillStores {
    fn is_empty(&self) -> bool {
        self.modes.is_empty() && self.workspaces.is_empty() && self.projects.is_empty()
    }

    fn reclaim_one(&mut self, pressure: CachePressure) -> bool {
        reclaim_idle_store(&mut self.modes, pressure)
            || reclaim_idle_store(&mut self.workspaces, pressure)
            || reclaim_idle_store(&mut self.projects, pressure)
    }
}

/// Keep aliases of a store together. The cache write guard excludes normal
/// lookups and owned pin/child guards keep their state fixed through retirement.
fn reclaim_idle_store<K: Eq + Hash>(
    stores: &mut HashMap<K, SharedSkillStore>,
    pressure: CachePressure,
) -> bool {
    let mut aliases = BTreeMap::<_, usize>::new();
    for store in stores.values() {
        *aliases.entry(store.store_token).or_default() += 1;
    }
    for (token, alias_count) in aliases {
        let store = stores
            .values()
            .find(|store| store.store_token == token)
            .expect("cached scope must have a key");
        let pins = if Arc::strong_count(store) == alias_count {
            store.pinned_activations.clone().try_read_owned().ok()
        } else {
            None
        };
        let parent_is_idle = pins.as_ref().is_some_and(|pins| pins.by_id.is_empty());
        // Children of a protected store cannot free a slot in this cache.
        // Their independent publications can still return shared bytes.
        if !parent_is_idle && matches!(pressure, CachePressure::Slots) {
            continue;
        }
        let Ok(mut children) = store.scoped_stores.clone().try_write_owned() else {
            continue;
        };
        if children.reclaim_one(pressure) {
            return true;
        }
        // A descendant can be retained by a session or a caller even when
        // its parent has no references outside the cache.
        if !parent_is_idle || !children.is_empty() {
            continue;
        }

        let mut entries = stores.extract_if(|_, store| store.store_token == token);
        let (key, store) = entries.next().expect("cached scope must have a key");
        let keys = std::iter::once(key)
            .chain(entries.map(|(key, _)| key))
            .collect::<Vec<_>>();
        match Arc::try_unwrap(store) {
            Ok(store) => {
                drop(store);
                return true;
            }
            // A watcher can upgrade its weak reference after the initial
            // count check. Retain the same instance when that happens.
            Err(store) => stores.extend(keys.into_iter().map(|key| (key, store.clone()))),
        }
    }
    false
}

const SKILL_WATCH_CHANNEL_CAPACITY: usize = 256;
const SKILL_WATCH_QUIET_PERIOD: std::time::Duration = std::time::Duration::from_millis(120);
const SKILL_WATCH_MAX_BATCH: std::time::Duration = std::time::Duration::from_secs(1);
const SKILL_WATCH_MAX_RETRY_DELAY: std::time::Duration = std::time::Duration::from_secs(5);

/// Access events (and access-time metadata updates) cannot change a catalog.
/// Reject them in the native callback so a Linux reload's own file reads do
/// not refill the queue and trigger an unbounded reload feedback loop.
fn watcher_event_can_change_catalog(event: &notify::Event) -> bool {
    !matches!(
        event.kind,
        notify::EventKind::Access(_)
            | notify::EventKind::Modify(notify::event::ModifyKind::Metadata(
                notify::event::MetadataKind::AccessTime
            ))
    )
}

#[derive(Debug, Default)]
struct SkillWatcherCounters {
    received_events: AtomicU64,
    rejected_events: AtomicU64,
    coalesced_events: AtomicU64,
    overflowed_events: AtomicU64,
    reloads: AtomicU64,
    reload_failures: AtomicU64,
    registration_canonicalizations: AtomicU64,
    watch_rebinds: AtomicU64,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SkillWatcherActivity {
    pub received_events: u64,
    pub rejected_events: u64,
    pub coalesced_events: u64,
    pub overflowed_events: u64,
    pub reloads: u64,
    pub reload_failures: u64,
    pub registration_canonicalizations: u64,
    pub watch_rebinds: u64,
}

#[cfg(test)]
#[derive(Debug, Clone)]
struct ProcessedWatcherBatch {
    paths: Vec<PathBuf>,
    relevant: bool,
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SkillWatcherTestPhase {
    NotStarted,
    Starting,
    Reconciling,
    Ready,
    Failed,
    Stopped,
}

#[cfg(test)]
#[derive(Debug, Clone)]
struct SkillWatcherTestState {
    phase: SkillWatcherTestPhase,
    registrations: Vec<(PathBuf, notify::RecursiveMode)>,
    failure: Option<String>,
}

#[cfg(test)]
type CatalogWatchRegistrationHook = Box<dyn FnOnce() -> notify::Result<()> + Send>;

#[cfg(test)]
impl Default for SkillWatcherTestState {
    fn default() -> Self {
        Self {
            phase: SkillWatcherTestPhase::NotStarted,
            registrations: Vec::new(),
            failure: None,
        }
    }
}

#[cfg(test)]
fn publish_watcher_test_state(
    sender: &tokio::sync::watch::Sender<SkillWatcherTestState>,
    phase: SkillWatcherTestPhase,
    registered: &HashMap<PathBuf, notify::RecursiveMode>,
    failure: Option<String>,
) {
    let mut registrations: Vec<_> = registered
        .iter()
        .map(|(path, mode)| (path.clone(), *mode))
        .collect();
    registrations.sort_by(|(left, _), (right, _)| left.cmp(right));
    sender.send_replace(SkillWatcherTestState {
        phase,
        registrations,
        failure,
    });
}

impl SkillWatcherCounters {
    fn snapshot(&self) -> SkillWatcherActivity {
        SkillWatcherActivity {
            received_events: self.received_events.load(Ordering::Relaxed),
            rejected_events: self.rejected_events.load(Ordering::Relaxed),
            coalesced_events: self.coalesced_events.load(Ordering::Relaxed),
            overflowed_events: self.overflowed_events.load(Ordering::Relaxed),
            reloads: self.reloads.load(Ordering::Relaxed),
            reload_failures: self.reload_failures.load(Ordering::Relaxed),
            registration_canonicalizations: self
                .registration_canonicalizations
                .load(Ordering::Relaxed),
            watch_rebinds: self.watch_rebinds.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Clone)]
struct CatalogWatchPlan {
    /// Actual catalog roots. Existing roots are watched recursively; missing
    /// roots are discovered through a shallow nearest-existing ancestor.
    catalog_roots: Vec<PathBuf>,
    /// Structural containers whose creation makes a missing catalog root
    /// reachable (for example `<workspace>/.bamboo`). Exact-match only.
    container_paths: Vec<PathBuf>,
}

impl CatalogWatchPlan {
    fn is_relevant(&self, path: &Path) -> bool {
        self.catalog_roots
            .iter()
            .any(|root| path == root || path.starts_with(root))
            || self
                .container_paths
                .iter()
                .any(|container| path == container)
    }
}

fn lexical_normalize_path(path: &Path) -> PathBuf {
    use std::path::Component;

    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if !normalized.pop() && !path.is_absolute() {
                    normalized.push(component.as_os_str());
                }
            }
            Component::Prefix(_) | Component::RootDir | Component::Normal(_) => {
                normalized.push(component.as_os_str());
            }
        }
    }
    normalized
}

fn nearest_existing_directory(path: &Path) -> Option<PathBuf> {
    let mut candidate = Some(path);
    while let Some(current) = candidate {
        if current.is_dir() {
            return Some(current.to_path_buf());
        }
        candidate = current.parent();
    }
    None
}

fn desired_catalog_watch_registrations(
    plan: &CatalogWatchPlan,
) -> BTreeMap<PathBuf, notify::RecursiveMode> {
    fn insert(
        registrations: &mut BTreeMap<PathBuf, notify::RecursiveMode>,
        path: PathBuf,
        mode: notify::RecursiveMode,
    ) {
        registrations
            .entry(path)
            .and_modify(|existing| {
                if matches!(mode, notify::RecursiveMode::Recursive) {
                    *existing = mode;
                }
            })
            .or_insert(mode);
    }

    let mut desired = BTreeMap::new();
    for root in &plan.catalog_roots {
        if root.is_dir() {
            insert(&mut desired, root.clone(), notify::RecursiveMode::Recursive);
        }
        if let Some(parent) = root.parent().and_then(nearest_existing_directory) {
            insert(&mut desired, parent, notify::RecursiveMode::NonRecursive);
        }
    }
    for container in &plan.container_paths {
        if container.is_dir() {
            insert(
                &mut desired,
                container.clone(),
                notify::RecursiveMode::NonRecursive,
            );
        }
        if let Some(parent) = container.parent().and_then(nearest_existing_directory) {
            insert(&mut desired, parent, notify::RecursiveMode::NonRecursive);
        }
    }
    desired
}

fn sync_catalog_watch_registrations<W: notify::Watcher>(
    watcher: &mut W,
    plan: &CatalogWatchPlan,
    registered: &mut HashMap<PathBuf, notify::RecursiveMode>,
    counters: &SkillWatcherCounters,
) -> bool {
    let desired = desired_catalog_watch_registrations(plan);
    let stale: Vec<_> = registered
        .iter()
        .filter(|(path, mode)| desired.get(*path) != Some(*mode))
        .map(|(path, _)| path.clone())
        .collect();
    let mut changed = !stale.is_empty();
    for path in stale {
        let _ = watcher.unwatch(&path);
        registered.remove(&path);
        counters.watch_rebinds.fetch_add(1, Ordering::Relaxed);
    }

    for (path, mode) in desired {
        if registered.get(&path) == Some(&mode) {
            continue;
        }
        match watcher.watch(&path, mode) {
            Ok(()) => {
                registered.insert(path.clone(), mode);
                changed = true;
                counters.watch_rebinds.fetch_add(1, Ordering::Relaxed);
                tracing::debug!(
                    watch_root = %path.display(),
                    recursive = matches!(mode, notify::RecursiveMode::Recursive),
                    "skill watcher registration bound"
                );
            }
            Err(error) => tracing::warn!(
                "Failed to watch skill catalog root {}: {error}",
                path.display()
            ),
        }
    }
    changed
}

pub struct SkillStore {
    store_token: u64,
    /// Serializes publication and observation of the correlated snapshot maps below.
    snapshot_publish_lock: Arc<RwLock<PublicationLease>>,
    /// In-memory cache of loaded skills, keyed by skill ID.
    skills: RwLock<HashMap<SkillId, SkillDefinition>>,
    /// Root directory of each loaded skill (keyed by skill ID).
    skill_roots: RwLock<HashMap<SkillId, PathBuf>>,
    /// Immutable bytes for every resource in the currently published generation.
    /// Activations retain these snapshots after a watcher publishes a newer bundle.
    skill_resources: RwLock<HashMap<SkillId, SkillResourceSnapshot>>,
    /// Policy metadata for prompt/explicit Skill activation only.
    skill_catalog: RwLock<SkillCatalogPublication>,
    /// Instruction source bindings and availability, committed with the catalog.
    instruction_sources: RwLock<InstructionSourcePublication>,
    #[cfg(test)]
    projection_hook: Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>,
    #[cfg(test)]
    source_snapshot_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Workflow definitions are published independently from Skills so equal
    /// IDs can coexist without either identity shadowing the other.
    workflow_definitions: RwLock<HashMap<SkillId, SkillDefinition>>,
    workflow_roots: RwLock<HashMap<SkillId, PathBuf>>,
    workflow_resources: RwLock<HashMap<SkillId, SkillResourceSnapshot>>,
    /// Public Workflow catalog (legacy adapters and orchestration bundles).
    catalog: RwLock<WorkflowCatalogPublication>,
    /// Session/activation-scoped immutable workflow generations. The cache is bounded,
    /// and normal runtime finalization explicitly removes completed activations.
    pinned_activations: Arc<RwLock<PinnedSkillActivations>>,
    watcher_started: AtomicBool,
    watcher_counters: Arc<SkillWatcherCounters>,
    watcher_lifetime: tokio::sync::watch::Sender<()>,
    #[cfg(test)]
    processed_watcher_batches: tokio::sync::broadcast::Sender<ProcessedWatcherBatch>,
    #[cfg(test)]
    watcher_test_state: tokio::sync::watch::Sender<SkillWatcherTestState>,
    #[cfg(test)]
    watcher_registration_hook: Mutex<Option<CatalogWatchRegistrationHook>>,
    catalog_events: tokio::sync::broadcast::Sender<WorkflowCatalogEvent>,
    reload_lock: tokio::sync::Mutex<()>,
    // Only management reads of opted-in stores use this gate. It holds no
    // source content, credentials, or authority to admit a linked Skill.
    linked_listing: tokio::sync::Mutex<Option<(tokio::time::Instant, bool)>>,
    refresh_cache: Mutex<Option<refresh::Publication>>,
    scoped_stores: SharedScopedSkillStores,
    root_scoped_stores: Option<Weak<RwLock<ScopedSkillStores>>>,
    retained_budget: Arc<RetainedResourceBudget>,
    snapshot_limits: SkillSnapshotLimits,
    project_home_dir: Option<PathBuf>,
    workspace_overlay_dir: Option<PathBuf>,

    /// Configuration specifying the skills directory path.
    config: SkillStoreConfig,
}

impl SkillStore {
    #[cfg(feature = "test-utils")]
    pub(crate) fn set_snapshot_budget_for_test(&mut self, bytes: usize) {
        self.snapshot_limits.max_retained_bytes = bytes;
    }

    fn normalize_mode(raw_mode: Option<&str>) -> Option<String> {
        let raw = raw_mode?.trim();
        if raw.is_empty() {
            return None;
        }

        let normalized = raw.to_ascii_lowercase();
        if !normalized.chars().all(|character| {
            character.is_ascii_lowercase() || character.is_ascii_digit() || character == '-'
        }) {
            tracing::warn!(
                "Ignoring invalid skill mode '{}' (allowed: lowercase letters, digits, hyphen)",
                raw
            );
            return None;
        }

        Some(normalized)
    }

    fn effective_mode(&self, mode_override: Option<&str>) -> Option<String> {
        Self::normalize_mode(mode_override)
            .or_else(|| Self::normalize_mode(self.config.active_mode.as_deref()))
    }

    fn sibling_skills_mode_dir(base_skills_dir: &Path, mode: &str) -> PathBuf {
        let parent = base_skills_dir
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));
        parent.join(format!("skills-{mode}"))
    }

    fn project_home_skills_dir(project_home: &Path) -> PathBuf {
        project_home.join("skills")
    }

    fn project_home_skills_mode_dir(project_home: &Path, mode: &str) -> PathBuf {
        project_home.join(format!("skills-{mode}"))
    }

    fn workspace_skills_dir(workspace: &Path) -> PathBuf {
        workspace.join(".bamboo").join("skills")
    }

    fn workspace_skills_mode_dir(workspace: &Path, mode: &str) -> PathBuf {
        workspace.join(".bamboo").join(format!("skills-{mode}"))
    }

    /// Embedded bundles live outside the user-editable global skills directory.
    ///
    /// Keeping the version in the directory name lets Bamboo replace its own
    /// read-only materialization without mistaking a user clone with the same
    /// id for a builtin.
    fn builtin_skills_dir(base_skills_dir: &Path) -> PathBuf {
        base_skills_dir
            .parent()
            .map(|parent| parent.join("skills-builtin-v1"))
            .unwrap_or_else(|| PathBuf::from("skills-builtin-v1"))
    }

    /// Root directory under which installed plugins live, derived as a
    /// sibling of `skills_dir` (same pattern as [`Self::sibling_skills_mode_dir`]),
    /// so tests that point `skills_dir` at a tempdir automatically get an
    /// isolated `<tempdir>/plugins` instead of accidentally globbing the
    /// real `~/.bamboo/plugins` on whatever machine runs the test. In
    /// production `skills_dir` is `${BAMBOO_DATA_DIR}/skills`, so this
    /// resolves to the same place as `bamboo_config::paths::plugins_dir()`
    /// (`${BAMBOO_DATA_DIR}/plugins`).
    fn plugins_root_dir(base_skills_dir: &Path) -> PathBuf {
        let parent = base_skills_dir
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));
        parent.join("plugins")
    }

    fn discovery_dirs_for_mode(&self, mode_override: Option<&str>) -> Vec<SkillDiscoveryDir> {
        let mut dirs = vec![SkillDiscoveryDir {
            dir: Self::builtin_skills_dir(&self.config.skills_dir),
            source: SkillDirectorySource::Builtin,
            mode: None,
        }];
        let active_mode = self.effective_mode(mode_override);

        // Enable the conventional user-level source for the production store.
        // Custom/test stores remain hermetic instead of reading the developer's
        // real home directory unexpectedly.
        if self.config.skills_dir == bamboo_config::paths::bamboo_dir().join("skills") {
            if let Some(dir) = bamboo_config::paths::agents_skills_dir() {
                dirs.push(SkillDiscoveryDir {
                    dir,
                    source: SkillDirectorySource::Agents,
                    mode: None,
                });
            }
        }

        dirs.push(SkillDiscoveryDir {
            dir: self.config.skills_dir.clone(),
            source: SkillDirectorySource::Global,
            mode: None,
        });
        if let Some(mode) = active_mode.as_ref() {
            dirs.push(SkillDiscoveryDir {
                dir: Self::sibling_skills_mode_dir(&self.config.skills_dir, mode),
                source: SkillDirectorySource::Global,
                mode: Some(mode.clone()),
            });
        }

        if let Some(project_home) = self.project_home_dir.as_ref() {
            dirs.push(SkillDiscoveryDir {
                dir: Self::project_home_skills_dir(project_home),
                source: SkillDirectorySource::Project,
                mode: None,
            });
            if let Some(mode) = active_mode.as_ref() {
                dirs.push(SkillDiscoveryDir {
                    dir: Self::project_home_skills_mode_dir(project_home, mode),
                    source: SkillDirectorySource::Project,
                    mode: Some(mode.clone()),
                });
            }
        }
        if let Some(workspace) = self.workspace_overlay_dir.as_ref() {
            dirs.push(SkillDiscoveryDir {
                dir: Self::workspace_skills_dir(workspace),
                source: SkillDirectorySource::Workspace,
                mode: None,
            });
            if let Some(mode) = active_mode.as_ref() {
                dirs.push(SkillDiscoveryDir {
                    dir: Self::workspace_skills_mode_dir(workspace, mode),
                    source: SkillDirectorySource::Workspace,
                    mode: Some(mode.clone()),
                });
            }
        }

        dirs
    }

    async fn resolve_skills_maps_for_mode(
        &self,
        mode_override: Option<&str>,
    ) -> SkillResult<(HashMap<SkillId, SkillDefinition>, HashMap<SkillId, PathBuf>)> {
        let mode_store = self.skill_store_for_mode(mode_override).await?;
        let store = mode_store.as_deref().unwrap_or(self);
        store.refresh_current().await?;
        let _snapshot_guard = store.snapshot_publish_lock.read().await;
        let skills = store.skills.read().await.clone();
        let roots = store.skill_roots.read().await.clone();
        Ok((skills, roots))
    }

    /// Precedence rank: higher wins when two discovery dirs provide the same
    /// skill id. `~/.agents` augments Bamboo without shadowing Bamboo-owned
    /// global/project definitions; plugin skills remain the lowest tier.
    /// an installed plugin can never silently shadow a user's own global or
    /// project skill of the same id; within the same source tier, a
    /// mode-specific candidate still overrides a generic one (unchanged from
    /// the pre-plugin behavior).
    fn source_rank(source: SkillDirectorySource) -> u8 {
        match source {
            SkillDirectorySource::Builtin => 0,
            SkillDirectorySource::Plugin => 1,
            SkillDirectorySource::Agents => 2,
            SkillDirectorySource::Global => 3,
            SkillDirectorySource::Project => 4,
            SkillDirectorySource::Workspace => 5,
        }
    }

    /// Create a new skill store with the given configuration.
    ///
    /// The store is created empty and must be initialized using [`initialize`](Self::initialize)
    /// before it can be used.
    ///
    /// # Arguments
    ///
    /// * `config` - Configuration specifying the skills directory path.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// use bamboo_agent::skill::{SkillStore, SkillStoreConfig};
    /// use std::path::PathBuf;
    ///
    /// let config = SkillStoreConfig {
    ///     skills_dir: PathBuf::from("./skills"),
    ///     ..Default::default()
    /// };
    /// let store = SkillStore::new(config);
    /// ```
    pub fn new(config: SkillStoreConfig) -> Self {
        Self::new_with_shared_snapshot_state(
            config,
            Arc::new(RetainedResourceBudget::default()),
            SkillSnapshotLimits::default(),
        )
    }

    pub(crate) fn with_linked_library_root(
        config: SkillStoreConfig,
        root: &Path,
    ) -> std::io::Result<Self> {
        let mut budget = RetainedResourceBudget::default();
        budget.linked_library_root = Some(Arc::new(budget.sources.approve_linked_library(root)?));
        Ok(Self::new_with_shared_snapshot_state(
            config,
            Arc::new(budget),
            SkillSnapshotLimits::default(),
        ))
    }

    pub fn linked_bundles_enabled(&self) -> bool {
        self.retained_budget.linked_library_root.is_some()
    }

    /// Link installation is available only while the same approved directory still exists.
    pub fn linked_library_available(&self) -> bool {
        self.retained_budget
            .linked_library_root
            .as_ref()
            .is_some_and(|root| root.is_current(&self.retained_budget.sources))
    }

    fn new_with_shared_snapshot_state(
        config: SkillStoreConfig,
        retained_budget: Arc<RetainedResourceBudget>,
        snapshot_limits: SkillSnapshotLimits,
    ) -> Self {
        let workspace_overlay_dir = config.project_dir.clone();
        Self::new_with_resource_scope(
            config,
            retained_budget,
            snapshot_limits,
            None,
            workspace_overlay_dir,
        )
    }

    fn new_with_resource_scope(
        config: SkillStoreConfig,
        retained_budget: Arc<RetainedResourceBudget>,
        snapshot_limits: SkillSnapshotLimits,
        project_home_dir: Option<PathBuf>,
        workspace_overlay_dir: Option<PathBuf>,
    ) -> Self {
        let (catalog_events, _) = tokio::sync::broadcast::channel(128);
        let (watcher_lifetime, _) = tokio::sync::watch::channel(());
        #[cfg(test)]
        let (processed_watcher_batches, _) = tokio::sync::broadcast::channel(128);
        #[cfg(test)]
        let (watcher_test_state, _) = tokio::sync::watch::channel(SkillWatcherTestState::default());
        let store_token = NEXT_SKILL_STORE_TOKEN.fetch_add(1, Ordering::Relaxed);
        Self {
            store_token,
            snapshot_publish_lock: Arc::new(RwLock::new(PublicationLease {
                budget: retained_budget.clone(),
                store_token,
            })),
            skills: RwLock::new(HashMap::new()),
            skill_roots: RwLock::new(HashMap::new()),
            skill_resources: RwLock::new(HashMap::new()),
            skill_catalog: RwLock::new(SkillCatalogPublication::default()),
            instruction_sources: RwLock::new(InstructionSourcePublication::default()),
            #[cfg(test)]
            projection_hook: Arc::new(Mutex::new(None)),
            #[cfg(test)]
            source_snapshot_hook: Mutex::new(None),
            workflow_definitions: RwLock::new(HashMap::new()),
            workflow_roots: RwLock::new(HashMap::new()),
            workflow_resources: RwLock::new(HashMap::new()),
            catalog: RwLock::new(WorkflowCatalogPublication::default()),
            pinned_activations: Arc::default(),
            watcher_started: AtomicBool::new(false),
            watcher_counters: Arc::new(SkillWatcherCounters::default()),
            watcher_lifetime,
            #[cfg(test)]
            processed_watcher_batches,
            #[cfg(test)]
            watcher_test_state,
            #[cfg(test)]
            watcher_registration_hook: Mutex::new(None),
            catalog_events,
            reload_lock: tokio::sync::Mutex::new(()),
            linked_listing: tokio::sync::Mutex::new(None),
            refresh_cache: Mutex::default(),
            scoped_stores: Arc::default(),
            root_scoped_stores: None,
            retained_budget,
            snapshot_limits,
            project_home_dir,
            workspace_overlay_dir,
            config,
        }
    }

    #[cfg(test)]
    pub(crate) fn new_with_snapshot_limits(
        config: SkillStoreConfig,
        snapshot_limits: SkillSnapshotLimits,
    ) -> Self {
        Self::new_with_shared_snapshot_state(
            config,
            Arc::new(RetainedResourceBudget::default()),
            snapshot_limits,
        )
    }

    /// Initialize the store, loading skills from disk.
    ///
    /// This method performs the following steps:
    /// 1. Creates the skills directory if it doesn't exist.
    /// 2. Syncs built-in skill bundles from compile-time embedded files (overwrites built-ins).
    /// 3. Reloads all skills into memory after synchronization.
    ///
    /// # Returns
    ///
    /// `Ok(())` on successful initialization.
    ///
    /// # Errors
    ///
    /// Returns `SkillError` if:
    /// - The skills directory cannot be created.
    /// - Skill files cannot be read or parsed.
    /// - Built-in skills cannot be written.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// let store = SkillStore::new(SkillStoreConfig::default());
    /// store.initialize().await.expect("Failed to initialize");
    /// ```
    pub async fn initialize(&self) -> SkillResult<()> {
        info!("Initializing skill store...");
        ensure_skills_dir(&self.config.skills_dir).await?;
        self.create_builtin_skills().await?;
        self.migrate_before_reload().await;
        self.load().await?;

        info!("Skill store initialized");
        Ok(())
    }

    /// Load skills from disk into the in-memory cache.
    ///
    /// Scans the skills directory for all `SKILL.md` files, parses them,
    /// and loads them into the internal HashMap cache.
    ///
    /// # Returns
    ///
    /// The number of skills successfully loaded.
    ///
    /// # Errors
    ///
    /// Returns `SkillError` if the skills directory cannot be read.
    async fn load(&self) -> SkillResult<usize> {
        let _reload_guard = self.reload_lock.lock().await;
        self.load_locked(None).await
    }

    fn input_roots(&self) -> BTreeMap<PathBuf, refresh::InputKind> {
        use refresh::InputKind;
        let mut roots = self
            .discovery_dirs_for_mode(None)
            .into_iter()
            .map(|s| (s.dir, InputKind::Skills))
            .collect::<BTreeMap<_, _>>();
        roots.insert(
            Self::plugins_root_dir(&self.config.skills_dir),
            InputKind::Plugins,
        );
        if let Some(root) = &self.retained_budget.linked_library_root {
            roots.insert(root.path().to_path_buf(), InputKind::Tree);
        }
        if let Some(parent) = self.config.skills_dir.parent() {
            roots.insert(parent.join("workflows"), InputKind::Tree);
        }
        if let Some(workspace) = &self.workspace_overlay_dir {
            roots.insert(workspace.join(".bamboo/workflows"), InputKind::Tree);
        }
        roots
    }

    async fn load_locked(&self, scope_owner: Option<&SkillStore>) -> SkillResult<usize> {
        self.load_observed(scope_owner, false, false).await
    }

    // All callers hold reload_lock, including concurrent readers arriving during a refresh.
    async fn load_observed(
        &self,
        scope_owner: Option<&SkillStore>,
        conditional: bool,
        migrate: bool,
    ) -> SkillResult<usize> {
        let conditional = conditional && !self.linked_bundles_enabled();
        let previous = self
            .refresh_cache
            .lock()
            .expect("skill refresh cache")
            .take();
        if let Some(old) = &previous {
            if conditional
                && old.migrated
                && old.observed.roots_match(&self.input_roots())
                && old.observed.verify().await
            {
                let count = old.count;
                *self.refresh_cache.lock().expect("skill refresh cache") = previous;
                tracing::debug!(target: "bamboo.request_preparation", phase="skills_unchanged", "reused current skill publication");
                return Ok(count);
            }
        }
        if migrate {
            self.migrate_before_reload().await;
        }
        let observed = if self.linked_bundles_enabled() {
            None
        } else {
            refresh::Observation::start(self.input_roots()).await
        };
        let mut reuse = refresh::Reusable::new();
        if conditional {
            if let Some((old, current)) = previous.as_ref().zip(observed.as_ref()) {
                let definitions = self.skills.read().await;
                for (key, (id, capture)) in &old.winners {
                    if let Some(record) =
                        key.reusable_record(&definitions, id, &old.observed.inputs, &current.inputs)
                    {
                        reuse.insert(key.clone(), (record, capture.clone()));
                    }
                }
            }
        }
        drop(previous);
        let mut winners = refresh::Winners::new();
        let mut result = self
            .prepare_publication(scope_owner, &reuse, observed.as_ref(), &mut winners)
            .await;
        if matches!(result, Ok(None)) {
            // A concurrent edit crossed the incremental build. Discard all provisional
            // data and use the original reader for this operation.
            reuse.clear();
            winners.clear();
            result = self
                .prepare_publication(scope_owner, &reuse, None, &mut winners)
                .await;
        }
        let result = result.map(|count| count.expect("unconditional skill publication"));
        if let (Ok(count), Some(observed)) = (&result, observed) {
            if observed.verify().await {
                *self.refresh_cache.lock().expect("skill refresh cache") =
                    Some(refresh::Publication {
                        observed,
                        migrated: migrate,
                        winners,
                        count: *count,
                    });
            }
        } else if let Err(error) = &result {
            let _guard = self.snapshot_publish_lock.write().await;
            let mut sources = self.instruction_sources.write().await;
            sources.available = false;
            // Keep old anchors through temporary-handle contention so an
            // unchanged, fully revalidated retry preserves its revision.
            // Release publisher-owned roots when retained capacity is needed.
            if !matches!(
                error,
                SkillError::Io(error)
                    if SourceBudgetExhausted::from_io(error)
                        == Some(SourceBudgetExhausted::TemporaryHandles)
            ) {
                sources.bindings.clear();
            }
        }
        self.retained_budget.sources.prune();
        result
    }

    async fn prepare_publication(
        &self,
        scope_owner: Option<&SkillStore>,
        reuse: &refresh::Reusable,
        observed: Option<&Arc<refresh::Observation>>,
        winners: &mut refresh::Winners,
    ) -> SkillResult<Option<usize>> {
        info!("Reloading skills from disk...");
        self.retained_budget.sources.prune();
        let dirs = self.discovery_dirs_for_mode(None);
        let mut dirs = dirs;
        let plugins_root = Self::plugins_root_dir(&self.config.skills_dir);
        dirs.extend(discover_plugin_skill_dirs(&plugins_root).await);
        let (mut report, captures, authored_headers) = storage::load_publication_records(
            &dirs,
            self.snapshot_limits.max_file_bytes,
            MAX_WORKFLOWS_PER_PUBLICATION,
            Some(self.retained_budget.sources.clone()),
            reuse,
        )
        .await?;
        #[cfg(unix)]
        let captures = {
            let mut captures = captures;
            if let Some(root) = &self.retained_budget.linked_library_root {
                storage::add_linked_library_records(
                    &self.config.skills_dir,
                    root,
                    &mut report,
                    &mut captures,
                    &self.retained_budget.sources,
                    self.snapshot_limits.max_file_bytes,
                    MAX_WORKFLOWS_PER_PUBLICATION,
                )
                .await?;
            }
            captures
        };
        let mut legacy_dirs =
            crate::legacy::discover_plugin_legacy_workflow_dirs(&plugins_root).await;
        if let Some(data_dir) = self.config.skills_dir.parent() {
            legacy_dirs.push(SkillDiscoveryDir {
                dir: data_dir.join("workflows"),
                source: SkillDirectorySource::Global,
                mode: None,
            });
        }
        if let Some(workspace) = self.workspace_overlay_dir.as_ref() {
            legacy_dirs.push(SkillDiscoveryDir {
                dir: workspace.join(".bamboo").join("workflows"),
                source: SkillDirectorySource::Workspace,
                mode: None,
            });
        }
        let used_candidates = report.loaded.len().saturating_add(report.failed.len());
        let remaining_candidates = MAX_WORKFLOWS_PER_PUBLICATION.saturating_sub(used_candidates);
        let legacy_report = crate::legacy::load_legacy_markdown_workflow_records(
            &legacy_dirs,
            self.snapshot_limits.max_file_bytes,
            remaining_candidates,
        )
        .await?;
        report.loaded.extend(legacy_report.loaded);
        report.failed.extend(legacy_report.failed);

        let (
            previous_skills,
            previous_roots,
            previous_resources,
            previous_skill_catalog,
            previous_sources,
            previous_workflows,
            previous_workflow_roots,
            previous_workflow_resources,
            previous_catalog,
        ) = {
            let _snapshot_guard = self.snapshot_publish_lock.read().await;
            (
                self.skills.read().await.clone(),
                self.skill_roots.read().await.clone(),
                self.skill_resources.read().await.clone(),
                self.skill_catalog.read().await.clone(),
                self.instruction_sources.read().await.clone(),
                self.workflow_definitions.read().await.clone(),
                self.workflow_roots.read().await.clone(),
                self.workflow_resources.read().await.clone(),
                self.catalog.read().await.snapshot.clone(),
            )
        };
        let mut skill_loaded = Vec::new();
        let mut workflow_loaded = Vec::new();
        for record in report.loaded {
            if loaded_record_is_workflow(&record, &captures) {
                workflow_loaded.push(record);
            } else {
                skill_loaded.push(record);
            }
        }
        let mut skill_failed = Vec::new();
        let mut workflow_failed = Vec::new();
        for record in report.failed {
            if failed_record_is_workflow(&record, &previous_workflow_roots).await {
                workflow_failed.push(record);
            } else {
                skill_failed.push(record);
            }
        }

        // A recreated scoped store cannot reissue an older selection's revision.
        let revision = self.retained_budget.next_publication_revision();
        let (mut resolved_skills, mut resolved_roots, mut skill_entries, winner_captures) = self
            .resolve_catalog(
                skill_loaded,
                skill_failed,
                &previous_skills,
                &previous_roots,
                &previous_skill_catalog.snapshot,
                revision,
                Some(&captures),
            )
            .await;
        for entry in &skill_entries {
            if entry.status != WorkflowStatus::Valid
                && previous_sources
                    .bindings
                    .get(&entry.id)
                    .is_some_and(SourceBinding::is_linked)
            {
                resolved_roots.remove(&entry.id);
                resolved_skills.remove(&entry.id);
            }
        }
        let (mut resolved_workflows, mut resolved_workflow_roots, mut workflow_entries, _) = self
            .resolve_catalog(
                workflow_loaded,
                workflow_failed,
                &previous_workflows,
                &previous_workflow_roots,
                &previous_catalog,
                revision,
                None,
            )
            .await;
        for entry in &mut workflow_entries {
            if !entry.legacy && entry.kind != WorkflowKind::Orchestration {
                // This partition contains only Workflow identities. A brand
                // new invalid workflow.yaml has no parsed metadata yet, but it
                // must remain catalog-visible as a degraded orchestration.
                entry.kind = WorkflowKind::Orchestration;
            }
        }
        #[cfg(test)]
        if let Some(hook) = self.source_snapshot_hook.lock().unwrap().take() {
            hook();
        }
        let reusable_roots: HashSet<_> = reuse
            .values()
            .filter(|(record, capture)| {
                winner_captures
                    .get(&record.skill.id)
                    .is_some_and(|winner| Arc::ptr_eq(winner, capture))
            })
            .map(|(record, _)| record.skill_root.clone())
            .collect();
        tracing::debug!(target: "bamboo.request_preparation", phase = "skills_refreshed", reused_bundles = reusable_roots.len(), discovered_bundles = captures.len(), "refreshed skill publication");
        let (mut resolved_resources, legacy_resource_fallbacks) = snapshot_skill_resources(
            &mut resolved_roots,
            &mut resolved_skills,
            &mut skill_entries,
            PreviousCatalog {
                roots: &previous_roots,
                definitions: &previous_skills,
                resources: &previous_resources,
                catalog: &previous_skill_catalog.snapshot,
                legacy_resource_fallbacks: &previous_skill_catalog.legacy_resource_fallbacks,
            },
            self.snapshot_limits,
            &winner_captures,
            &self.retained_budget.sources,
            &authored_headers,
            &reusable_roots,
        )
        .await?;
        let (resolved_workflow_resources, _) = snapshot_skill_resources(
            &mut resolved_workflow_roots,
            &mut resolved_workflows,
            &mut workflow_entries,
            PreviousCatalog {
                roots: &previous_workflow_roots,
                definitions: &previous_workflows,
                resources: &previous_workflow_resources,
                catalog: &previous_catalog,
                legacy_resource_fallbacks: &HashSet::new(),
            },
            self.snapshot_limits,
            &HashMap::new(),
            &self.retained_budget.sources,
            &authored_headers,
            &HashSet::new(),
        )
        .await?;
        let mut resolved_sources = HashMap::new();
        for entry in &mut skill_entries {
            if entry.status != WorkflowStatus::Valid {
                continue;
            }
            let Some(captured) = winner_captures.get(&entry.id) else {
                continue;
            };
            let Some(auxiliary) = resolved_resources.get(&entry.id) else {
                continue;
            };
            if resolved_roots
                .get(&entry.id)
                .is_some_and(|root| reusable_roots.contains(root))
            {
                resolved_sources.insert(entry.id.clone(), captured.binding.clone());
                continue;
            }
            let binding = captured.binding.clone();
            let pool = self.retained_budget.sources.clone();
            let auxiliary = auxiliary.clone();
            let limit = self.snapshot_limits.max_file_bytes;
            let valid =
                tokio::task::spawn_blocking(move || binding.validate(&pool, &auxiliary, limit))
                    .await
                    .map_err(|error| SkillError::Storage(error.to_string()))?;
            match valid {
                Ok(()) => {
                    resolved_sources.insert(entry.id.clone(), captured.binding.clone());
                }
                Err(error) if SourceBudgetExhausted::from_io(&error).is_some() => {
                    return Err(error.into());
                }
                Err(error) => {
                    tracing::debug!(%error, "Skill source publication rejected");
                    let public_error = "SKILL.md: source changed during publication";
                    if !captured.binding.is_linked()
                        && previous_roots.get(&entry.id) == resolved_roots.get(&entry.id)
                        && previous_skills.contains_key(&entry.id)
                    {
                        resolved_skills
                            .insert(entry.id.clone(), previous_skills[&entry.id].clone());
                        if let Some(resources) = previous_resources.get(&entry.id) {
                            resolved_resources.insert(entry.id.clone(), resources.clone());
                        } else {
                            resolved_resources.remove(&entry.id);
                        }
                        if let Some(previous) = previous_skill_catalog
                            .snapshot
                            .entries
                            .iter()
                            .find(|previous| previous.id == entry.id)
                        {
                            *entry = previous.clone();
                        }
                    } else {
                        resolved_skills.remove(&entry.id);
                        resolved_roots.remove(&entry.id);
                        resolved_resources.remove(&entry.id);
                        *entry = invalid_placeholder(
                            &entry.id,
                            captured.binding.scope(),
                            revision,
                            public_error,
                            None,
                        );
                    }
                    entry.status = WorkflowStatus::Invalid;
                    entry.last_error = Some(public_error.into());
                }
            }
        }
        if !reusable_roots.is_empty() {
            if let Some(observed) = observed {
                if !observed.verify().await {
                    return Ok(None);
                }
            }
        }
        // Retain only previously admitted captures. Policy byte Arcs belong to the
        // same publication. The bound limits extra metadata held by this shortcut.
        if observed.is_some() {
            let mut remaining = 512usize * 1024;
            for (id, capture) in &winner_captures {
                if winners.len() >= 128 {
                    break;
                }
                if resolved_sources.contains_key(id) {
                    let weight = definition_bytes(resolved_skills.get(id))
                        + capture
                            .policies
                            .values()
                            .map(|bytes| bytes.len())
                            .sum::<usize>()
                        + 256;
                    if let Some(rest) = remaining.checked_sub(weight) {
                        winners.insert(
                            capture.binding.candidate_key(),
                            (id.clone(), capture.clone()),
                        );
                        remaining = rest;
                    }
                }
            }
        }
        assign_catalog_content_digests(&mut skill_entries, &resolved_skills, &resolved_resources);
        assign_catalog_content_digests(
            &mut workflow_entries,
            &resolved_workflows,
            &resolved_workflow_resources,
        );
        let count = resolved_skills
            .len()
            .saturating_add(resolved_workflows.len());
        let skill_definition_changed: HashSet<String> = resolved_skills
            .iter()
            .filter(|(id, skill)| {
                previous_skills.get(*id) != Some(*skill)
                    || previous_roots.get(*id) != resolved_roots.get(*id)
                    || previous_resources.get(*id) != resolved_resources.get(*id)
                    || previous_sources.bindings.get(*id) != resolved_sources.get(*id)
            })
            .map(|(id, _)| id.clone())
            .collect();
        let workflow_definition_changed: HashSet<String> = resolved_workflows
            .iter()
            .filter(|(id, workflow)| {
                previous_workflows.get(*id) != Some(*workflow)
                    || previous_workflow_roots.get(*id) != resolved_workflow_roots.get(*id)
                    || previous_workflow_resources.get(*id) != resolved_workflow_resources.get(*id)
            })
            .map(|(id, _)| id.clone())
            .collect();
        // Entry revisions identify each definition generation rather than the
        // containing publication. Preserve them independently in both
        // namespaces across unrelated updates.
        preserve_catalog_entry_revisions(
            &mut skill_entries,
            &previous_skill_catalog.snapshot,
            &skill_definition_changed,
        );
        preserve_catalog_entry_revisions(
            &mut workflow_entries,
            &previous_catalog,
            &workflow_definition_changed,
        );
        let instruction_revisions = self
            .retained_budget
            .share_instruction_revisions(&mut skill_entries, &resolved_sources);
        // Another scope can validate the identical definition after our
        // proposal but before this publication reaches the shared index.
        let revision = if instruction_revisions.iter().any(|entry| **entry > revision) {
            self.retained_budget.next_publication_revision()
        } else {
            revision
        };
        let next_skill_catalog = WorkflowCatalogSnapshot {
            revision,
            entries: skill_entries,
        };
        let next_catalog = WorkflowCatalogSnapshot {
            revision,
            entries: workflow_entries,
        };
        let mut comparable_previous_skill_catalog = previous_skill_catalog.snapshot.clone();
        comparable_previous_skill_catalog.revision = revision;
        let mut comparable_previous = previous_catalog.clone();
        comparable_previous.revision = revision;
        if resolved_skills == previous_skills
            && resolved_roots == previous_roots
            && resolved_resources == previous_resources
            && next_skill_catalog == comparable_previous_skill_catalog
            && legacy_resource_fallbacks == previous_skill_catalog.legacy_resource_fallbacks
            && resolved_sources == previous_sources.bindings
            && resolved_workflows == previous_workflows
            && resolved_workflow_roots == previous_workflow_roots
            && resolved_workflow_resources == previous_workflow_resources
            && next_catalog == comparable_previous
        {
            if !previous_sources.available {
                let _guard = self.snapshot_publish_lock.write().await;
                self.instruction_sources.write().await.available = true;
            }
            return Ok(Some(count));
        }
        let skill_quality = next_skill_catalog
            .entries
            .iter()
            .filter(|entry| entry.winner && entry.status == WorkflowStatus::Valid)
            .filter_map(|entry| {
                let skill = resolved_skills.get(&entry.id)?;
                let resources = resolved_resources.get(&entry.id)?;
                Some((entry.id.clone(), quality::assess(skill, resources)))
            })
            .collect();
        // The catalog and the exact YAML bytes are published together. Derive
        // eligibility once per publication for both UI and model discovery.
        let executable_ids = next_catalog
            .entries
            .iter()
            .filter(|entry| {
                entry.winner
                    && entry.status == WorkflowStatus::Valid
                    && entry.kind == WorkflowKind::Orchestration
                    && entry.id != crate::SKILL_CURATOR_ID
                    && resolved_workflow_resources
                        .get(&entry.id)
                        .and_then(|resources| resources.get("workflow.yaml"))
                        .is_some_and(|bytes| {
                            matches!(read_published_run_definition(entry, bytes), Ok(Some(_)))
                        })
            })
            .map(|entry| entry.id.clone())
            .collect();
        let publication_definition_bytes = resolved_skills
            .values()
            .chain(resolved_workflows.values())
            .map(|skill| {
                serde_json::to_vec(skill)
                    .map(|bytes| bytes.len())
                    .unwrap_or(0)
            })
            .sum::<usize>();
        let mut publication_resources = HashMap::<usize, usize>::new();
        for snapshot in resolved_resources
            .values()
            .chain(resolved_workflow_resources.values())
        {
            for bytes in snapshot.values() {
                publication_resources
                    .entry(Arc::as_ptr(bytes) as usize)
                    .or_insert(bytes.len());
            }
        }
        let publication_resources = publication_resources.into_iter().collect::<Vec<_>>();
        let publication_bytes = publication_resources
            .iter()
            .fold(publication_definition_bytes, |total, (_, bytes)| {
                total.saturating_add(*bytes)
            });
        // Acquire every async publication guard before changing the synchronous
        // shared budget. After `replace_publication` succeeds there are no await
        // points until all correlated maps and the revision are committed.
        let _snapshot_guard = self.snapshot_publish_lock.write().await;
        let mut skills_guard = self.skills.write().await;
        let mut roots_guard = self.skill_roots.write().await;
        let mut resources_guard = self.skill_resources.write().await;
        let mut skill_catalog_guard = self.skill_catalog.write().await;
        let mut sources_guard = self.instruction_sources.write().await;
        let mut workflows_guard = self.workflow_definitions.write().await;
        let mut workflow_roots_guard = self.workflow_roots.write().await;
        let mut workflow_resources_guard = self.workflow_resources.write().await;
        let mut catalog_guard = self.catalog.write().await;
        while let Err(error) = self.retained_budget.replace_publication(
            self.store_token,
            publication_definition_bytes,
            &publication_resources,
            self.snapshot_limits.max_retained_bytes,
        ) {
            let Some(owner) = scope_owner else {
                return Err(error);
            };
            // The incoming publication is still private and its captured bytes
            // stay the same on retry. The admission guard prevents cache growth
            // while each retry removes one actual store.
            if publication_bytes > self.snapshot_limits.max_retained_bytes
                || !owner.reclaim_one_scoped_store().await
            {
                return Err(error);
            }
        }
        *skills_guard = resolved_skills;
        *roots_guard = resolved_roots;
        *resources_guard = resolved_resources;
        *skill_catalog_guard = SkillCatalogPublication {
            snapshot: next_skill_catalog.clone(),
            quality: Arc::new(skill_quality),
            legacy_resource_fallbacks,
            _instruction_revisions: instruction_revisions,
        };
        *sources_guard = InstructionSourcePublication {
            bindings: resolved_sources,
            available: true,
        };
        *workflows_guard = resolved_workflows;
        *workflow_roots_guard = resolved_workflow_roots;
        *workflow_resources_guard = resolved_workflow_resources;
        *catalog_guard = WorkflowCatalogPublication {
            snapshot: next_catalog.clone(),
            executable_ids,
        };
        drop(catalog_guard);
        drop(workflow_resources_guard);
        drop(workflow_roots_guard);
        drop(workflows_guard);
        drop(skill_catalog_guard);
        drop(sources_guard);
        drop(resources_guard);
        drop(roots_guard);
        drop(skills_guard);
        drop(_snapshot_guard);
        self.publish_catalog_events(
            &previous_skill_catalog.snapshot,
            &next_skill_catalog,
            &skill_definition_changed,
        );
        self.publish_catalog_events(
            &previous_catalog,
            &next_catalog,
            &workflow_definition_changed,
        );

        Ok(Some(count))
    }

    async fn resolve_catalog(
        &self,
        loaded: Vec<LoadedSkillRecord>,
        failed: Vec<FailedSkillRecord>,
        previous_skills: &HashMap<SkillId, SkillDefinition>,
        previous_roots: &HashMap<SkillId, PathBuf>,
        previous_catalog: &WorkflowCatalogSnapshot,
        revision: u64,
        captures: Option<&CapturedSources>,
    ) -> (
        HashMap<SkillId, SkillDefinition>,
        HashMap<SkillId, PathBuf>,
        Vec<WorkflowCatalogEntry>,
        HashMap<SkillId, Arc<CapturedSkill>>,
    ) {
        #[derive(Debug)]
        enum Candidate<'a> {
            Valid(&'a LoadedSkillRecord),
            Invalid(&'a FailedSkillRecord),
        }
        impl Candidate<'_> {
            fn source(&self) -> SkillDirectorySource {
                match self {
                    Self::Valid(record) => record.source,
                    Self::Invalid(record) => record.source,
                }
            }
            fn mode(&self) -> Option<&str> {
                match self {
                    Self::Valid(record) => record.mode.as_deref(),
                    Self::Invalid(record) => record.mode.as_deref(),
                }
            }
            fn root(&self) -> &Path {
                match self {
                    Self::Valid(record) => &record.skill_root,
                    Self::Invalid(record) => &record.skill_root,
                }
            }
            fn status(&self) -> WorkflowStatus {
                match self {
                    Self::Valid(_) => WorkflowStatus::Valid,
                    Self::Invalid(_) => WorkflowStatus::Invalid,
                }
            }
            fn error(&self) -> Option<String> {
                match self {
                    Self::Valid(_) => None,
                    Self::Invalid(record) => Some(record.error.clone()),
                }
            }
            fn migration_status(&self) -> Option<LegacyWorkflowMigrationStatus> {
                match self {
                    Self::Valid(record) => legacy_migration_status(&record.skill),
                    Self::Invalid(record)
                        if record
                            .skill_root
                            .extension()
                            .and_then(|value| value.to_str())
                            == Some("md") =>
                    {
                        Some(LegacyWorkflowMigrationStatus::Available)
                    }
                    Self::Invalid(_) => None,
                }
            }
            fn identity_rank(&self) -> u8 {
                match self {
                    Self::Valid(record)
                        if record.skill.metadata.as_ref().is_some_and(|metadata| {
                            metadata
                                .get("legacy_import")
                                .and_then(serde_json::Value::as_bool)
                                == Some(true)
                        }) =>
                    {
                        1
                    }
                    Self::Valid(record)
                        if record.skill.metadata.as_ref().is_some_and(|metadata| {
                            metadata
                                .get("legacy_adapter")
                                .and_then(serde_json::Value::as_bool)
                                == Some(true)
                        }) =>
                    {
                        2
                    }
                    Self::Invalid(record)
                        if record
                            .skill_root
                            .extension()
                            .and_then(|value| value.to_str())
                            == Some("md") =>
                    {
                        2
                    }
                    // A normal Skill or an explicitly migrated legacy bundle
                    // keeps existing precedence over a read-only adapter.
                    _ => 3,
                }
            }
        }

        let mut grouped: HashMap<String, Vec<Candidate<'_>>> = HashMap::new();
        for record in &loaded {
            grouped
                .entry(record.skill.id.clone())
                .or_default()
                .push(Candidate::Valid(record));
        }
        for record in &failed {
            if let Some(id) = record.skill_id.clone() {
                grouped
                    .entry(id)
                    .or_default()
                    .push(Candidate::Invalid(record));
            }
        }

        let mut ids: Vec<_> = grouped.keys().cloned().collect();
        ids.sort();
        let mut skills = HashMap::new();
        let mut roots = HashMap::new();
        let mut entries = Vec::new();
        let mut winner_captures = HashMap::new();
        for id in ids {
            let previous_entry = previous_catalog.entries.iter().find(|entry| entry.id == id);
            let mut candidates = grouped.remove(&id).unwrap_or_default();
            candidates.sort_by(|left, right| {
                Self::source_rank(right.source())
                    .cmp(&Self::source_rank(left.source()))
                    .then_with(|| right.mode().is_some().cmp(&left.mode().is_some()))
                    .then_with(|| right.identity_rank().cmp(&left.identity_rank()))
                    .then_with(|| left.root().cmp(right.root()))
            });
            let Some(winner) = candidates.first() else {
                continue;
            };
            let shadowed_candidates = candidates
                .iter()
                .skip(1)
                .map(|candidate| ShadowedWorkflowCandidate {
                    source: candidate.source().into(),
                    status: candidate.status(),
                    legacy: candidate.migration_status().is_some(),
                    migration_status: candidate.migration_status(),
                    last_error: candidate.error(),
                })
                .collect();

            let mut entry = match winner {
                Candidate::Valid(record) => match if let Some(captures) = captures {
                    captures
                        .get(&CandidateKey::for_record(record))
                        .map(|capture| capture.metadata.clone())
                        .ok_or_else(|| "SKILL.md: source capture unavailable".to_string())
                } else {
                    load_bundle_metadata(&record.skill_root).await
                } {
                    Ok(metadata) => {
                        let mut skill = record.skill.clone();
                        metadata.apply_to_skill(&mut skill);
                        let entry = entry_from_skill(&skill, record.source, revision, metadata);
                        skills.insert(id.clone(), skill);
                        roots.insert(id.clone(), record.skill_root.clone());
                        if let Some(captured) =
                            captures.and_then(|all| all.get(&CandidateKey::for_record(record)))
                        {
                            if !entry.is_public_workflow() && entry.status == WorkflowStatus::Valid
                            {
                                winner_captures.insert(id.clone(), captured.clone());
                            }
                        }
                        entry
                    }
                    Err(error) => {
                        if previous_roots.get(&id) == Some(&record.skill_root) {
                            if let (Some(skill), Some(previous_entry)) =
                                (previous_skills.get(&id), previous_entry)
                            {
                                skills.insert(id.clone(), skill.clone());
                                roots.insert(id.clone(), record.skill_root.clone());
                                let mut entry = previous_entry.clone();
                                entry.status = WorkflowStatus::Invalid;
                                entry.last_error = Some(error);
                                entry
                            } else {
                                invalid_placeholder(
                                    &id,
                                    record.source,
                                    revision,
                                    &error,
                                    legacy_migration_status(&record.skill),
                                )
                            }
                        } else {
                            invalid_placeholder(
                                &id,
                                record.source,
                                revision,
                                &error,
                                legacy_migration_status(&record.skill),
                            )
                        }
                    }
                },
                Candidate::Invalid(record) => {
                    if previous_roots.get(&id) == Some(&record.skill_root) {
                        if let Some(skill) = previous_skills.get(&id) {
                            skills.insert(id.clone(), skill.clone());
                            roots.insert(id.clone(), record.skill_root.clone());
                            let mut entry = previous_entry.cloned().unwrap_or_else(|| {
                                entry_from_skill(skill, record.source, revision, Default::default())
                            });
                            entry.status = WorkflowStatus::Invalid;
                            entry.last_error = Some(record.error.clone());
                            entry
                        } else {
                            invalid_placeholder(
                                &id,
                                record.source,
                                revision,
                                &record.error,
                                winner.migration_status(),
                            )
                        }
                    } else {
                        invalid_placeholder(
                            &id,
                            record.source,
                            revision,
                            &record.error,
                            winner.migration_status(),
                        )
                    }
                }
            };
            entry.shadowed_candidates = shadowed_candidates;
            entries.push(entry);
        }
        (skills, roots, entries, winner_captures)
    }

    /// Refresh the actual current mode store before host configuration/Session
    /// owners are acquired. Rejected generations are errors, never LKG grants.
    pub async fn prepare_current_input_store(
        self: &Arc<Self>,
        mode: Option<&str>,
    ) -> SkillResult<PreparedSkillInputStore> {
        let store = self.retain_mode_store(mode).await?;
        store.refresh_current().await?;
        Ok(PreparedSkillInputStore {
            store,
            mode: mode.map(str::to_owned),
        })
    }

    /// Retain the effective catalog store for the lifetime of a host operation.
    pub async fn retain_mode_store(self: &Arc<Self>, mode: Option<&str>) -> SkillResult<Arc<Self>> {
        Ok(self
            .skill_store_for_mode(mode)
            .await?
            .unwrap_or_else(|| self.clone()))
    }

    /// Fresh, source-bound ordinary Instruction metadata for a trusted host view.
    /// Validation borrows correlated publication maps; no retained handles or
    /// resource Arcs escape this read lifetime. Failed refresh never uses LKG.
    pub async fn progressive_catalog_for_mode(
        &self,
        mode: Option<&str>,
        access: &crate::progressive::SkillCatalogEligibility,
    ) -> SkillResult<crate::progressive::SkillCatalogSnapshot> {
        self.progressive_projection(mode, access, |snapshot, _, _| Ok(snapshot.clone()))
            .await
    }

    /// Match against the same validated publication used to authorize the
    /// advertised entries. Denied metadata stays inside the projection.
    pub async fn progressive_automatic_catalog_for_mode(
        &self,
        mode: Option<&str>,
        access: &crate::progressive::SkillCatalogEligibility,
        query: &str,
    ) -> SkillResult<(
        crate::progressive::SkillCatalogSnapshot,
        Vec<crate::progressive::SkillCatalogMetadata>,
        crate::capability_discovery::AutomaticSkillOutcome,
    )> {
        let query = query.to_owned();
        self.progressive_projection(mode, access, move |snapshot, published, _| {
            let (candidates, outcome) = crate::progressive::automatic_skill_prompt_candidates(
                published,
                &snapshot.entries,
                &query,
            );
            Ok((
                snapshot.clone(),
                candidates.into_iter().cloned().collect(),
                outcome,
            ))
        })
        .await
    }

    async fn progressive_projection<T: Send + 'static>(
        &self,
        mode: Option<&str>,
        access: &crate::progressive::SkillCatalogEligibility,
        project: impl FnOnce(
                &crate::progressive::SkillCatalogSnapshot,
                &[crate::progressive::SkillCatalogMetadata],
                &ProgressiveSources,
            ) -> SkillResult<T>
            + Send
            + 'static,
    ) -> SkillResult<T> {
        let mode_store = self.skill_store_for_mode(mode).await?;
        let store = mode_store.as_deref().unwrap_or(self);
        store.refresh_current().await?;
        let worker = SKILL_PROBE_WORKERS
            .acquire()
            .await
            .expect("static Skill probe semaphore");
        let publication = store.snapshot_publish_lock.clone().read_owned().await;
        let skill_catalog = store.skill_catalog.read().await;
        let catalog = &skill_catalog.snapshot;
        let definitions = store.skills.read().await;
        let bindings = store.instruction_sources.read().await;
        let resources = store.skill_resources.read().await;
        let mut metadata = Vec::new();
        let mut probes = HashMap::new();
        for entry in &catalog.entries {
            if !entry.winner
                || entry.kind != WorkflowKind::Instruction
                || entry.status != WorkflowStatus::Valid
                || entry.legacy
            {
                continue;
            }
            let (Some(binding), Some(definition), Some(auxiliary)) = (
                bindings.get(&entry.id),
                definitions.get(&entry.id),
                resources.get(&entry.id),
            ) else {
                continue;
            };
            probes.insert(entry.id.clone(), (binding.clone(), auxiliary.clone()));
            metadata.push(crate::progressive::SkillCatalogMetadata {
                package: entry.id.clone(),
                name: entry.name.clone(),
                description: entry.description.clone(),
                short_description: definition.short_description.clone(),
                main_resource: binding.main_locator(),
                source: entry.source,
                revision: entry.revision,
                identity: binding.metadata_identity(),
                root: binding.root_locator(),
                explicit: entry.invocation_policy["explicit"].as_bool() == Some(true),
                automatic: entry.invocation_policy["automatic"].as_bool() == Some(true),
            });
        }
        let sources = ProgressiveSources {
            packages: probes,
            budget: store.retained_budget.clone(),
            limit: store.snapshot_limits.max_file_bytes,
            _publication: publication,
        };
        let token = store.store_token;
        let revision = catalog.revision;
        let access = access.clone();
        #[cfg(test)]
        let hook = store.projection_hook.clone();
        drop((definitions, bindings, resources, skill_catalog));
        // The blocking job owns the same publication through the last raw probe.
        // Cancellation of the async caller cannot release its authority or charges early.
        tokio::task::spawn_blocking(move || {
            let _worker = worker;
            for entry in &metadata {
                let (binding, auxiliary) = &sources.packages[&entry.package];
                binding
                    .validate_charged(
                        &sources.budget.sources,
                        auxiliary,
                        sources.limit,
                        &sources.budget.selected,
                    )
                    .map_err(|error| {
                        SkillError::Validation(format!("Skill source is unavailable: {error}"))
                    })?;
            }
            #[cfg(test)]
            if let Some(hook) = hook.lock().unwrap().take() {
                hook();
            }
            let entries = crate::progressive::eligible_metadata(&metadata, &access)?;
            let snapshot = crate::progressive::SkillCatalogSnapshot::new(token, revision, entries)?;
            project(&snapshot, &metadata, &sources)
        })
        .await
        .map_err(|error| SkillError::Storage(error.to_string()))?
    }

    /// Trusted-host foundation: current eligibility/publication must agree with
    /// the supplied catalog. Returned owned bytes are not a future permission.
    pub async fn selected_source_for_mode(
        &self,
        mode: Option<&str>,
        access: &crate::progressive::SkillCatalogEligibility,
        catalog: &crate::progressive::SkillCatalogSnapshot,
        package: &str,
        resource: &str,
    ) -> SkillResult<Arc<crate::progressive::SelectedSkillSnapshot>> {
        self.selected_projection(mode, access, catalog, package, resource, true)
            .await
            .map(|(_, snapshot)| snapshot.expect("materialized selected source"))
    }

    /// Current raw/physical probe without another full chosen buffer. It shares
    /// the same finite ledger and publication/source validation as materialization.
    pub async fn probe_selected_source_for_mode(
        &self,
        mode: Option<&str>,
        access: &crate::progressive::SkillCatalogEligibility,
        catalog: &crate::progressive::SkillCatalogSnapshot,
        package: &str,
        resource: &str,
    ) -> SkillResult<String> {
        self.selected_projection(mode, access, catalog, package, resource, false)
            .await
            .map(|(identity, _)| identity)
    }

    async fn selected_projection(
        &self,
        mode: Option<&str>,
        access: &crate::progressive::SkillCatalogEligibility,
        expected: &crate::progressive::SkillCatalogSnapshot,
        package: &str,
        resource: &str,
        materialize: bool,
    ) -> SkillResult<(
        String,
        Option<Arc<crate::progressive::SelectedSkillSnapshot>>,
    )> {
        let relative = Path::new(resource);
        if resource.is_empty()
            || resource.len() > 2048
            || relative
                .components()
                .any(|component| !matches!(component, std::path::Component::Normal(_)))
        {
            return Err(SkillError::Validation(
                "selected resource must be a normal relative path".into(),
            ));
        }
        let operation = self.retained_budget.selected.operation()?;
        let expected_identity = expected.identity.clone();
        let package = package.to_owned();
        let resource = resource.to_owned();
        self.progressive_projection(mode, access, move |catalog, _, sources| {
            let _operation = operation;
            let relative = Path::new(&resource);
            if expected_identity != catalog.identity {
                return Err(SkillError::Validation(
                    "selected catalog generation changed".into(),
                ));
            }
            let metadata = catalog
                .entries
                .iter()
                .find(|entry| entry.package == package)
                .ok_or_else(|| {
                    SkillError::Validation("selected Skill is not currently eligible".into())
                })?;
            let (binding, auxiliary) = sources
                .packages
                .get(&package)
                .expect("projected source binding");
            let published = if resource == "SKILL.md" {
                None
            } else {
                Some(
                    auxiliary
                        .get(&resource)
                        .ok_or_else(|| {
                            SkillError::Validation("selected resource is not published".into())
                        })?
                        .as_slice(),
                )
            };
            let read = || {
                binding
                    .selected(
                        &sources.budget.sources,
                        relative,
                        published,
                        sources.limit,
                        &sources.budget.selected,
                        materialize,
                    )
                    .map_err(|error| SkillError::Validation(error.to_string()))
            };
            let (identity, buffer) = read()?;
            binding
                .validate_charged(
                    &sources.budget.sources,
                    auxiliary,
                    sources.limit,
                    &sources.budget.selected,
                )
                .map_err(|error| SkillError::Validation(error.to_string()))?;
            let (current, _) = binding
                .selected(
                    &sources.budget.sources,
                    relative,
                    published,
                    sources.limit,
                    &sources.budget.selected,
                    false,
                )
                .map_err(|error| SkillError::Validation(error.to_string()))?;
            if current != identity {
                return Err(SkillError::Validation(
                    "selected resource changed during read".into(),
                ));
            }
            let snapshot = buffer
                .map(|buffer| {
                    buffer
                        .snapshot(
                            metadata.package.clone(),
                            resource.to_string(),
                            identity.clone(),
                        )
                        .map(Arc::new)
                })
                .transpose()?;
            Ok((identity, snapshot))
        })
        .await
    }

    #[cfg(test)]
    pub(crate) async fn hold_reload_for_selected_test(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.reload_lock.lock().await
    }

    #[cfg(test)]
    pub(crate) fn selected_budget(&self) -> Arc<crate::progressive::read::SelectedBudget> {
        self.retained_budget.selected.clone()
    }

    #[cfg(test)]
    pub(crate) fn new_with_selected_limits(
        config: SkillStoreConfig,
        limits: crate::progressive::read::SelectedLimits,
    ) -> Self {
        Self::new_with_shared_snapshot_state(
            config,
            Arc::new(RetainedResourceBudget {
                selected: Arc::new(crate::progressive::read::SelectedBudget::new(limits)),
                ..Default::default()
            }),
            SkillSnapshotLimits::default(),
        )
    }

    /// Return the current immutable metadata-only catalog snapshot.
    pub async fn workflow_catalog_snapshot(&self) -> WorkflowCatalogSnapshot {
        let _snapshot_guard = self.snapshot_publish_lock.read().await;
        self.catalog.read().await.snapshot.clone()
    }

    /// Return the current catalog entries with a pinned execution definition.
    pub async fn executable_workflow_catalog_snapshot(&self) -> WorkflowCatalogSnapshot {
        let _snapshot_guard = self.snapshot_publish_lock.read().await;
        self.catalog.read().await.executable_snapshot()
    }

    /// Return Skill activation metadata from the same publication machinery as
    /// the public Workflow catalog, but from its independent namespace.
    pub async fn skill_catalog_snapshot(&self) -> WorkflowCatalogSnapshot {
        let _snapshot_guard = self.snapshot_publish_lock.read().await;
        self.skill_catalog.read().await.snapshot.clone()
    }

    #[cfg(test)]
    pub(crate) fn set_projection_hook(&self, hook: impl FnOnce() + Send + 'static) {
        *self.projection_hook.lock().unwrap() = Some(Box::new(hook));
    }

    #[cfg(test)]
    pub(crate) fn set_source_snapshot_hook(&self, hook: impl FnOnce() + Send + 'static) {
        *self.source_snapshot_hook.lock().unwrap() = Some(Box::new(hook));
    }

    #[cfg(test)]
    pub(crate) async fn source_bindings(&self) -> HashMap<SkillId, SourceBinding> {
        let _guard = self.snapshot_publish_lock.read().await;
        let sources = self.instruction_sources.read().await;
        if sources.available {
            sources.bindings.clone()
        } else {
            HashMap::new()
        }
    }

    #[cfg(test)]
    pub(crate) fn source_pool(&self) -> Arc<SourcePool> {
        self.retained_budget.sources.clone()
    }

    #[cfg(test)]
    pub(crate) fn new_with_source_limits(
        config: SkillStoreConfig,
        limits: crate::progressive::source::SourceLimits,
    ) -> Self {
        Self::new_with_shared_snapshot_state(
            config,
            Arc::new(RetainedResourceBudget {
                sources: Arc::new(SourcePool::new(limits)),
                ..Default::default()
            }),
            SkillSnapshotLimits::default(),
        )
    }

    /// Return both command-facing namespaces from one publication generation.
    pub async fn command_catalog_snapshots(
        &self,
    ) -> (WorkflowCatalogSnapshot, WorkflowCatalogSnapshot) {
        let _snapshot_guard = self.snapshot_publish_lock.read().await;
        (
            self.skill_catalog.read().await.snapshot.clone(),
            self.catalog.read().await.snapshot.clone(),
        )
    }

    pub(crate) async fn discovery_catalog_snapshots(
        &self,
    ) -> (WorkflowCatalogSnapshot, WorkflowCatalogSnapshot) {
        let _snapshot_guard = self.snapshot_publish_lock.read().await;
        (
            self.skill_catalog.read().await.snapshot.clone(),
            self.catalog.read().await.executable_snapshot(),
        )
    }

    /// Pin every new-format orchestration definition from one validated store
    /// publication. `workflow.yaml` bytes come from the immutable resource
    /// snapshot (including LKG recovery), never from a second filesystem read.
    pub async fn pin_workflow_definition_bundle(
        &self,
        root_id: &str,
        root_revision: u64,
    ) -> SkillResult<bamboo_domain::WorkflowDefinitionBundle> {
        if let Err(error) = self.refresh_current().await {
            tracing::warn!(
                "Failed to reload workflows before bundle pin; using LKG publication: {error}"
            );
        }
        let _snapshot_guard = self.snapshot_publish_lock.read().await;
        let publication = self.catalog.read().await;
        let catalog = &publication.snapshot;
        let resources = self.workflow_resources.read().await;
        let mut definitions = BTreeMap::new();
        for entry in catalog
            .entries
            .iter()
            .filter(|entry| entry.winner && entry.kind == WorkflowKind::Orchestration)
        {
            let Some(bytes) = resources
                .get(&entry.id)
                .and_then(|resources| resources.get("workflow.yaml"))
            else {
                continue;
            };
            let Some(definition) = read_published_run_definition(entry, bytes)? else {
                continue;
            };
            definitions.insert(
                bamboo_domain::WorkflowDefinitionBundle::key(&definition.id, definition.revision),
                definition,
            );
        }
        let root_key = bamboo_domain::WorkflowDefinitionBundle::key(root_id, root_revision);
        if !definitions.contains_key(&root_key) {
            return Err(SkillError::NotFound(format!("{root_id}@{root_revision}")));
        }
        let root_invocation_policy = catalog
            .entries
            .iter()
            .find(|entry| entry.winner && entry.id == root_id && entry.revision == root_revision)
            .map(|entry| entry.invocation_policy.clone())
            .ok_or_else(|| SkillError::NotFound(format!("{root_id}@{root_revision}")))?;

        // Persist only the transitive closure reachable from the selected root.
        // Keeping every orchestration definition in the publication would copy
        // unrelated workflow contents into each run snapshot and unnecessarily
        // amplify its durable storage footprint.
        let mut reachable = BTreeMap::new();
        let mut pending = vec![root_key];
        while let Some(key) = pending.pop() {
            if reachable.contains_key(&key) {
                continue;
            }
            let definition = definitions.get(&key).cloned().ok_or_else(|| {
                SkillError::Validation(format!("pinned workflow dependency is missing: {key}"))
            })?;
            for step in &definition.steps {
                if let bamboo_domain::WorkflowStepKind::Workflow {
                    workflow_id,
                    revision,
                    ..
                } = &step.kind
                {
                    pending.push(bamboo_domain::WorkflowDefinitionBundle::key(
                        workflow_id,
                        *revision,
                    ));
                }
            }
            reachable.insert(key, definition);
        }
        Ok(bamboo_domain::WorkflowDefinitionBundle {
            publication_revision: catalog.revision,
            root_id: root_id.to_string(),
            root_revision,
            root_invocation_policy,
            definitions: reachable,
        })
    }

    /// Return definitions, roots, immutable resource bytes, and metadata from one
    /// validated publication. Callers that create an activation must pin directly
    /// from this tuple rather than resolving any component from the live store again.
    pub(crate) async fn activation_source_for_mode(
        &self,
        mode_override: Option<&str>,
    ) -> SkillResult<(
        Vec<SkillDefinition>,
        HashMap<SkillId, PathBuf>,
        HashMap<SkillId, SkillResourceSnapshot>,
        WorkflowCatalogSnapshot,
    )> {
        let mode_store = self.skill_store_for_mode(mode_override).await?;
        let store = mode_store.as_deref().unwrap_or(self);
        if let Err(error) = store.refresh_current().await {
            tracing::warn!(
                "Failed to reload skills before policy-aware selection; using the last validated snapshot: {}",
                error
            );
        }

        let _snapshot_guard = store.snapshot_publish_lock.read().await;
        let mut skills = store
            .skills
            .read()
            .await
            .values()
            .cloned()
            .collect::<Vec<_>>();
        skills.sort_by_key(|skill| skill.name.clone());
        let roots = store.skill_roots.read().await.clone();
        let resources = store.skill_resources.read().await.clone();
        let skill_catalog = store.skill_catalog.read().await;
        let mut catalog = skill_catalog.snapshot.clone();
        for entry in &mut catalog.entries {
            // Keep the live resource diagnostic separate from the previously
            // admitted identity stored in a restorable legacy activation.
            if skill_catalog.legacy_resource_fallbacks.contains(&entry.id) {
                entry.status = WorkflowStatus::Valid;
                entry.last_error = None;
            }
        }
        Ok((skills, roots, resources, catalog))
    }

    /// Return prompt-visible skills and their catalog metadata from one validated snapshot.
    pub(crate) async fn skills_and_catalog_for_mode(
        &self,
        mode_override: Option<&str>,
    ) -> SkillResult<(Vec<SkillDefinition>, WorkflowCatalogSnapshot)> {
        let (skills, _, _, catalog) = self.activation_source_for_mode(mode_override).await?;
        Ok((skills, catalog))
    }

    pub(crate) async fn pin_activation_from_source(
        &self,
        activation_id: &str,
        mode_override: Option<&str>,
        selected_skills: &[SkillDefinition],
        roots: &HashMap<SkillId, PathBuf>,
        resources: &HashMap<SkillId, SkillResourceSnapshot>,
        catalog: &WorkflowCatalogSnapshot,
    ) -> SkillResult<SkillActivationDescriptor> {
        let catalog_entries = catalog
            .entries
            .iter()
            .map(|entry| (entry.id.as_str(), entry))
            .collect::<HashMap<_, _>>();
        let mut pinned_skills = HashMap::with_capacity(selected_skills.len());
        let mut skill_revisions = BTreeMap::new();
        let mut definition_bytes = 0usize;
        let mut retained_resources = HashMap::<usize, usize>::new();
        for skill in selected_skills {
            let root = roots
                .get(&skill.id)
                .cloned()
                .ok_or_else(|| SkillError::NotFound(skill.id.clone()))?;
            let resource_snapshot = resources
                .get(&skill.id)
                .cloned()
                .ok_or_else(|| SkillError::NotFound(skill.id.clone()))?;
            let revision = catalog_entries
                .get(skill.id.as_str())
                .map(|entry| entry.revision)
                .ok_or_else(|| SkillError::NotFound(skill.id.clone()))?;
            let catalog_entry = (*catalog_entries
                .get(skill.id.as_str())
                .ok_or_else(|| SkillError::NotFound(skill.id.clone()))?)
            .clone();
            skill_revisions.insert(skill.id.clone(), revision);
            definition_bytes = definition_bytes.saturating_add(
                serde_json::to_vec(skill)
                    .map(|serialized| serialized.len())
                    .unwrap_or(0),
            );
            for bytes in resource_snapshot.values() {
                retained_resources
                    .entry(Arc::as_ptr(bytes) as usize)
                    .or_insert(bytes.len());
            }
            pinned_skills.insert(
                skill.id.clone(),
                PinnedSkillDefinition {
                    definition: Arc::new(skill.clone()),
                    catalog_entry,
                    root,
                    revision,
                    resources: resource_snapshot,
                },
            );
        }

        let mut activations = self.pinned_activations.write().await;
        if !activations.by_id.contains_key(activation_id)
            && activations.by_id.len() >= MAX_PINNED_SKILL_ACTIVATIONS
        {
            return Err(SkillError::Storage(format!(
                "active workflow snapshot capacity ({MAX_PINNED_SKILL_ACTIVATIONS}) reached"
            )));
        }
        self.retained_budget.replace(
            activation_id,
            definition_bytes,
            retained_resources.into_iter().collect(),
            self.snapshot_limits.max_retained_bytes,
        )?;
        activations.insert(
            activation_id.to_string(),
            PinnedSkillActivation {
                catalog_revision: catalog.revision,
                selected_skill_mode: self.effective_mode(mode_override),
                restored_from_durable_snapshot: false,
                skills: pinned_skills,
            },
        )?;
        Ok(SkillActivationDescriptor {
            catalog_revision: catalog.revision,
            skill_revisions,
            selected_skill_mode: self.effective_mode(mode_override),
        })
    }

    /// Lazily establish an activation for non-runner callers. The agent runtime pins
    /// during selection, before the first model/tool call; this fallback preserves the
    /// same invariant for SDK and direct-tool integrations.
    pub async fn pin_current_activation(
        &self,
        activation_id: &str,
        selected_skill_ids: &[String],
        mode_override: Option<&str>,
    ) -> SkillResult<SkillActivationDescriptor> {
        if let Some(descriptor) = self.activation_descriptor(activation_id).await {
            let requested = selected_skill_ids
                .iter()
                .map(|id| id.trim())
                .filter(|id| !id.is_empty())
                .collect::<HashSet<_>>();
            let pinned = descriptor
                .skill_revisions
                .keys()
                .map(String::as_str)
                .collect::<HashSet<_>>();
            if requested == pinned
                && descriptor.selected_skill_mode == self.effective_mode(mode_override)
            {
                return Ok(descriptor);
            }
        }
        let (skills, roots, resources, catalog) =
            self.activation_source_for_mode(mode_override).await?;
        let selected = selected_skill_ids
            .iter()
            .map(|id| id.trim())
            .filter(|id| !id.is_empty())
            .collect::<HashSet<_>>();
        let selected_skills = skills
            .into_iter()
            .filter(|skill| selected.contains(skill.id.as_str()))
            .collect::<Vec<_>>();
        if selected_skills.len() != selected.len() {
            let missing = selected_skill_ids
                .iter()
                .find(|id| !selected_skills.iter().any(|skill| &skill.id == *id))
                .cloned()
                .unwrap_or_default();
            return Err(SkillError::NotFound(missing));
        }
        self.pin_activation_from_source(
            activation_id,
            mode_override,
            &selected_skills,
            &roots,
            &resources,
            &catalog,
        )
        .await
    }

    pub async fn activation_descriptor(
        &self,
        activation_id: &str,
    ) -> Option<SkillActivationDescriptor> {
        let activations = self.pinned_activations.read().await;
        let activation = activations.by_id.get(activation_id)?;
        Some(activation.descriptor())
    }

    pub async fn pinned_activation_skills(
        &self,
        activation_id: &str,
    ) -> Option<(Vec<SkillDefinition>, SkillActivationDescriptor)> {
        let activations = self.pinned_activations.read().await;
        let activation = activations.by_id.get(activation_id)?;
        let mut skills = activation
            .skills
            .values()
            .map(|skill| skill.definition.as_ref().clone())
            .collect::<Vec<_>>();
        skills.sort_by(|left, right| left.id.cmp(&right.id));
        Some((skills, activation.descriptor()))
    }

    pub async fn pinned_activation_catalog_entries(
        &self,
        activation_id: &str,
    ) -> Option<Vec<WorkflowCatalogEntry>> {
        let activations = self.pinned_activations.read().await;
        let activation = activations.by_id.get(activation_id)?;
        Some(activation.catalog_entries())
    }

    /// Read activation identity and public metadata from one retained pin.
    pub async fn pinned_activation_catalog(
        &self,
        activation_id: &str,
    ) -> Option<(WorkflowCatalogSnapshot, SkillActivationDescriptor)> {
        let activations = self.pinned_activations.read().await;
        let activation = activations.by_id.get(activation_id)?;
        let catalog = WorkflowCatalogSnapshot {
            revision: activation.catalog_revision,
            entries: activation.catalog_entries(),
        };
        Some((catalog, activation.descriptor()))
    }

    pub async fn activation_was_restored(&self, activation_id: &str) -> bool {
        self.pinned_activations
            .read()
            .await
            .by_id
            .get(activation_id)
            .is_some_and(|activation| activation.restored_from_durable_snapshot)
    }

    pub async fn export_activation_snapshot(
        &self,
        activation_id: &str,
    ) -> Option<SkillActivationSnapshot> {
        self.export_activation_snapshot_for(activation_id, None)
            .await
    }

    pub async fn export_selected_skill_snapshot(
        &self,
        activation_id: &str,
        skill_id: &str,
    ) -> Option<SkillActivationSnapshot> {
        self.export_activation_snapshot_for(activation_id, Some(skill_id))
            .await
    }

    async fn export_activation_snapshot_for(
        &self,
        activation_id: &str,
        selected_skill_id: Option<&str>,
    ) -> Option<SkillActivationSnapshot> {
        let activations = self.pinned_activations.read().await;
        let activation = activations.by_id.get(activation_id)?;
        if selected_skill_id.is_some_and(|id| !activation.skills.contains_key(id)) {
            return None;
        }
        Some(SkillActivationSnapshot {
            catalog_revision: activation.catalog_revision,
            selected_skill_mode: activation.selected_skill_mode.clone(),
            skills: activation
                .skills
                .iter()
                .filter(|(id, _)| selected_skill_id.is_none_or(|selected| id.as_str() == selected))
                .map(|(id, skill)| {
                    (
                        id.clone(),
                        SkillActivationSnapshotEntry {
                            definition: skill.definition.as_ref().clone(),
                            catalog_entry: skill.catalog_entry.clone(),
                            revision: skill.revision,
                            resources: skill
                                .resources
                                .iter()
                                .map(|(path, bytes)| (path.clone(), bytes.as_ref().clone()))
                                .collect(),
                        },
                    )
                })
                .collect(),
        })
    }

    /// Restore an activation from session-persisted LKG bytes. The snapshot is
    /// recharged against the same global retained budget as live catalog pins.
    pub async fn restore_activation_snapshot(
        &self,
        activation_id: &str,
        snapshot: SkillActivationSnapshot,
    ) -> SkillResult<SkillActivationDescriptor> {
        const MAX_DURABLE_ACTIVATION_BYTES: usize = 512 * 1024;
        const MAX_DURABLE_ACTIVATION_SKILLS: usize = 32;
        const MAX_DURABLE_ACTIVATION_RESOURCES: usize = 1_024;
        if snapshot.skills.is_empty() {
            return Err(SkillError::Validation(
                "persisted workflow activation is empty".to_string(),
            ));
        }
        if snapshot.skills.len() > MAX_DURABLE_ACTIVATION_SKILLS {
            return Err(SkillError::Validation(
                "persisted workflow activation contains too many skills".to_string(),
            ));
        }
        let serialized_bytes = serde_json::to_vec(&snapshot).map_err(|_| {
            SkillError::Validation("persisted workflow activation is invalid".to_string())
        })?;
        if serialized_bytes.len() > MAX_DURABLE_ACTIVATION_BYTES {
            return Err(SkillError::Validation(
                "persisted workflow activation exceeds the durable size limit".to_string(),
            ));
        }
        let resource_count = snapshot
            .skills
            .values()
            .map(|entry| entry.resources.len())
            .sum::<usize>();
        if resource_count > MAX_DURABLE_ACTIVATION_RESOURCES {
            return Err(SkillError::Validation(
                "persisted workflow activation contains too many resources".to_string(),
            ));
        }
        for (id, entry) in &snapshot.skills {
            if id != &entry.definition.id
                || id != &entry.catalog_entry.id
                || entry.revision == 0
                || entry.revision != entry.catalog_entry.revision
                || !entry.catalog_entry.winner
                || entry.catalog_entry.status != WorkflowStatus::Valid
            {
                return Err(SkillError::Validation(
                    "persisted workflow activation identity mismatch".to_string(),
                ));
            }
            for path in entry.resources.keys() {
                crate::resource_helpers::normalize_relative_resource_path(path)
                    .map_err(SkillError::Validation)?;
            }
        }
        let mut definition_bytes = 0usize;
        let mut retained_resources = HashMap::<usize, usize>::new();
        let mut pinned_skills = HashMap::with_capacity(snapshot.skills.len());
        let mut skill_revisions = BTreeMap::new();
        for (id, entry) in snapshot.skills {
            if id != entry.definition.id {
                return Err(SkillError::Validation(
                    "persisted workflow activation identity mismatch".to_string(),
                ));
            }
            definition_bytes = definition_bytes.saturating_add(
                serde_json::to_vec(&entry.definition)
                    .map(|bytes| bytes.len())
                    .unwrap_or(0),
            );
            let resources: SkillResourceSnapshot = Arc::new(
                entry
                    .resources
                    .into_iter()
                    .map(|(path, bytes)| (path, Arc::new(bytes)))
                    .collect(),
            );
            for bytes in resources.values() {
                retained_resources
                    .entry(Arc::as_ptr(bytes) as usize)
                    .or_insert(bytes.len());
            }
            skill_revisions.insert(id.clone(), entry.revision);
            pinned_skills.insert(
                id,
                PinnedSkillDefinition {
                    definition: Arc::new(entry.definition),
                    catalog_entry: entry.catalog_entry,
                    // Durable snapshots never persist an absolute filesystem path.
                    // Resource reads use the immutable embedded byte map.
                    root: PathBuf::new(),
                    revision: entry.revision,
                    resources,
                },
            );
        }

        let mut activations = self.pinned_activations.write().await;
        if !activations.by_id.contains_key(activation_id)
            && activations.by_id.len() >= MAX_PINNED_SKILL_ACTIVATIONS
        {
            return Err(SkillError::Storage(format!(
                "active workflow snapshot capacity ({MAX_PINNED_SKILL_ACTIVATIONS}) reached"
            )));
        }
        self.retained_budget.replace(
            activation_id,
            definition_bytes,
            retained_resources.into_iter().collect(),
            self.snapshot_limits.max_retained_bytes,
        )?;
        activations.insert(
            activation_id.to_string(),
            PinnedSkillActivation {
                catalog_revision: snapshot.catalog_revision,
                selected_skill_mode: snapshot.selected_skill_mode.clone(),
                restored_from_durable_snapshot: true,
                skills: pinned_skills,
            },
        )?;
        Ok(SkillActivationDescriptor {
            catalog_revision: snapshot.catalog_revision,
            skill_revisions,
            selected_skill_mode: snapshot.selected_skill_mode,
        })
    }

    pub async fn get_pinned_skill_with_root(
        &self,
        activation_id: &str,
        skill_id: &str,
    ) -> SkillResult<(SkillDefinition, PathBuf, u64, Vec<String>)> {
        let activations = self.pinned_activations.read().await;
        let activation = activations
            .by_id
            .get(activation_id)
            .ok_or_else(|| SkillError::NotFound(skill_id.to_string()))?;
        let pinned = activation
            .skills
            .get(skill_id)
            .ok_or_else(|| SkillError::NotFound(skill_id.to_string()))?;
        let mut resource_paths = pinned.resources.keys().cloned().collect::<Vec<_>>();
        resource_paths.sort();
        Ok((
            pinned.definition.as_ref().clone(),
            pinned.root.clone(),
            pinned.revision,
            resource_paths,
        ))
    }

    pub async fn get_pinned_skill_with_root_and_descriptor(
        &self,
        activation_id: &str,
        skill_id: &str,
    ) -> SkillResult<(
        SkillDefinition,
        PathBuf,
        u64,
        Vec<String>,
        SkillActivationDescriptor,
    )> {
        let activations = self.pinned_activations.read().await;
        let activation = activations
            .by_id
            .get(activation_id)
            .ok_or_else(|| SkillError::NotFound(skill_id.to_string()))?;
        let pinned = activation
            .skills
            .get(skill_id)
            .ok_or_else(|| SkillError::NotFound(skill_id.to_string()))?;
        let mut resource_paths = pinned.resources.keys().cloned().collect::<Vec<_>>();
        resource_paths.sort();
        let descriptor = SkillActivationDescriptor {
            catalog_revision: activation.catalog_revision,
            skill_revisions: activation
                .skills
                .iter()
                .map(|(id, skill)| (id.clone(), skill.revision))
                .collect(),
            selected_skill_mode: activation.selected_skill_mode.clone(),
        };
        Ok((
            pinned.definition.as_ref().clone(),
            pinned.root.clone(),
            pinned.revision,
            resource_paths,
            descriptor,
        ))
    }

    pub async fn read_pinned_skill_resource(
        &self,
        activation_id: &str,
        skill_id: &str,
        resource_path: &Path,
    ) -> SkillResult<Vec<u8>> {
        let activations = self.pinned_activations.read().await;
        let activation = activations
            .by_id
            .get(activation_id)
            .ok_or_else(|| SkillError::NotFound(skill_id.to_string()))?;
        let pinned = activation
            .skills
            .get(skill_id)
            .ok_or_else(|| SkillError::NotFound(skill_id.to_string()))?;
        let key = crate::resource_helpers::display_relative_path(resource_path);
        pinned
            .resources
            .get(&key)
            .map(|bytes| bytes.as_ref().clone())
            .ok_or_else(|| SkillError::NotFound(format!("{skill_id}/{key}")))
    }

    pub async fn read_pinned_skill_resource_with_descriptor(
        &self,
        activation_id: &str,
        skill_id: &str,
        resource_path: &Path,
    ) -> SkillResult<(Vec<u8>, SkillActivationDescriptor)> {
        let activations = self.pinned_activations.read().await;
        let activation = activations
            .by_id
            .get(activation_id)
            .ok_or_else(|| SkillError::NotFound(skill_id.to_string()))?;
        let pinned = activation
            .skills
            .get(skill_id)
            .ok_or_else(|| SkillError::NotFound(skill_id.to_string()))?;
        let key = crate::resource_helpers::display_relative_path(resource_path);
        let bytes = pinned
            .resources
            .get(&key)
            .map(|bytes| bytes.as_ref().clone())
            .ok_or_else(|| SkillError::NotFound(format!("{skill_id}/{key}")))?;
        let descriptor = SkillActivationDescriptor {
            catalog_revision: activation.catalog_revision,
            skill_revisions: activation
                .skills
                .iter()
                .map(|(id, skill)| (id.clone(), skill.revision))
                .collect(),
            selected_skill_mode: activation.selected_skill_mode.clone(),
        };
        Ok((bytes, descriptor))
    }

    pub async fn pinned_allowed_tools(
        &self,
        activation_id: &str,
        disabled_skill_ids: &BTreeSet<String>,
    ) -> Option<Vec<String>> {
        let activations = self.pinned_activations.read().await;
        let activation = activations.by_id.get(activation_id)?;
        let mut tools = activation
            .skills
            .iter()
            .filter(|(skill_id, _)| !disabled_skill_ids.contains(*skill_id))
            .map(|(_, skill)| skill)
            .flat_map(|skill| skill.definition.tool_refs.iter().cloned())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        tools.sort();
        Some(tools)
    }

    pub async fn pinned_allowed_tools_with_descriptor(
        &self,
        activation_id: &str,
        disabled_skill_ids: &BTreeSet<String>,
    ) -> Option<(Vec<String>, SkillActivationDescriptor)> {
        let activations = self.pinned_activations.read().await;
        let activation = activations.by_id.get(activation_id)?;
        let mut tools = activation
            .skills
            .iter()
            .filter(|(skill_id, _)| !disabled_skill_ids.contains(*skill_id))
            .flat_map(|(_, skill)| skill.definition.tool_refs.iter().cloned())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        tools.sort();
        let descriptor = SkillActivationDescriptor {
            catalog_revision: activation.catalog_revision,
            skill_revisions: activation
                .skills
                .iter()
                .map(|(id, skill)| (id.clone(), skill.revision))
                .collect(),
            selected_skill_mode: activation.selected_skill_mode.clone(),
        };
        Some((tools, descriptor))
    }

    pub async fn release_activation(&self, activation_id: &str) {
        let mut activations = self.pinned_activations.write().await;
        // Hold the removed activation (and therefore its last resource Arcs)
        // through budget release. This prevents allocator address reuse from
        // turning raw Arc-pointer identity accounting into an ABA collision.
        let removed = activations.remove(activation_id);
        if removed.is_some() {
            self.retained_budget.release(activation_id);
        }
        drop(removed);
    }

    /// Release a session pin without depending on its workspace still existing.
    /// Session IDs are unique across scopes. Visit cached Project/workspace and
    /// mode descendants too, without reopening deleted or unmounted resources.
    pub async fn release_activation_across_cached_scopes(&self, activation_id: &str) {
        self.release_activation(activation_id).await;
        let mut pending = self.cached_dependent_stores().await;
        let mut visited = HashSet::from([self.store_token]);
        while let Some(store) = pending.pop() {
            if !visited.insert(store.store_token) {
                continue;
            }
            store.release_activation(activation_id).await;
            pending.extend(store.cached_dependent_stores().await);
        }
    }

    pub fn subscribe_workflow_catalog(
        &self,
    ) -> tokio::sync::broadcast::Receiver<WorkflowCatalogEvent> {
        self.catalog_events.subscribe()
    }

    fn new_scoped_store(
        &self,
        config: SkillStoreConfig,
        project_home: Option<PathBuf>,
        workspace: Option<PathBuf>,
    ) -> SharedSkillStore {
        let mut store = Self::new_with_resource_scope(
            config,
            self.retained_budget.clone(),
            self.snapshot_limits,
            project_home,
            workspace,
        );
        store.root_scoped_stores = Some(
            self.root_scoped_stores
                .clone()
                .unwrap_or_else(|| Arc::downgrade(&self.scoped_stores)),
        );
        Arc::new(store)
    }

    /// Called with the shared scoped-admission guard, outside every cache
    /// lock. A budget error leaves the accounting unchanged.
    async fn load_scoped_store(&self, store: &SkillStore) -> SkillResult<()> {
        let _reload_guard = store.reload_lock.lock().await;
        store.load_locked(Some(self)).await?;
        Ok(())
    }

    async fn reclaim_one_scoped_store(&self) -> bool {
        if self
            .scoped_stores
            .write()
            .await
            .reclaim_one(CachePressure::PublicationBytes)
        {
            return true;
        }
        let Some(root) = self.root_scoped_stores.as_ref().and_then(Weak::upgrade) else {
            return false;
        };
        let mut stores = root.write().await;
        stores.reclaim_one(CachePressure::PublicationBytes)
    }

    fn start_scoped_store(&self, store: &SharedSkillStore, scope: Option<String>) {
        store.start_live_reload();
        let mut events = store.subscribe_workflow_catalog();
        let aggregate = self.catalog_events.clone();
        tokio::spawn(async move {
            loop {
                match events.recv().await {
                    Ok(mut event) => {
                        if let Some(scope) = &scope {
                            event.scope.clone_from(scope);
                        }
                        let _ = aggregate.send(event);
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        });
    }

    /// Resolve a cached catalog/store for a per-session mode override. This keeps mode-specific
    /// selection on the same validated snapshot/LKG path as the default catalog instead of
    /// bypassing workflow metadata through a parallel directory scan.
    async fn skill_store_for_mode(
        &self,
        mode_override: Option<&str>,
    ) -> SkillResult<Option<std::sync::Arc<SkillStore>>> {
        let Some(mode) = self.effective_mode(mode_override) else {
            return Ok(None);
        };
        if Self::normalize_mode(self.config.active_mode.as_deref()).as_deref() == Some(&mode) {
            return Ok(None);
        }
        if let Some(store) = self.scoped_stores.read().await.modes.get(&mode).cloned() {
            return Ok(Some(store));
        }
        let _admission = self.retained_budget.scoped_admission.write().await;
        {
            let mut scoped = self.scoped_stores.write().await;
            let stores = &mut scoped.modes;
            if let Some(store) = stores.get(&mode) {
                return Ok(Some(store.clone()));
            }
            while stores.len() >= MAX_CACHED_MODE_STORES {
                if !reclaim_idle_store(stores, CachePressure::Slots) {
                    return Err(SkillError::Storage(format!(
                        "cached workflow mode store capacity ({MAX_CACHED_MODE_STORES}) reached"
                    )));
                }
            }
        }
        let store = self.new_scoped_store(
            SkillStoreConfig {
                skills_dir: self.config.skills_dir.clone(),
                project_dir: self.config.project_dir.clone(),
                active_mode: Some(mode.clone()),
            },
            self.project_home_dir.clone(),
            self.workspace_overlay_dir.clone(),
        );
        self.load_scoped_store(&store).await?;
        self.start_scoped_store(&store, None);
        self.scoped_stores
            .write()
            .await
            .modes
            .insert(mode, store.clone());
        Ok(Some(store))
    }

    fn publish_catalog_events(
        &self,
        previous: &WorkflowCatalogSnapshot,
        next: &WorkflowCatalogSnapshot,
        definition_changed: &HashSet<String>,
    ) {
        if previous.revision == 0 {
            return;
        }
        let previous_by_id: HashMap<_, _> = previous
            .entries
            .iter()
            .map(|entry| (entry.id.as_str(), entry))
            .collect();
        for entry in &next.entries {
            let old = previous_by_id.get(entry.id.as_str()).copied();
            let kind = match (old.map(|item| item.status), entry.status) {
                (Some(WorkflowStatus::Valid), WorkflowStatus::Invalid) => {
                    WorkflowCatalogEventKind::Invalid
                }
                (Some(WorkflowStatus::Invalid), WorkflowStatus::Valid) => {
                    WorkflowCatalogEventKind::Recovered
                }
                _ if definition_changed.contains(&entry.id)
                    || old.is_none()
                    || old.is_some_and(|item| item != entry) =>
                {
                    WorkflowCatalogEventKind::Changed
                }
                _ => continue,
            };
            let _ = self.catalog_events.send(WorkflowCatalogEvent {
                workflow_id: entry.id.clone(),
                revision: next.revision,
                kind,
                public_workflow: true,
                scope: "global".to_string(),
            });
        }
        for removed in previous.entries.iter().filter(|entry| {
            !next
                .entries
                .iter()
                .any(|candidate| candidate.id == entry.id)
        }) {
            let _ = self.catalog_events.send(WorkflowCatalogEvent {
                workflow_id: removed.id.clone(),
                revision: next.revision,
                kind: WorkflowCatalogEventKind::Changed,
                public_workflow: true,
                scope: "global".to_string(),
            });
        }
    }

    /// Resolve the complete isolated store for a server-owned session workspace.
    ///
    /// Catalog advertisement, prompt selection, and runtime resource access must
    /// all retain this same store so they observe the same winner and root.
    pub async fn skill_store_for_workspace(
        &self,
        workspace: &Path,
    ) -> SkillResult<std::sync::Arc<SkillStore>> {
        let requested_workspace = workspace.to_path_buf();
        // Keep the server-owned path as an alias. Once an activation has pinned
        // immutable bytes, deleting the workspace must not make its store
        // unreachable merely because canonicalization now fails.
        if let Some(store) = self
            .scoped_stores
            .read()
            .await
            .workspaces
            .get(&requested_workspace)
            .cloned()
        {
            return Ok(store);
        }
        let workspace = tokio::fs::canonicalize(workspace).await?;
        let _admission = self.retained_budget.scoped_admission.write().await;
        {
            let mut scoped = self.scoped_stores.write().await;
            let stores = &mut scoped.workspaces;
            if let Some(store) = stores.get(&requested_workspace) {
                return Ok(store.clone());
            }
            loop {
                let new_store = !stores.contains_key(&workspace);
                let new_aliases = 1 + usize::from(new_store && requested_workspace != workspace);
                let store_count = stores
                    .values()
                    .map(|store| store.store_token)
                    .collect::<HashSet<_>>()
                    .len();
                let pressure = if new_store && store_count >= MAX_CACHED_WORKSPACE_STORES {
                    format!(
                        "cached workflow workspace store capacity ({MAX_CACHED_WORKSPACE_STORES}) reached"
                    )
                } else if stores.len() + new_aliases > MAX_CACHED_WORKSPACE_ALIASES {
                    format!(
                        "cached workflow workspace alias capacity ({MAX_CACHED_WORKSPACE_ALIASES}) reached"
                    )
                } else {
                    break;
                };
                if !reclaim_idle_store(stores, CachePressure::Slots) {
                    return Err(SkillError::Storage(pressure));
                }
            }
            if let Some(store) = stores.get(&workspace).cloned() {
                stores.insert(requested_workspace, store.clone());
                return Ok(store);
            }
        }
        let store = self.new_scoped_store(
            SkillStoreConfig {
                skills_dir: self.config.skills_dir.clone(),
                project_dir: Some(workspace.clone()),
                active_mode: self.config.active_mode.clone(),
            },
            None,
            Some(workspace.clone()),
        );
        self.load_scoped_store(&store).await?;
        let scope = format!("workspace:{:016x}", stable_workspace_hash(&workspace));
        self.start_scoped_store(&store, Some(scope));
        let mut scoped = self.scoped_stores.write().await;
        scoped.workspaces.insert(workspace, store.clone());
        scoped.workspaces.insert(requested_workspace, store.clone());
        Ok(store)
    }

    /// Resolve one stable Project-home publication with an optional current
    /// workspace overlay.
    ///
    /// Precedence is builtin < global/user < Project home < workspace. The
    /// project id is used only for opaque diagnostics/cache identity; no
    /// filesystem path is exposed through catalog events.
    pub async fn skill_store_for_project_workspace(
        &self,
        project_id: &bamboo_domain::ProjectId,
        project_home: &Path,
        workspace: Option<&Path>,
    ) -> SkillResult<std::sync::Arc<SkillStore>> {
        let project_home = tokio::fs::canonicalize(project_home).await?;
        let workspace = match workspace {
            Some(workspace) => Some(tokio::fs::canonicalize(workspace).await?),
            None => None,
        };
        let key = (
            project_id.to_string(),
            project_home.clone(),
            workspace.clone(),
        );
        if let Some(store) = self.scoped_stores.read().await.projects.get(&key).cloned() {
            return Ok(store);
        }

        let _admission = self.retained_budget.scoped_admission.write().await;
        {
            let mut scoped = self.scoped_stores.write().await;
            let stores = &mut scoped.projects;
            if let Some(store) = stores.get(&key) {
                return Ok(store.clone());
            }
            while stores.len() >= MAX_CACHED_WORKSPACE_STORES {
                if !reclaim_idle_store(stores, CachePressure::Slots) {
                    return Err(SkillError::Storage(format!(
                        "cached Project/workspace store capacity ({MAX_CACHED_WORKSPACE_STORES}) reached"
                    )));
                }
            }
        }

        let store = self.new_scoped_store(
            SkillStoreConfig {
                skills_dir: self.config.skills_dir.clone(),
                project_dir: None,
                active_mode: self.config.active_mode.clone(),
            },
            Some(project_home),
            workspace.clone(),
        );
        self.load_scoped_store(&store).await?;

        let scope = match workspace.as_deref() {
            Some(workspace) => format!(
                "project:{}:workspace:{:016x}",
                project_id,
                stable_workspace_hash(workspace)
            ),
            None => format!("project:{project_id}"),
        };
        self.start_scoped_store(&store, Some(scope));
        self.scoped_stores
            .write()
            .await
            .projects
            .insert(key, store.clone());
        Ok(store)
    }

    pub(crate) async fn cached_workspace_stores(&self) -> Vec<std::sync::Arc<SkillStore>> {
        let scoped = self.scoped_stores.read().await;
        let mut seen = HashSet::new();
        scoped
            .workspaces
            .values()
            .chain(scoped.projects.values())
            .filter(|store| seen.insert(store.store_token))
            .cloned()
            .collect()
    }

    async fn cached_dependent_stores(&self) -> Vec<std::sync::Arc<SkillStore>> {
        let scoped = self.scoped_stores.read().await;
        let mut seen = HashSet::new();
        scoped
            .modes
            .values()
            .chain(scoped.workspaces.values())
            .chain(scoped.projects.values())
            .filter(|store| seen.insert(store.store_token))
            .cloned()
            .collect()
    }

    /// Publish a global Workflow source mutation synchronously to every cached
    /// catalog view. Workspace, Project/workspace, and mode stores own
    /// independent immutable snapshots; relying on their filesystem watchers
    /// would leave the mutating request with a stale same-session read and has
    /// a registration window in which the event can be lost entirely.
    pub async fn reload_global_workflow_views(&self) -> SkillResult<()> {
        self.reload().await?;
        let mut pending = self.cached_dependent_stores().await;
        let mut visited = HashSet::new();
        while let Some(store) = pending.pop() {
            if !visited.insert(store.store_token) {
                continue;
            }
            store.reload().await?;
            pending.extend(store.cached_dependent_stores().await);
        }
        Ok(())
    }

    /// Refresh derived views after a committed legacy Workflow mutation.
    /// Return a revision only once the refresh has completed.
    pub async fn refresh_legacy_workflow_views_after_commit(&self) -> Option<u64> {
        match self.reload_global_workflow_views().await {
            Ok(()) => Some(self.workflow_catalog_snapshot().await.revision),
            Err(error) => {
                tracing::warn!(%error, "Legacy Workflow committed with a catalog refresh error");
                None
            }
        }
    }

    /// Resolve an isolated catalog view for a specific session workspace without changing the
    /// server-wide snapshot or consulting the server process current directory.
    pub async fn workflow_catalog_for_workspace(
        &self,
        workspace: &Path,
    ) -> SkillResult<WorkflowCatalogSnapshot> {
        Ok(self
            .skill_store_for_workspace(workspace)
            .await?
            .workflow_catalog_snapshot()
            .await)
    }

    fn normalize_catalog_watch_root(&self, path: &Path) -> PathBuf {
        let mut cursor = path.to_path_buf();
        let mut missing = Vec::new();
        loop {
            if let Ok(mut canonical) = std::fs::canonicalize(&cursor) {
                for component in missing.iter().rev() {
                    canonical.push(component);
                }
                self.watcher_counters
                    .registration_canonicalizations
                    .fetch_add(1, Ordering::Relaxed);
                return canonical;
            }
            let Some(name) = cursor.file_name().map(|name| name.to_os_string()) else {
                return lexical_normalize_path(path);
            };
            missing.push(name);
            if !cursor.pop() {
                return lexical_normalize_path(path);
            }
            if cursor.as_os_str().is_empty() {
                cursor.push(".");
            }
        }
    }

    /// Catalog sources and structural containers, normalized once when the
    /// native watcher is registered. Event filtering remains purely lexical.
    fn catalog_watch_plan(&self) -> CatalogWatchPlan {
        let mut raw_roots: BTreeSet<PathBuf> = self
            .discovery_dirs_for_mode(None)
            .into_iter()
            .map(|source| source.dir)
            .collect();
        if let Some(root) = &self.retained_budget.linked_library_root {
            raw_roots.insert(root.path().to_path_buf());
        }
        let plugins_root = Self::plugins_root_dir(&self.config.skills_dir);
        raw_roots.insert(plugins_root);
        if let Some(data_dir) = self.config.skills_dir.parent() {
            raw_roots.insert(data_dir.join("workflows"));
        }
        if let Some(workspace) = self.workspace_overlay_dir.as_ref() {
            raw_roots.insert(workspace.join(".bamboo").join("workflows"));
        }

        let mut raw_containers = BTreeSet::new();
        if let Some(workspace) = self.workspace_overlay_dir.as_ref() {
            raw_containers.insert(workspace.join(".bamboo"));
        }
        if self.config.skills_dir == bamboo_config::paths::bamboo_dir().join("skills") {
            if let Some(agents_skills) = bamboo_config::paths::agents_skills_dir() {
                if let Some(agents_root) = agents_skills.parent() {
                    raw_containers.insert(agents_root.to_path_buf());
                }
            }
        }

        let catalog_roots: Vec<_> = raw_roots
            .into_iter()
            .map(|path| self.normalize_catalog_watch_root(&path))
            .collect();
        let mut container_paths: BTreeSet<_> = raw_containers
            .into_iter()
            .map(|path| self.normalize_catalog_watch_root(&path))
            .collect();
        // If more than the catalog leaf is missing (for example an as-yet
        // uncreated project home), retain each missing intermediate directory
        // as an exact structural trigger. This advances the shallow watch one
        // level at a time without treating unrelated siblings as catalog churn.
        for root in &catalog_roots {
            let mut parent = root.parent();
            while let Some(path) = parent {
                if path.is_dir() {
                    break;
                }
                container_paths.insert(path.to_path_buf());
                parent = path.parent();
            }
        }

        CatalogWatchPlan {
            catalog_roots,
            container_paths: container_paths.into_iter().collect(),
        }
    }

    #[cfg(test)]
    pub(crate) fn watcher_activity(&self) -> SkillWatcherActivity {
        self.watcher_counters.snapshot()
    }

    #[cfg(test)]
    fn subscribe_processed_watcher_batches(
        &self,
    ) -> tokio::sync::broadcast::Receiver<ProcessedWatcherBatch> {
        self.processed_watcher_batches.subscribe()
    }

    #[cfg(test)]
    fn subscribe_watcher_test_state(&self) -> tokio::sync::watch::Receiver<SkillWatcherTestState> {
        self.watcher_test_state.subscribe()
    }

    #[cfg(test)]
    fn watcher_test_state(&self) -> SkillWatcherTestState {
        self.watcher_test_state.borrow().clone()
    }

    #[cfg(test)]
    pub(crate) async fn wait_for_initial_catalog_watch(&self) {
        let mut state = self.watcher_test_state.subscribe();
        let readiness = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            state.wait_for(|state| {
                matches!(
                    state.phase,
                    SkillWatcherTestPhase::Ready | SkillWatcherTestPhase::Failed
                )
            }),
        )
        .await
        .expect("initial Skill catalog watch completed")
        .unwrap();
        assert_eq!(readiness.phase, SkillWatcherTestPhase::Ready);
    }

    fn report_watcher_failure(&self, error: &notify::Error) {
        #[cfg(test)]
        self.watcher_test_state.send_replace(SkillWatcherTestState {
            phase: SkillWatcherTestPhase::Failed,
            registrations: Vec::new(),
            failure: Some(error.to_string()),
        });
        tracing::warn!(%error, "Skill catalog watcher unavailable");
        self.watcher_started.store(false, Ordering::SeqCst);
    }

    fn report_watcher_reload(&self, result: SkillResult<usize>) -> bool {
        match result {
            Ok(_) => {
                self.watcher_counters
                    .reloads
                    .fetch_add(1, Ordering::Relaxed);
                false
            }
            Err(error) => {
                self.watcher_counters
                    .reload_failures
                    .fetch_add(1, Ordering::Relaxed);
                let deferred = matches!(
                    &error,
                    SkillError::Io(source)
                        if SourceBudgetExhausted::from_io(source)
                            == Some(SourceBudgetExhausted::TemporaryHandles)
                );
                if deferred {
                    tracing::debug!(%error, "Live skill catalog reload deferred");
                } else {
                    tracing::warn!("Live skill catalog reload failed: {error}");
                }
                deferred
            }
        }
    }

    async fn reload_from_catalog_watch(
        store: &Weak<Self>,
        admission: &RwLock<()>,
        exclusive: bool,
        conditional: bool,
    ) -> bool {
        // An idle scope must remain reclaimable while a watcher waits for
        // admission. Registration catch-up also excludes concurrent budget
        // reclamation while it holds a scoped store.
        let reload = async {
            let Some(store) = store.upgrade() else {
                return false;
            };
            store.report_watcher_reload(store.reload_with_admission(conditional).await)
        };
        if exclusive {
            let _admission = admission.write().await;
            reload.await
        } else {
            let _admission = admission.read().await;
            reload.await
        }
    }

    /// Start an OS-backed catalog watcher. Existing catalog directories alone
    /// are recursive; their nearest existing parents are shallow anchors that
    /// let missing roots be created and dynamically rebound. Raw events enter a
    /// bounded queue, coalesce to a trailing-edge batch, and only then undergo
    /// lexical filtering. Queue overflow marks the batch dirty and forces a
    /// conservative full reload rather than losing a relevant change.
    pub fn start_live_reload(self: &std::sync::Arc<Self>) {
        if self.watcher_started.swap(true, Ordering::SeqCst) {
            return;
        }
        #[cfg(test)]
        self.watcher_test_state.send_replace(SkillWatcherTestState {
            phase: SkillWatcherTestPhase::Starting,
            registrations: Vec::new(),
            failure: None,
        });
        let weak = Arc::downgrade(self);
        let admission = self.retained_budget.scoped_admission.clone();
        let scoped = self.root_scoped_stores.is_some();
        let store_token = self.store_token;
        let plan = Arc::new(self.catalog_watch_plan());
        let counters = self.watcher_counters.clone();
        let overflow_dirty = Arc::new(AtomicBool::new(false));
        let callback_overflow = overflow_dirty.clone();
        let callback_counters = counters.clone();
        #[cfg(test)]
        let processed_watcher_batches = self.processed_watcher_batches.clone();
        let (sender, mut receiver) = tokio::sync::mpsc::channel::<notify::Result<notify::Event>>(
            SKILL_WATCH_CHANNEL_CAPACITY,
        );
        #[cfg(test)]
        let registration_hook = self.watcher_registration_hook.lock().unwrap().take();
        let create_watcher = move || {
            #[cfg(test)]
            if let Some(hook) = registration_hook {
                hook()?;
            }
            notify::recommended_watcher(move |event: notify::Result<notify::Event>| {
                if sender.is_closed() {
                    return;
                }
                callback_counters
                    .received_events
                    .fetch_add(1, Ordering::Relaxed);
                if event
                    .as_ref()
                    .is_ok_and(|event| !watcher_event_can_change_catalog(event))
                {
                    callback_counters
                        .rejected_events
                        .fetch_add(1, Ordering::Relaxed);
                    return;
                }
                match sender.try_send(event) {
                    Ok(()) => {}
                    Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                        callback_counters
                            .overflowed_events
                            .fetch_add(1, Ordering::Relaxed);
                        callback_overflow.store(true, Ordering::Release);
                    }
                    Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {}
                }
            })
        };
        #[cfg(test)]
        let watcher_test_state = self.watcher_test_state.clone();
        let mut lifetime = self.watcher_lifetime.subscribe();

        tokio::spawn(async move {
            let run = async {
                let (watcher, readiness) =
                    CatalogWatcher::start(create_watcher, plan.clone(), counters.clone()).await?;
                #[cfg(test)]
                let registered = readiness.registrations;
                #[cfg(not(test))]
                let _ = readiness;
                #[cfg(test)]
                watcher_test_state
                    .send_modify(|state| state.phase = SkillWatcherTestPhase::Reconciling);
                let (request_retry, mut retry_requests) = tokio::sync::watch::channel(());
                let reload = async |exclusive, conditional| {
                    if Self::reload_from_catalog_watch(&weak, &admission, exclusive, conditional)
                        .await
                    {
                        request_retry.send_replace(());
                    }
                };
                // Reconcile edits since the startup snapshot, including changes
                // made while the OS was still registering the watch.
                reload(scoped, false).await;
                #[cfg(test)]
                if weak.strong_count() != 0 {
                    publish_watcher_test_state(
                        &watcher_test_state,
                        SkillWatcherTestPhase::Ready,
                        &registered,
                        None,
                    );
                }
                // One coalesced rebind signal per store. Native registration can
                // stall without preventing edits at already-watched roots from
                // reaching the catalog.
                let (request_rebind, mut rebind_requests) = tokio::sync::watch::channel(());
                let apply_registrations = async {
                    while rebind_requests.changed().await.is_ok() {
                        let readiness = watcher.reconcile(plan.clone()).await?;
                        // Existing roots can publish edits independently of this
                        // reply. Catch up any changes in newly attached roots.
                        if readiness.changed {
                            reload(scoped, false).await;
                        }
                        #[cfg(test)]
                        publish_watcher_test_state(
                            &watcher_test_state,
                            SkillWatcherTestPhase::Ready,
                            &readiness.registrations,
                            None,
                        );
                    }
                    Ok::<(), notify::Error>(())
                };
                let apply_events = async {
                    while let Some(first) = receiver.recv().await {
                        let mut batch = vec![first];
                        let quiet = tokio::time::sleep(SKILL_WATCH_QUIET_PERIOD);
                        let maximum = tokio::time::sleep(SKILL_WATCH_MAX_BATCH);
                        tokio::pin!(quiet);
                        tokio::pin!(maximum);
                        loop {
                            tokio::select! {
                                maybe = receiver.recv() => match maybe {
                                    Some(event) => {
                                        batch.push(event);
                                        quiet.as_mut().reset(
                                            tokio::time::Instant::now() + SKILL_WATCH_QUIET_PERIOD,
                                        );
                                    }
                                    None => break,
                                },
                                _ = &mut quiet => break,
                                _ = &mut maximum => break,
                            }
                        }

                        counters
                            .coalesced_events
                            .fetch_add(batch.len().saturating_sub(1) as u64, Ordering::Relaxed);
                        let overflowed = overflow_dirty.swap(false, Ordering::AcqRel);
                        let mut relevant = overflowed;
                        let mut force = overflowed;
                        let mut rejected = 0u64;
                        #[cfg(test)]
                        let mut observed_paths = Vec::new();
                        for event in batch {
                            match event {
                                Ok(event) => {
                                    let event_relevant = event.paths.iter().any(|path| {
                                        plan.is_relevant(&lexical_normalize_path(path))
                                    });
                                    #[cfg(test)]
                                    observed_paths.extend(
                                        event.paths.iter().map(|path| lexical_normalize_path(path)),
                                    );
                                    relevant |= event_relevant;
                                    rejected += u64::from(!event_relevant);
                                }
                                Err(error) => {
                                    // A backend error can mean the native watcher lost
                                    // events or a registration. Reconcile registrations
                                    // and publish one conservative full snapshot.
                                    force = true;
                                    relevant = true;
                                    tracing::warn!("Skill catalog watcher error: {error}");
                                }
                            }
                        }
                        #[cfg(test)]
                        let processed_batch = ProcessedWatcherBatch {
                            paths: observed_paths,
                            relevant,
                        };
                        counters
                            .rejected_events
                            .fetch_add(rejected, Ordering::Relaxed);

                        if relevant {
                            request_rebind.send_replace(());
                            reload(false, !force).await;
                        }
                        #[cfg(test)]
                        let _ = processed_watcher_batches.send(processed_batch);
                        let activity = counters.snapshot();
                        tracing::debug!(
                            store_token,
                            watcher_received = activity.received_events,
                            watcher_rejected = activity.rejected_events,
                            watcher_coalesced = activity.coalesced_events,
                            watcher_overflowed = activity.overflowed_events,
                            watcher_reloads = activity.reloads,
                            watcher_reload_failures = activity.reload_failures,
                            watcher_registration_canonicalizations =
                                activity.registration_canonicalizations,
                            watcher_event_canonicalizations = 0,
                            watcher_rebinds = activity.watch_rebinds,
                            "skill watcher batch processed"
                        );
                    }
                };
                let apply_deferred_reloads = async {
                    while retry_requests.changed().await.is_ok() {
                        let mut delay = SKILL_WATCH_QUIET_PERIOD;
                        loop {
                            // Keep one pending reconciliation while admission is
                            // released and the watcher continues collecting events.
                            tokio::time::sleep(delay).await;
                            drop(retry_requests.borrow_and_update());
                            if !Self::reload_from_catalog_watch(&weak, &admission, scoped, false)
                                .await
                            {
                                break;
                            }
                            delay = (delay * 2).min(SKILL_WATCH_MAX_RETRY_DELAY);
                        }
                    }
                };
                tokio::select! {
                    () = apply_events => Ok(()),
                    outcome = apply_registrations => outcome,
                    () = apply_deferred_reloads => Ok(()),
                }
            };
            let outcome = tokio::select! {
                outcome = run => outcome,
                _ = lifetime.changed() => Ok(()),
            };
            if let Err(error) = &outcome {
                tokio::select! {
                    _admission = admission.read() => {
                        if let Some(store) = weak.upgrade() {
                            store.report_watcher_failure(error);
                        }
                    }
                    _ = lifetime.changed() => {}
                }
            }
            #[cfg(test)]
            if outcome.is_ok() {
                watcher_test_state
                    .send_modify(|state| state.phase = SkillWatcherTestPhase::Stopped);
            }
        });
    }

    /// Create built-in skills on disk.
    ///
    /// Generates default skills that ship with Bamboo (e.g., skill-creator).
    /// For each built-in skill, this method:
    /// 1. Loads built-in skill bundles from compile-time embedded files.
    /// 2. Writes the skill definition to disk (overwriting previous built-in content).
    /// 3. Writes bundled files (scripts/references/assets/agents/etc.) under each skill dir.
    /// 4. Sets executable permissions on Unix systems.
    ///
    /// # Returns
    ///
    /// `Ok(())` on success.
    ///
    /// # Errors
    ///
    /// Returns `SkillError` if file operations fail.
    async fn create_builtin_skills(&self) -> SkillResult<()> {
        let builtin_skills_dir = Self::builtin_skills_dir(&self.config.skills_dir);
        ensure_skills_dir(&builtin_skills_dir).await?;
        for bundle in load_builtin_skill_bundles()? {
            if archive_exact_legacy_materialization(&self.config.skills_dir, &bundle).await? {
                info!(
                    "Archived exact legacy builtin materialization '{}' before using versioned storage",
                    bundle.skill.id
                );
            }
            let skill_id = bundle.skill.id.clone();
            write_skill_file(&builtin_skills_dir, &bundle.skill).await?;

            for (relative_path, content) in bundle.files {
                let full_path = builtin_skills_dir.join(&skill_id).join(&relative_path);
                if let Some(parent) = full_path.parent() {
                    tokio::fs::create_dir_all(parent).await?;
                }
                tokio::fs::write(&full_path, content).await?;
                // Make script files executable on Unix
                #[cfg(unix)]
                {
                    if relative_path.starts_with("scripts/") {
                        use std::os::unix::fs::PermissionsExt;
                        let mut perms = tokio::fs::metadata(&full_path).await?.permissions();
                        perms.set_mode(0o755);
                        tokio::fs::set_permissions(&full_path, perms).await?;
                    }
                }
            }
        }

        Ok(())
    }

    /// Reload skills from disk into the in-memory cache.
    ///
    /// This is useful when skills have been modified on disk and you want
    /// to pick up the changes without restarting the application.
    ///
    /// # Returns
    ///
    /// The number of skills loaded.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// // After editing a skill file externally
    /// let count = store.reload().await?;
    /// println!("Loaded {} skills", count);
    /// ```
    pub async fn reload(&self) -> SkillResult<usize> {
        self.reload_from_disk(false).await
    }

    /// Reconcile an opted-in Library before an ordinary management read.
    ///
    /// Native registration or delivery can stall. Coalesce list and detail
    /// requests for one watcher batch after each scan, including failures.
    /// No idle work, legacy migration or changes to active Skill pins.
    pub async fn refresh_linked_listing(&self) -> SkillResult<()> {
        if !self.linked_bundles_enabled() {
            return Ok(());
        }
        let mut last = self.linked_listing.lock().await;
        if let Some((finished, success)) = *last {
            if finished.elapsed() < SKILL_WATCH_MAX_BATCH {
                return if success {
                    Ok(())
                } else {
                    Err(SkillError::Storage(
                        "linked Skill listing unavailable".into(),
                    ))
                };
            }
        }
        let result = self.refresh_listing_without_migration().await;
        *last = Some((tokio::time::Instant::now(), result.is_ok()));
        result
    }

    /// Rescan every source without copying legacy definitions into Skill bundles.
    /// Import checks need a fresh listing even when a watcher event is pending.
    pub async fn refresh_listing_without_migration(&self) -> SkillResult<()> {
        let _admission = self.retained_budget.scoped_admission.read().await;
        let _reload = self.reload_lock.lock().await;
        self.load_locked(Some(self)).await.map(|_| ())
    }

    /// Refresh before a read, reusing the catalog only when all observed inputs
    /// still match. Discovery errors propagate to the caller.
    pub async fn refresh_current(&self) -> SkillResult<usize> {
        self.reload_from_disk(true).await
    }

    async fn reload_from_disk(&self, conditional: bool) -> SkillResult<usize> {
        let _admission = self.retained_budget.scoped_admission.read().await;
        self.reload_with_admission(conditional).await
    }

    async fn reload_with_admission(&self, conditional: bool) -> SkillResult<usize> {
        let _reload_guard = self.reload_lock.lock().await;
        self.load_observed(Some(self), conditional, true).await
    }

    fn legacy_workflows_dir(&self) -> PathBuf {
        self.config
            .skills_dir
            .parent()
            .map(|parent| parent.join("workflows"))
            .unwrap_or_else(|| PathBuf::from("workflows"))
    }

    /// A legacy YAML definition without a bundle can acquire one on the
    /// next reload. Reserve its declared ID even if its filename differs.
    pub async fn has_legacy_yaml_workflow(&self, id: &str) -> bool {
        crate::legacy::diagnose_legacy_yaml_workflows(&self.legacy_workflows_dir())
            .await
            .iter()
            .any(|entry| entry.workflow_id.as_deref() == Some(id))
    }

    async fn migrate_before_reload(&self) {
        let workflows_dir = self.legacy_workflows_dir();
        for diagnostic in
            crate::legacy::migrate_legacy_yaml_workflows(&workflows_dir, &self.config.skills_dir)
                .await
        {
            if !diagnostic.can_map_to_bundle {
                tracing::warn!("Legacy YAML migration: {}", diagnostic.message);
            }
        }
    }

    /// Remove a legacy workflow source and, when present, only the historical
    /// adapter bundle whose metadata confirms ownership by that source.
    /// Same-id ordinary or explicitly migrated Skills are never removed.
    pub async fn remove_legacy_workflow(&self, source: &Path, id: &str) -> SkillResult<bool> {
        let reload_guard = self.reload_lock.lock().await;
        let removed_bundle =
            crate::legacy::remove_legacy_markdown_bundle(source, &self.config.skills_dir, id)
                .await?;
        if let Err(error) = tokio::fs::remove_file(source).await {
            // Restore the owned bundle when the authoritative source could not
            // be removed, so callers never observe a silent partial deletion.
            if removed_bundle {
                if let Ok(body) = tokio::fs::read_to_string(source).await {
                    let _ = crate::legacy::sync_legacy_markdown_bundle(
                        source,
                        &self.config.skills_dir,
                        id,
                        &body,
                    )
                    .await;
                }
            }
            return Err(error.into());
        }
        drop(reload_guard);
        let _ = self.refresh_legacy_workflow_views_after_commit().await;
        Ok(true)
    }

    /// List all skills with optional filtering.
    ///
    /// Returns a sorted list of skills matching the specified filter criteria.
    /// Optionally refreshes the cache from disk before listing.
    ///
    /// # Arguments
    ///
    /// * `filter` - Optional filter criteria.
    /// * `refresh` - If true, reload skills from disk before listing.
    ///
    /// # Returns
    ///
    /// A vector of matching skills, sorted alphabetically by name.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// // List skills matching a search query, refreshing from disk
    /// let filter = SkillFilter::new().with_search("dashboard");
    /// let skills = store.list_skills(Some(filter), true).await;
    /// ```
    pub async fn list_skills(
        &self,
        filter: Option<SkillFilter>,
        refresh: bool,
    ) -> Vec<SkillDefinition> {
        self.skills_and_catalog_snapshot(filter, refresh).await.0
    }

    /// Clone the visible Skills and their activation policy catalog while
    /// holding one publication read lock. API callers can therefore never
    /// combine generation N definitions with generation N+1 identity data.
    pub async fn skills_and_catalog_snapshot(
        &self,
        filter: Option<SkillFilter>,
        refresh: bool,
    ) -> (Vec<SkillDefinition>, WorkflowCatalogSnapshot) {
        let (skills, catalog, _) = self
            .skills_catalog_and_quality_snapshot(filter, refresh)
            .await;
        (skills, catalog)
    }

    /// Read management quality from the same publication as the definitions and catalog.
    pub async fn skills_catalog_and_quality_snapshot(
        &self,
        filter: Option<SkillFilter>,
        refresh: bool,
    ) -> (
        Vec<SkillDefinition>,
        WorkflowCatalogSnapshot,
        Arc<HashMap<SkillId, SkillQuality>>,
    ) {
        // Optionally reload from disk to pick up new/updated skills
        if refresh {
            if let Err(e) = self.refresh_current().await {
                tracing::warn!("Failed to reload skills: {}", e);
            }
        }

        let _snapshot_guard = self.snapshot_publish_lock.read().await;
        let skills = self.skills.read().await;
        let publication = self.skill_catalog.read().await;

        let mut result: Vec<SkillDefinition> = skills
            .values()
            .filter(|skill| match &filter {
                Some(active_filter) => active_filter.matches(skill),
                None => true,
            })
            .cloned()
            .collect();

        result.sort_by_key(|s| s.name.clone());
        (
            result,
            publication.snapshot.clone(),
            publication.quality.clone(),
        )
    }

    /// List skills with an optional mode override (without mutating in-memory cache).
    pub async fn list_skills_for_mode(
        &self,
        filter: Option<SkillFilter>,
        mode_override: Option<&str>,
    ) -> Vec<SkillDefinition> {
        let (skills, _) = match self.resolve_skills_maps_for_mode(mode_override).await {
            Ok(maps) => maps,
            Err(error) => {
                tracing::warn!(
                    "Failed to resolve skills for mode {:?}: {}",
                    mode_override,
                    error
                );
                return Vec::new();
            }
        };

        let mut result: Vec<SkillDefinition> = skills
            .values()
            .filter(|skill| match &filter {
                Some(active_filter) => active_filter.matches(skill),
                None => true,
            })
            .cloned()
            .collect();
        result.sort_by_key(|s| s.name.clone());
        result
    }

    /// Get a single skill by its ID.
    ///
    /// Retrieves a skill from the in-memory cache by its unique identifier.
    ///
    /// # Arguments
    ///
    /// * `id` - The skill ID (e.g., "skill-creator").
    ///
    /// # Returns
    ///
    /// The matching `SkillDefinition` if found.
    ///
    /// # Errors
    ///
    /// Returns `SkillError::NotFound` if no skill matches the given ID.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// let skill = store.get_skill("my-skill").await?;
    /// println!("Description: {}", skill.description);
    /// ```
    pub async fn get_skill(&self, id: &str) -> SkillResult<SkillDefinition> {
        let _snapshot_guard = self.snapshot_publish_lock.read().await;
        let skills = self.skills.read().await;
        skills
            .get(id)
            .cloned()
            .ok_or_else(|| SkillError::NotFound(id.to_string()))
    }

    /// Get a skill by id with an optional mode override.
    pub async fn get_skill_for_mode(
        &self,
        id: &str,
        mode_override: Option<&str>,
    ) -> SkillResult<SkillDefinition> {
        if mode_override.is_none() {
            return self.get_skill(id).await;
        }

        let (skills, _) = self.resolve_skills_maps_for_mode(mode_override).await?;
        skills
            .get(id)
            .cloned()
            .ok_or_else(|| SkillError::NotFound(id.to_string()))
    }

    /// Resolve the definition and resource root from one snapshot generation.
    pub async fn get_skill_with_root_for_mode(
        &self,
        id: &str,
        mode_override: Option<&str>,
    ) -> SkillResult<(SkillDefinition, PathBuf)> {
        if mode_override.is_some() {
            let (skills, roots) = self.resolve_skills_maps_for_mode(mode_override).await?;
            let skill = skills
                .get(id)
                .cloned()
                .ok_or_else(|| SkillError::NotFound(id.to_string()))?;
            let root = roots
                .get(id)
                .cloned()
                .ok_or_else(|| SkillError::NotFound(id.to_string()))?;
            return Ok((skill, root));
        }

        let _snapshot_guard = self.snapshot_publish_lock.read().await;
        let skill = self
            .skills
            .read()
            .await
            .get(id)
            .cloned()
            .ok_or_else(|| SkillError::NotFound(id.to_string()))?;
        let root = self
            .skill_roots
            .read()
            .await
            .get(id)
            .cloned()
            .ok_or_else(|| SkillError::NotFound(id.to_string()))?;
        Ok((skill, root))
    }

    /// Get the root directory path for a loaded skill.
    pub async fn get_skill_root(&self, id: &str) -> SkillResult<PathBuf> {
        let _snapshot_guard = self.snapshot_publish_lock.read().await;
        let roots = self.skill_roots.read().await;
        roots
            .get(id)
            .cloned()
            .ok_or_else(|| SkillError::NotFound(id.to_string()))
    }

    /// Get the immutable publication root for a Workflow identity. Legacy
    /// markdown adapters use the source file itself as this root.
    pub async fn get_workflow_root(&self, id: &str) -> SkillResult<PathBuf> {
        let _snapshot_guard = self.snapshot_publish_lock.read().await;
        self.workflow_roots
            .read()
            .await
            .get(id)
            .cloned()
            .ok_or_else(|| SkillError::NotFound(id.to_string()))
    }

    /// Resolve only a source-backed legacy Workflow command. Historical
    /// auto-imports and orchestration definitions intentionally have no
    /// command-palette content endpoint.
    pub async fn get_legacy_workflow_source(&self, id: &str) -> SkillResult<PathBuf> {
        let _snapshot_guard = self.snapshot_publish_lock.read().await;
        let catalog = self.catalog.read().await;
        let selectable = catalog.snapshot.entries.iter().any(|entry| {
            entry.id == id
                && entry.winner
                && entry.kind == WorkflowKind::Instruction
                && entry.status == WorkflowStatus::Valid
                && entry.migration_status == Some(LegacyWorkflowMigrationStatus::Available)
        });
        if !selectable {
            return Err(SkillError::NotFound(id.to_string()));
        }
        self.workflow_roots
            .read()
            .await
            .get(id)
            .cloned()
            .ok_or_else(|| SkillError::NotFound(id.to_string()))
    }

    /// Get the root directory path for a loaded skill with an optional mode override.
    pub async fn get_skill_root_for_mode(
        &self,
        id: &str,
        mode_override: Option<&str>,
    ) -> SkillResult<PathBuf> {
        if mode_override.is_none() {
            return self.get_skill_root(id).await;
        }

        let (_, roots) = self.resolve_skills_maps_for_mode(mode_override).await?;
        roots
            .get(id)
            .cloned()
            .ok_or_else(|| SkillError::NotFound(id.to_string()))
    }

    /// Create a new skill (not supported - read-only mode).
    ///
    /// Skills must be created by writing Markdown files directly to the
    /// skills directory. This method always returns an error.
    ///
    /// # Errors
    ///
    /// Always returns `SkillError::ReadOnly`.
    pub async fn create_skill(&self, _skill: SkillDefinition) -> SkillResult<SkillDefinition> {
        Err(SkillError::ReadOnly(
            "Skills are read-only and must be edited as Markdown files".to_string(),
        ))
    }

    /// Update an existing skill (not supported - read-only mode).
    ///
    /// Skills must be edited by modifying Markdown files directly.
    /// This method always returns an error.
    ///
    /// # Errors
    ///
    /// Always returns `SkillError::ReadOnly`.
    pub async fn update_skill(
        &self,
        _id: &str,
        _updates: SkillUpdate,
    ) -> SkillResult<SkillDefinition> {
        Err(SkillError::ReadOnly(
            "Skills are read-only and must be edited as Markdown files".to_string(),
        ))
    }

    /// Delete a skill (not supported - read-only mode).
    ///
    /// Skills must be deleted by removing their Markdown files directly.
    /// This method always returns an error.
    ///
    /// # Errors
    ///
    /// Always returns `SkillError::ReadOnly`.
    pub async fn delete_skill(&self, _id: &str) -> SkillResult<()> {
        Err(SkillError::ReadOnly(
            "Skills are read-only and must be edited as Markdown files".to_string(),
        ))
    }

    /// Enable a skill globally (not supported - read-only mode).
    ///
    /// Skill enablement is controlled outside this read-only store.
    /// This method always returns an error.
    ///
    /// # Errors
    ///
    /// Always returns `SkillError::ReadOnly`.
    pub async fn enable_skill_global(&self, _id: &str) -> SkillResult<()> {
        Err(SkillError::ReadOnly(
            "Skills are read-only and must be edited as Markdown files".to_string(),
        ))
    }

    /// Disable a skill globally (not supported - read-only mode).
    ///
    /// Skill enablement is controlled outside this read-only store.
    /// This method always returns an error.
    ///
    /// # Errors
    ///
    /// Always returns `SkillError::ReadOnly`.
    pub async fn disable_skill_global(&self, _id: &str) -> SkillResult<()> {
        Err(SkillError::ReadOnly(
            "Skills are read-only and must be edited as Markdown files".to_string(),
        ))
    }

    /// Enable a skill for a specific chat (not supported - read-only mode).
    ///
    /// Skill chat associations are managed externally, not through this API.
    /// This method always returns an error.
    ///
    /// # Errors
    ///
    /// Always returns `SkillError::ReadOnly`.
    pub async fn enable_skill_for_chat(&self, _skill_id: &str, _chat_id: &str) -> SkillResult<()> {
        Err(SkillError::ReadOnly(
            "Skills are read-only and must be edited as Markdown files".to_string(),
        ))
    }

    /// Disable a skill for a specific chat (not supported - read-only mode).
    ///
    /// Skill chat associations are managed externally, not through this API.
    /// This method always returns an error.
    ///
    /// # Errors
    ///
    /// Always returns `SkillError::ReadOnly`.
    pub async fn disable_skill_for_chat(&self, _skill_id: &str, _chat_id: &str) -> SkillResult<()> {
        Err(SkillError::ReadOnly(
            "Skills are read-only and must be edited as Markdown files".to_string(),
        ))
    }

    /// Get all skills from the cache.
    ///
    /// Returns all loaded skills, sorted alphabetically by name.
    /// This is a convenience method equivalent to `list_skills(None, false)`.
    ///
    /// # Returns
    ///
    /// A vector of all skills in the store.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// let skills = store.get_all_skills().await;
    /// println!("Total skills: {}", skills.len());
    /// ```
    pub async fn get_all_skills(&self) -> Vec<SkillDefinition> {
        let _snapshot_guard = self.snapshot_publish_lock.read().await;
        let mut skills: Vec<SkillDefinition> = self.skills.read().await.values().cloned().collect();
        skills.sort_by_key(|s| s.name.clone());
        skills
    }

    /// Get the path to the skills directory.
    ///
    /// Returns the configured directory where skill Markdown files are stored.
    ///
    /// # Returns
    ///
    /// Reference to the skills directory path.
    pub fn skills_dir(&self) -> &PathBuf {
        &self.config.skills_dir
    }

    /// Export skills to Markdown format.
    ///
    /// Renders one or more skills as Markdown documents with YAML frontmatter.
    /// Useful for creating backups or sharing skills.
    ///
    /// # Arguments
    ///
    /// * `skill_ids` - Optional list of skill IDs to export.
    ///   If `None`, exports all skills.
    ///
    /// # Returns
    ///
    /// A Markdown string containing all exported skills, separated by blank lines.
    ///
    /// # Errors
    ///
    /// Returns `SkillError` if Markdown rendering fails.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// // Export specific skills
    /// let markdown = store.export_to_markdown(
    ///     Some(vec!["skill-creator".to_string()])
    /// ).await?;
    /// println!("{}", markdown);
    ///
    /// // Export all skills
    /// let all_markdown = store.export_to_markdown(None).await?;
    /// ```
    pub async fn export_to_markdown(&self, skill_ids: Option<Vec<String>>) -> SkillResult<String> {
        let skills = self.skills.read().await;

        let selected_skills: Vec<&SkillDefinition> = match skill_ids {
            Some(ids) => ids.iter().filter_map(|id| skills.get(id)).collect(),
            None => skills.values().collect(),
        };

        let mut chunks = Vec::new();
        for skill in selected_skills {
            chunks.push(render_skill_markdown(skill)?);
        }

        Ok(chunks.join("\n\n"))
    }
}

impl Default for SkillStore {
    fn default() -> Self {
        Self::new(SkillStoreConfig::default())
    }
}

/// Update fields for skill modification.
///
/// This struct is used to specify which fields of a skill should be updated.
/// All fields are optional - only provided fields will be changed.
///
/// Note: This is currently not used as skills are read-only, but is kept
/// for future API compatibility and documentation purposes.
///
/// # Example
///
/// ```ignore
/// let update = SkillUpdate::new()
///     .with_name("New Name")
///     .with_description("Updated description")
///     .with_tool_refs(vec!["read_file".to_string()]);
/// ```
#[derive(Debug, Clone, Default)]
pub struct SkillUpdate {
    /// New name for the skill.
    pub name: Option<String>,

    /// New description for the skill.
    pub description: Option<String>,

    /// New prompt template for the skill.
    pub prompt: Option<String>,

    /// New list of tool references for the skill.
    pub tool_refs: Option<Vec<String>>,

    /// New license for the skill.
    pub license: Option<String>,

    /// New compatibility notes for the skill.
    pub compatibility: Option<String>,

    /// New metadata payload for the skill.
    pub metadata: Option<serde_json::Value>,
}

impl SkillUpdate {
    /// Create a new empty update struct.
    ///
    /// All fields will be `None`, indicating no changes.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the name field.
    ///
    /// # Arguments
    ///
    /// * `name` - The new name for the skill.
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Set the description field.
    ///
    /// # Arguments
    ///
    /// * `description` - The new description for the skill.
    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    /// Set the prompt field.
    ///
    /// # Arguments
    ///
    /// * `prompt` - The new prompt template for the skill.
    pub fn with_prompt(mut self, prompt: impl Into<String>) -> Self {
        self.prompt = Some(prompt.into());
        self
    }

    /// Set the tool references field.
    ///
    /// # Arguments
    ///
    /// * `tool_refs` - The new list of tool references for the skill.
    pub fn with_tool_refs(mut self, tool_refs: Vec<String>) -> Self {
        self.tool_refs = Some(tool_refs);
        self
    }

    /// Set the license field.
    ///
    /// # Arguments
    ///
    /// * `license` - The new license string for the skill.
    pub fn with_license(mut self, license: impl Into<String>) -> Self {
        self.license = Some(license.into());
        self
    }

    /// Set the compatibility field.
    ///
    /// # Arguments
    ///
    /// * `compatibility` - The new compatibility notes for the skill.
    pub fn with_compatibility(mut self, compatibility: impl Into<String>) -> Self {
        self.compatibility = Some(compatibility.into());
        self
    }

    /// Set the metadata field.
    ///
    /// # Arguments
    ///
    /// * `metadata` - The new metadata payload for the skill.
    pub fn with_metadata(mut self, metadata: serde_json::Value) -> Self {
        self.metadata = Some(metadata);
        self
    }
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::sync::Arc;

    use tokio::fs;

    use super::{
        lexical_normalize_path, ProcessedWatcherBatch, RetainedResourceBudget, SkillSnapshotLimits,
        SkillStore, SkillWatcherTestPhase,
    };
    use crate::store::builtin::{
        load_builtin_skill_bundles, BuiltinSkillBundle, WORKFLOW_BUILTINS,
    };
    use crate::store::storage::write_skill_file;
    use crate::store::storage::SkillDirectorySource;
    use crate::types::SkillStoreConfig;
    use crate::{SkillManager, WorkflowCatalogEventKind, WorkflowSource, WorkflowStatus};

    #[test]
    fn agents_skill_precedence_is_below_bamboo_global_and_above_plugin() {
        assert!(
            SkillStore::source_rank(SkillDirectorySource::Global)
                > SkillStore::source_rank(SkillDirectorySource::Agents)
        );
        assert!(
            SkillStore::source_rank(SkillDirectorySource::Agents)
                > SkillStore::source_rank(SkillDirectorySource::Plugin)
        );
    }

    async fn write_skill(
        skills_root: &Path,
        id: &str,
        description: &str,
        prompt: &str,
    ) -> std::io::Result<PathBuf> {
        let skill_dir = skills_root.join(id);
        fs::create_dir_all(&skill_dir).await?;
        let skill_file = skill_dir.join("SKILL.md");
        let content = format!(
            "---\nname: {id}\ndescription: {description}\n---\n{prompt}\n",
            id = id,
            description = description,
            prompt = prompt
        );
        fs::write(&skill_file, content).await?;
        Ok(skill_dir)
    }

    fn normalize_watcher_test_path(expected_path: &Path) -> PathBuf {
        let mut existing_prefix = expected_path;
        let mut missing_suffix = Vec::new();
        while !existing_prefix.exists() {
            if let Some(name) = existing_prefix.file_name() {
                missing_suffix.push(name.to_os_string());
            }
            existing_prefix = existing_prefix
                .parent()
                .expect("a watcher test path should have an existing ancestor");
        }
        let mut expected_path = std::fs::canonicalize(existing_prefix)
            .unwrap_or_else(|_| lexical_normalize_path(existing_prefix));
        for component in missing_suffix.iter().rev() {
            expected_path.push(component);
        }
        expected_path
    }

    fn watcher_test_diagnostics(
        store: &SkillStore,
        expected_event: &str,
        observed_batches: &[ProcessedWatcherBatch],
    ) -> String {
        let state = store.watcher_test_state();
        format!(
            "watcher_state={:?}; watcher_failure={:?}; actual_watched_paths={:?}; \
             watcher_activity={:?}; expected_event={expected_event}; observed_events={observed_batches:?}",
            state.phase,
            state.failure,
            state.registrations,
            store.watcher_activity(),
        )
    }

    async fn wait_for_watcher_registration(
        store: &SkillStore,
        expected_path: &Path,
        expected_mode: notify::RecursiveMode,
    ) {
        let expected_path = normalize_watcher_test_path(expected_path);
        let expected_event = format!(
            "watcher registration {:?} at {}",
            expected_mode,
            expected_path.display()
        );
        let mut states = store.subscribe_watcher_test_state();
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let state = states.borrow().clone();
                if state.phase == SkillWatcherTestPhase::Ready
                    && state
                        .registrations
                        .iter()
                        .any(|(path, mode)| path == &expected_path && *mode == expected_mode)
                {
                    return Ok(());
                }
                if matches!(
                    state.phase,
                    SkillWatcherTestPhase::Failed | SkillWatcherTestPhase::Stopped
                ) {
                    return Err(format!("watcher entered terminal phase {:?}", state.phase));
                }
                if states.changed().await.is_err() {
                    return Err("watcher readiness state channel closed".to_string());
                }
            }
        })
        .await;
        match outcome {
            Ok(Ok(())) => {}
            Ok(Err(reason)) => panic!(
                "watcher registration handshake failed: {reason}; {}",
                watcher_test_diagnostics(store, &expected_event, &[])
            ),
            Err(_) => panic!(
                "watcher registration handshake timed out; {}",
                watcher_test_diagnostics(store, &expected_event, &[])
            ),
        }
    }

    #[derive(Debug, Clone, Copy)]
    enum WatcherPathMatch {
        Exact,
        Touching,
    }

    async fn wait_for_processed_watcher_path(
        store: &SkillStore,
        batches: &mut tokio::sync::broadcast::Receiver<ProcessedWatcherBatch>,
        expected_path: &Path,
        path_match: WatcherPathMatch,
        expected_event: &str,
    ) -> (ProcessedWatcherBatch, Vec<ProcessedWatcherBatch>) {
        let expected_path = normalize_watcher_test_path(expected_path);
        let expected_event = format!("{expected_event} at {}", expected_path.display());
        let mut observed_batches = Vec::new();
        // macOS filesystem delivery and catalog reload can outlast five seconds
        // while the parallel suite creates many workspace stores.
        let timeout = if cfg!(target_os = "macos") {
            std::time::Duration::from_secs(30)
        } else {
            std::time::Duration::from_secs(5)
        };
        let outcome = tokio::time::timeout(timeout, async {
            loop {
                match batches.recv().await {
                    Ok(batch) => {
                        let matches = batch.paths.iter().any(|path| match path_match {
                            WatcherPathMatch::Exact => path == &expected_path,
                            WatcherPathMatch::Touching => {
                                path == &expected_path
                                    || path.starts_with(&expected_path)
                                    || expected_path.starts_with(path)
                            }
                        });
                        observed_batches.push(batch.clone());
                        if matches {
                            return Ok(batch);
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                        return Err(format!(
                            "watcher observation lagged by {skipped} processed batches"
                        ));
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        return Err(
                            "watcher stopped before processing the expected event".to_string()
                        );
                    }
                }
            }
        })
        .await;
        match outcome {
            Ok(Ok(batch)) => (batch, observed_batches),
            Ok(Err(reason)) => panic!(
                "watcher event observation failed: {reason}; {}",
                watcher_test_diagnostics(store, &expected_event, &observed_batches)
            ),
            Err(_) => panic!(
                "watcher event observation timed out; {}",
                watcher_test_diagnostics(store, &expected_event, &observed_batches)
            ),
        }
    }

    async fn assert_watcher_ready_and_delivering(
        store: &SkillStore,
        shallow_watch_root: &Path,
        probe_path: &Path,
    ) {
        wait_for_watcher_registration(
            store,
            shallow_watch_root,
            notify::RecursiveMode::NonRecursive,
        )
        .await;
        let mut batches = store.subscribe_processed_watcher_batches();
        fs::write(probe_path, b"watcher readiness probe")
            .await
            .expect("write watcher readiness probe");
        let (batch, observed_batches) = wait_for_processed_watcher_path(
            store,
            &mut batches,
            probe_path,
            WatcherPathMatch::Exact,
            "readiness probe write",
        )
        .await;
        // A probe can arrive in the same batch as initial catalog writes.
        let plan = store.catalog_watch_plan();
        assert!(!plan.is_relevant(&normalize_watcher_test_path(probe_path)));
        assert_eq!(
            batch.relevant,
            batch.paths.iter().any(|path| plan.is_relevant(path)),
            "{}",
            watcher_test_diagnostics(store, "readiness probe batch", &observed_batches)
        );
    }

    #[tokio::test]
    async fn watcher_publishes_an_edit_after_temporary_source_pressure_clears() {
        let temp = tempfile::tempdir().unwrap();
        let skills_root = temp.path().join("skills");
        let bundle = write_skill(&skills_root, "watched", "Managed skill", "Before")
            .await
            .unwrap();
        let store = Arc::new(SkillStore::new_with_source_limits(
            SkillStoreConfig {
                skills_dir: skills_root,
                ..Default::default()
            },
            crate::progressive::source::SourceLimits {
                temporary: 8,
                ..Default::default()
            },
        ));
        store.reload().await.unwrap();
        store.start_live_reload();
        store.wait_for_initial_catalog_watch().await;
        let before = store.skill_catalog_snapshot().await;
        let mut changes = store.subscribe_workflow_catalog();
        let mut batches = store.subscribe_processed_watcher_batches();
        let prior_failures = store.watcher_activity().reload_failures;
        let pool = store.source_pool();
        let used_slots = pool.occupy_temporary_handles();
        let main = bundle.join("SKILL.md");
        fs::write(
            &main,
            "---\nname: watched\ndescription: Managed skill\n---\nAfter\n",
        )
        .await
        .unwrap();

        let (batch, _) = wait_for_processed_watcher_path(
            &store,
            &mut batches,
            &main,
            WatcherPathMatch::Touching,
            "editing a Skill under temporary source pressure",
        )
        .await;
        assert!(batch.relevant);
        assert!(store.watcher_activity().reload_failures > prior_failures);
        assert_eq!(store.skill_catalog_snapshot().await, before);
        assert!(matches!(
            changes.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));

        drop(used_slots);
        let event = tokio::time::timeout(std::time::Duration::from_secs(10), changes.recv())
            .await
            .expect("the watcher publishes the pending edit after capacity returns")
            .unwrap();
        assert_eq!(event.kind, WorkflowCatalogEventKind::Changed);
        assert_eq!(store.get_skill("watched").await.unwrap().prompt, "After");
    }

    #[test]
    fn watcher_event_filter_rejects_non_mutating_access() {
        use notify::event::{AccessKind, DataChange, MetadataKind, ModifyKind};
        use notify::{Event, EventKind};

        let access = Event::new(EventKind::Access(AccessKind::Read));
        let access_time = Event::new(EventKind::Modify(ModifyKind::Metadata(
            MetadataKind::AccessTime,
        )));
        let content = Event::new(EventKind::Modify(ModifyKind::Data(DataChange::Content)));

        assert!(!super::watcher_event_can_change_catalog(&access));
        assert!(!super::watcher_event_can_change_catalog(&access_time));
        assert!(super::watcher_event_can_change_catalog(&content));
        assert!(super::watcher_event_can_change_catalog(&Event::new(
            EventKind::Any
        )));
    }

    fn orchestration_yaml(id: &str, revision: u64) -> String {
        format!(
            "workflow_schema: 1\nid: {id}\nrevision: {revision}\ninput_schema:\n  type: object\n  properties:\n    path:\n      type: string\n  required: [path]\n  additionalProperties: false\nsteps:\n  - id: inspect\n    type: tool\n    tool: read_file\n    args:\n      path:\n        from: args\n        pointer: /path\n    capabilities: [read]\n    output_schema:\n      type: object\n      additionalProperties: true\nplan:\n  type: step\n  step: inspect\nbudgets:\n  max_concurrency: 1\n  max_agents: 0\n  max_steps: 4\n  max_retries: 1\n  max_nesting_depth: 2\n  wall_time_ms: 10000\n"
        )
    }

    async fn materialize_legacy_builtin(skills_dir: &Path, bundle: &BuiltinSkillBundle) {
        write_skill_file(skills_dir, &bundle.skill)
            .await
            .expect("legacy SKILL.md");
        for (relative, bytes) in &bundle.files {
            let path = skills_dir.join(&bundle.skill.id).join(relative);
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent).await.expect("legacy parent");
            }
            fs::write(path, bytes).await.expect("legacy resource");
        }
    }

    #[tokio::test]
    async fn load_markdown_skills() {
        let directory = tempfile::tempdir().expect("tempdir");
        let skills_dir = directory.path().join("skills");
        fs::create_dir_all(&skills_dir).await.expect("create dir");

        let content = r#"---
name: test-skill
description: A test skill
allowed-tools:
  - read_file
---
Use this skill for testing.
"#;

        let skill_dir = skills_dir.join("test-skill");
        fs::create_dir_all(&skill_dir)
            .await
            .expect("create skill dir");
        let skill_file = skill_dir.join("SKILL.md");
        fs::write(&skill_file, content).await.expect("write");

        let config = SkillStoreConfig {
            skills_dir,
            ..Default::default()
        };
        let store = SkillStore::new(config);
        store.initialize().await.expect("initialize");

        let skills = store.list_skills(None, false).await;
        assert!(skills.iter().any(|skill| skill.id == "test-skill"));
        assert!(skills.iter().any(|skill| skill.id == "skill-creator"));
    }

    #[tokio::test]
    async fn create_builtin_skills_when_empty() {
        let directory = tempfile::tempdir().expect("tempdir");
        let config = SkillStoreConfig {
            skills_dir: directory.path().join("skills"),
            ..Default::default()
        };
        let store = SkillStore::new(config);
        store.initialize().await.expect("initialize");

        let skills = store.list_skills(None, false).await;
        assert!(skills.iter().any(|skill| skill.id == "skill-creator"));
        for removed in ["docx", "pdf", "pptx", "xlsx"] {
            assert!(skills.iter().all(|skill| skill.id != removed));
            assert!(!SkillStore::builtin_skills_dir(&store.config.skills_dir)
                .join(removed)
                .exists());
        }
    }

    #[tokio::test]
    async fn skill_builtins_are_versioned_instruction_catalog_entries() {
        let directory = tempfile::tempdir().expect("tempdir");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir: directory.path().join("skills"),
            ..Default::default()
        });
        store.initialize().await.expect("initialize");

        let catalog = store.skill_catalog_snapshot().await;
        for (id, automatic) in WORKFLOW_BUILTINS {
            let entry = catalog
                .entries
                .iter()
                .find(|entry| entry.id == id)
                .unwrap_or_else(|| panic!("missing {id} catalog entry"));
            assert_eq!(entry.source, WorkflowSource::Builtin);
            assert_eq!(entry.kind, crate::WorkflowKind::Instruction);
            assert_eq!(entry.status, WorkflowStatus::Valid);
            assert!(entry.revision > 0);
            let expected_version = if id == "review" { "3" } else { "1" };
            assert_eq!(entry.version, expected_version);
            assert_eq!(entry.invocation_policy["explicit"], true);
            assert_eq!(entry.invocation_policy["automatic"], automatic);
            assert_eq!(entry.argument_schema["type"], "object");
        }
    }

    #[tokio::test]
    async fn exact_legacy_builtin_is_migrated_and_cannot_shadow_versioned_builtin() {
        let directory = tempfile::tempdir().expect("tempdir");
        let skills_dir = directory.path().join("data/skills");
        let bundle = load_builtin_skill_bundles()
            .expect("builtin bundles")
            .into_iter()
            .find(|bundle| bundle.skill.id == "skill-creator")
            .expect("skill creator");
        materialize_legacy_builtin(&skills_dir, &bundle).await;

        let store = SkillStore::new(SkillStoreConfig {
            skills_dir: skills_dir.clone(),
            ..Default::default()
        });
        store.initialize().await.expect("initialize");
        assert!(
            !skills_dir.join("skill-creator").exists(),
            "only an exact legacy materialization may leave discovery"
        );
        let archive_parent = directory
            .path()
            .join("data/legacy-builtins-v1/skill-creator");
        let mut archives = fs::read_dir(&archive_parent)
            .await
            .expect("recoverable legacy archive");
        let archive = archives
            .next_entry()
            .await
            .expect("archive entry")
            .expect("one archived materialization")
            .path();
        assert!(archive.join("SKILL.md").exists());
        assert!(archives
            .next_entry()
            .await
            .expect("archive exhaustion")
            .is_none());

        let builtin_root = directory
            .path()
            .join("data/skills-builtin-v1/skill-creator");
        let mut upgraded = fs::read_to_string(builtin_root.join("SKILL.md"))
            .await
            .expect("versioned builtin");
        upgraded = upgraded.replacen(
            &format!("description: {}", bundle.skill.description),
            "description: upgraded embedded description",
            1,
        );
        fs::write(builtin_root.join("SKILL.md"), upgraded)
            .await
            .expect("simulate upgraded embedded bundle");
        store.reload().await.expect("reload upgraded builtin");

        assert_eq!(
            store
                .get_skill("skill-creator")
                .await
                .expect("builtin winner")
                .description,
            "upgraded embedded description"
        );
        assert_eq!(
            store
                .skill_catalog_snapshot()
                .await
                .entries
                .into_iter()
                .find(|entry| entry.id == "skill-creator")
                .expect("catalog entry")
                .source,
            WorkflowSource::Builtin
        );
    }

    #[tokio::test]
    async fn modified_legacy_builtin_is_preserved_as_user_override() {
        let directory = tempfile::tempdir().expect("tempdir");
        let skills_dir = directory.path().join("data/skills");
        let bundle = load_builtin_skill_bundles()
            .expect("builtin bundles")
            .into_iter()
            .find(|bundle| bundle.skill.id == "skill-creator")
            .expect("skill creator");
        materialize_legacy_builtin(&skills_dir, &bundle).await;
        let legacy_skill = skills_dir.join("skill-creator/SKILL.md");
        let mut customized = fs::read_to_string(&legacy_skill)
            .await
            .expect("legacy skill");
        customized.push_str("\nUser customization must survive.\n");
        fs::write(&legacy_skill, customized)
            .await
            .expect("customize legacy skill");

        let store = SkillStore::new(SkillStoreConfig {
            skills_dir: skills_dir.clone(),
            ..Default::default()
        });
        store.initialize().await.expect("initialize");

        assert!(legacy_skill.exists(), "customized user clone must remain");
        assert!(
            !directory
                .path()
                .join("data/legacy-builtins-v1/skill-creator")
                .exists(),
            "unproven user content must not be archived"
        );
        assert!(store
            .get_skill("skill-creator")
            .await
            .expect("user override")
            .prompt
            .contains("User customization must survive"));
        assert_eq!(
            store
                .skill_catalog_snapshot()
                .await
                .entries
                .into_iter()
                .find(|entry| entry.id == "skill-creator")
                .expect("catalog entry")
                .source,
            WorkflowSource::User
        );
        assert_eq!(
            store
                .get_skill_root("skill-creator")
                .await
                .expect("user root"),
            skills_dir.join("skill-creator")
        );
    }

    #[tokio::test]
    async fn project_skill_overrides_global_skill() {
        let directory = tempfile::tempdir().expect("tempdir");
        let data_dir = directory.path().join("data");
        let workspace_dir = directory.path().join("workspace");
        let global_skills_dir = data_dir.join("skills");
        let project_skills_dir = workspace_dir.join(".bamboo").join("skills");

        fs::create_dir_all(&global_skills_dir)
            .await
            .expect("create global skills dir");
        fs::create_dir_all(&project_skills_dir)
            .await
            .expect("create project skills dir");

        write_skill(
            &global_skills_dir,
            "override-skill",
            "global version",
            "Global prompt",
        )
        .await
        .expect("write global skill");
        let project_skill_root = write_skill(
            &project_skills_dir,
            "override-skill",
            "project version",
            "Project prompt",
        )
        .await
        .expect("write project skill");

        let config = SkillStoreConfig {
            skills_dir: global_skills_dir,
            project_dir: Some(workspace_dir),
            active_mode: None,
        };
        let store = SkillStore::new(config);
        store.initialize().await.expect("initialize");

        let skill = store
            .get_skill("override-skill")
            .await
            .expect("override skill must exist");
        assert_eq!(skill.description, "project version");

        let resolved_root = store
            .get_skill_root("override-skill")
            .await
            .expect("skill root");
        let resolved_root = fs::canonicalize(resolved_root)
            .await
            .expect("canonical resolved root");
        let expected_root = fs::canonicalize(project_skill_root)
            .await
            .expect("canonical expected root");
        assert_eq!(resolved_root, expected_root);
        let catalog = store.skill_catalog_snapshot().await;
        let entry = catalog
            .entries
            .iter()
            .find(|entry| entry.id == "override-skill")
            .expect("catalog entry");
        assert_eq!(entry.source, WorkflowSource::Workspace);
        assert_eq!(entry.shadowed_candidates.len(), 1);
        assert_eq!(entry.shadowed_candidates[0].source, WorkflowSource::User);
    }

    #[tokio::test]
    async fn mode_specific_skill_overrides_generic_for_same_source() {
        let directory = tempfile::tempdir().expect("tempdir");
        let data_dir = directory.path().join("data");
        let global_skills_dir = data_dir.join("skills");
        let global_mode_skills_dir = data_dir.join("skills-code");

        fs::create_dir_all(&global_skills_dir)
            .await
            .expect("create global skills dir");
        fs::create_dir_all(&global_mode_skills_dir)
            .await
            .expect("create global mode skills dir");

        write_skill(
            &global_skills_dir,
            "mode-target-skill",
            "generic version",
            "Generic prompt",
        )
        .await
        .expect("write generic skill");
        write_skill(
            &global_mode_skills_dir,
            "mode-target-skill",
            "mode version",
            "Mode prompt",
        )
        .await
        .expect("write mode skill");

        let config = SkillStoreConfig {
            skills_dir: global_skills_dir,
            project_dir: None,
            active_mode: Some("code".to_string()),
        };
        let store = SkillStore::new(config);
        store.initialize().await.expect("initialize");

        let skill = store
            .get_skill("mode-target-skill")
            .await
            .expect("mode-target-skill must exist");
        assert_eq!(skill.description, "mode version");
    }

    #[tokio::test]
    async fn mode_specific_skill_is_ignored_without_active_mode() {
        let directory = tempfile::tempdir().expect("tempdir");
        let data_dir = directory.path().join("data");
        let global_skills_dir = data_dir.join("skills");
        let global_mode_skills_dir = data_dir.join("skills-code");

        fs::create_dir_all(&global_skills_dir)
            .await
            .expect("create global skills dir");
        fs::create_dir_all(&global_mode_skills_dir)
            .await
            .expect("create global mode skills dir");

        write_skill(
            &global_skills_dir,
            "mode-target-skill",
            "generic version",
            "Generic prompt",
        )
        .await
        .expect("write generic skill");
        write_skill(
            &global_mode_skills_dir,
            "mode-target-skill",
            "mode version",
            "Mode prompt",
        )
        .await
        .expect("write mode skill");

        let config = SkillStoreConfig {
            skills_dir: global_skills_dir,
            project_dir: None,
            active_mode: None,
        };
        let store = SkillStore::new(config);
        store.initialize().await.expect("initialize");

        let skill = store
            .get_skill("mode-target-skill")
            .await
            .expect("mode-target-skill must exist");
        assert_eq!(skill.description, "generic version");
    }

    #[tokio::test]
    async fn plugin_skill_is_discovered_in_place() {
        let directory = tempfile::tempdir().expect("tempdir");
        let data_dir = directory.path().join("data");
        let global_skills_dir = data_dir.join("skills");
        let plugin_skills_dir = data_dir.join("plugins").join("hello-plugin").join("skills");

        fs::create_dir_all(&global_skills_dir)
            .await
            .expect("create global skills dir");
        let plugin_skill_root = write_skill(
            &plugin_skills_dir,
            "hello-world",
            "plugin skill",
            "Say hello from the plugin.",
        )
        .await
        .expect("write plugin skill");

        let config = SkillStoreConfig {
            skills_dir: global_skills_dir,
            project_dir: None,
            active_mode: None,
        };
        let store = SkillStore::new(config);
        store.initialize().await.expect("initialize");

        let skill = store
            .get_skill("hello-world")
            .await
            .expect("plugin skill must be discovered in place");
        assert_eq!(skill.description, "plugin skill");

        // "In place": the resolved root is the plugin's own directory, not a
        // copy elsewhere.
        let resolved_root = store
            .get_skill_root("hello-world")
            .await
            .expect("skill root");
        let resolved_root = fs::canonicalize(resolved_root)
            .await
            .expect("canonical resolved root");
        let expected_root = fs::canonicalize(&plugin_skill_root)
            .await
            .expect("canonical expected root");
        assert_eq!(resolved_root, expected_root);
    }

    #[tokio::test]
    async fn npm_plugin_package_skill_is_discovered_in_place() {
        let directory = tempfile::tempdir().expect("tempdir");
        let data_dir = directory.path().join("data");
        let global_skills_dir = data_dir.join("skills");
        let package = data_dir
            .join("plugins")
            .join("node_modules")
            .join("@scope")
            .join("npm-plugin");
        fs::create_dir_all(&global_skills_dir)
            .await
            .expect("create global skills dir");
        fs::create_dir_all(package.join("skills"))
            .await
            .expect("create npm package");
        fs::write(
            package.join("plugin.json"),
            r#"{"id":"npm-plugin","name":"NPM Plugin","version":"1.0.0"}"#,
        )
        .await
        .expect("write plugin manifest");
        // A dependency without a package-root plugin.json is not a plugin.
        let dependency = data_dir
            .join("plugins")
            .join("node_modules")
            .join("plain-dependency");
        fs::create_dir_all(dependency.join("skills").join("not-a-plugin"))
            .await
            .expect("create dependency");
        let plugin_skill_root = write_skill(
            &package.join("skills"),
            "npm-skill",
            "npm plugin skill",
            "Say hello from the npm plugin.",
        )
        .await
        .expect("write npm plugin skill");

        let config = SkillStoreConfig {
            skills_dir: global_skills_dir,
            project_dir: None,
            active_mode: None,
        };
        let store = SkillStore::new(config);
        store.initialize().await.expect("initialize");

        let skill = store
            .get_skill("npm-skill")
            .await
            .expect("npm plugin skill must be discovered in place");
        assert_eq!(skill.description, "npm plugin skill");
        let resolved_root = store.get_skill_root("npm-skill").await.expect("skill root");
        let resolved_root = fs::canonicalize(resolved_root)
            .await
            .expect("canonical resolved root");
        let expected_root = fs::canonicalize(&plugin_skill_root)
            .await
            .expect("canonical expected root");
        assert_eq!(resolved_root, expected_root);
        assert!(
            store.get_skill("not-a-plugin").await.is_err(),
            "plain node_modules dependencies must not be discovered as plugins"
        );
    }

    #[tokio::test]
    async fn global_skill_overrides_plugin_skill_with_same_id() {
        let directory = tempfile::tempdir().expect("tempdir");
        let data_dir = directory.path().join("data");
        let global_skills_dir = data_dir.join("skills");
        let plugin_skills_dir = data_dir.join("plugins").join("hello-plugin").join("skills");

        fs::create_dir_all(&global_skills_dir)
            .await
            .expect("create global skills dir");
        fs::create_dir_all(&plugin_skills_dir)
            .await
            .expect("create plugin skills dir");

        write_skill(
            &global_skills_dir,
            "shared-skill",
            "global version",
            "Global prompt",
        )
        .await
        .expect("write global skill");
        write_skill(
            &plugin_skills_dir,
            "shared-skill",
            "plugin version",
            "Plugin prompt",
        )
        .await
        .expect("write plugin skill");

        let config = SkillStoreConfig {
            skills_dir: global_skills_dir,
            project_dir: None,
            active_mode: None,
        };
        let store = SkillStore::new(config);
        store.initialize().await.expect("initialize");

        let skill = store
            .get_skill("shared-skill")
            .await
            .expect("shared-skill must exist");
        assert_eq!(
            skill.description, "global version",
            "a global skill must win over a plugin skill sharing its id"
        );
    }

    #[tokio::test]
    async fn two_plugins_same_skill_id_resolve_deterministically_by_plugin_id() {
        let directory = tempfile::tempdir().expect("tempdir");
        let data_dir = directory.path().join("data");
        let global_skills_dir = data_dir.join("skills");
        // Two plugins ship the SAME skill id. Discovery sorts plugin dirs by
        // path, so "alpha-plugin" (sorts first) must deterministically win over
        // "beta-plugin" regardless of read_dir order.
        let alpha_skills = data_dir.join("plugins").join("alpha-plugin").join("skills");
        let beta_skills = data_dir.join("plugins").join("beta-plugin").join("skills");

        fs::create_dir_all(&global_skills_dir)
            .await
            .expect("create global skills dir");
        write_skill(&alpha_skills, "shared-id", "alpha version", "Alpha prompt")
            .await
            .expect("write alpha skill");
        write_skill(&beta_skills, "shared-id", "beta version", "Beta prompt")
            .await
            .expect("write beta skill");

        let config = SkillStoreConfig {
            skills_dir: global_skills_dir,
            project_dir: None,
            active_mode: None,
        };
        let store = SkillStore::new(config);
        store.initialize().await.expect("initialize");

        let skill = store
            .get_skill("shared-id")
            .await
            .expect("shared-id must exist");
        assert_eq!(
            skill.description, "alpha version",
            "lowest-sorting plugin id must deterministically win a same-id collision"
        );
        let catalog = store.skill_catalog_snapshot().await;
        let entry = catalog
            .entries
            .iter()
            .find(|entry| entry.id == "shared-id")
            .expect("catalog entry");
        assert_eq!(entry.source, WorkflowSource::Plugin);
        assert_eq!(entry.shadowed_candidates.len(), 1);
        assert_eq!(entry.shadowed_candidates[0].source, WorkflowSource::Plugin);
    }

    #[tokio::test]
    async fn reload_picks_up_a_newly_installed_plugin_skill() {
        let directory = tempfile::tempdir().expect("tempdir");
        let data_dir = directory.path().join("data");
        let global_skills_dir = data_dir.join("skills");
        fs::create_dir_all(&global_skills_dir)
            .await
            .expect("create global skills dir");

        let config = SkillStoreConfig {
            skills_dir: global_skills_dir.clone(),
            project_dir: None,
            active_mode: None,
        };
        let store = SkillStore::new(config);
        store.initialize().await.expect("initialize");

        assert!(store.get_skill("late-plugin-skill").await.is_err());

        // Simulate a plugin being installed after the store was initialized.
        let plugin_skills_dir = data_dir.join("plugins").join("late-plugin").join("skills");
        fs::create_dir_all(&plugin_skills_dir)
            .await
            .expect("create plugin skills dir");
        write_skill(
            &plugin_skills_dir,
            "late-plugin-skill",
            "installed later",
            "Hi from a freshly installed plugin.",
        )
        .await
        .expect("write plugin skill");

        let skills = store.list_skills(None, true).await;
        assert!(
            skills.iter().any(|skill| skill.id == "late-plugin-skill"),
            "list_skills(refresh=true) must pick up a plugin installed after initialize()"
        );
    }

    #[tokio::test]
    async fn get_skill_for_mode_overrides_cached_generic_selection() {
        let directory = tempfile::tempdir().expect("tempdir");
        let data_dir = directory.path().join("data");
        let global_skills_dir = data_dir.join("skills");
        let global_mode_skills_dir = data_dir.join("skills-code");

        fs::create_dir_all(&global_skills_dir)
            .await
            .expect("create global skills dir");
        fs::create_dir_all(&global_mode_skills_dir)
            .await
            .expect("create global mode skills dir");

        write_skill(
            &global_skills_dir,
            "mode-target-skill",
            "generic version",
            "Generic prompt",
        )
        .await
        .expect("write generic skill");
        write_skill(
            &global_mode_skills_dir,
            "mode-target-skill",
            "mode version",
            "Mode prompt",
        )
        .await
        .expect("write mode skill");

        let config = SkillStoreConfig {
            skills_dir: global_skills_dir,
            project_dir: None,
            active_mode: None,
        };
        let store = SkillStore::new(config);
        store.initialize().await.expect("initialize");

        // Cached default view stays generic because no active_mode is configured.
        let generic = store
            .get_skill("mode-target-skill")
            .await
            .expect("generic skill exists");
        assert_eq!(generic.description, "generic version");

        // Per-call mode override should resolve the mode-specific variant.
        let mode_specific = store
            .get_skill_for_mode("mode-target-skill", Some("code"))
            .await
            .expect("mode-specific skill exists");
        assert_eq!(mode_specific.description, "mode version");
    }

    #[tokio::test]
    async fn mode_orchestration_stays_out_of_skills_and_retains_workflow_lkg() {
        let directory = tempfile::tempdir().expect("tempdir");
        let data_dir = directory.path().join("data");
        let global_skills_dir = data_dir.join("skills");
        let mode_skills_dir = data_dir.join("skills-code");
        fs::create_dir_all(&global_skills_dir)
            .await
            .expect("global skills");
        let mode_root = write_skill(
            &mode_skills_dir,
            "mode-catalog",
            "mode v1",
            "Mode prompt v1",
        )
        .await
        .expect("mode skill");
        fs::write(
            mode_root.join("workflow.yaml"),
            "id: mode-catalog\nname: Mode catalog\ndescription: Mode workflow\nversion: '1'\ncomposition:\n  type: call\n  tool: read_file\n  args: {}\n",
        )
        .await
        .expect("valid workflow metadata");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir: global_skills_dir,
            project_dir: None,
            active_mode: None,
        });
        store.initialize().await.expect("initialize");
        assert!(store
            .get_skill_for_mode("mode-catalog", Some("code"))
            .await
            .is_err());
        let mode_store = store
            .skill_store_for_mode(Some("code"))
            .await
            .expect("mode store")
            .expect("non-default mode");
        assert!(mode_store
            .skill_catalog_snapshot()
            .await
            .entries
            .iter()
            .all(|entry| entry.id != "mode-catalog"));
        assert_eq!(
            mode_store
                .workflow_definitions
                .read()
                .await
                .get("mode-catalog")
                .expect("initial workflow")
                .prompt,
            "Mode prompt v1"
        );

        {
            // Stage both fixture files before the watcher can reload. The new
            // instructions with the old, valid metadata form a valid Workflow.
            let _reload_guard = mode_store.reload_lock.lock().await;
            fs::write(
                mode_root.join("SKILL.md"),
                "---\nname: mode-catalog\ndescription: mode v2\n---\nMode prompt v2\n",
            )
            .await
            .expect("updated instructions");
            fs::write(mode_root.join("workflow.yaml"), "version: 2\n")
                .await
                .expect("invalid workflow metadata");
        }
        mode_store
            .reload()
            .await
            .expect("invalid reload is isolated");
        assert_eq!(
            mode_store
                .workflow_definitions
                .read()
                .await
                .get("mode-catalog")
                .expect("workflow LKG")
                .prompt,
            "Mode prompt v1",
            "invalid mode metadata must not activate new workflow instructions"
        );

        fs::write(
            mode_root.join("workflow.yaml"),
            "id: mode-catalog\nname: Mode catalog\ndescription: Mode workflow\nversion: '2'\ncomposition:\n  type: call\n  tool: read_file\n  args: {}\n",
        )
        .await
        .expect("recovered metadata");
        mode_store.reload().await.expect("recovered workflow");
        assert_eq!(
            mode_store
                .workflow_definitions
                .read()
                .await
                .get("mode-catalog")
                .expect("recovered workflow")
                .prompt,
            "Mode prompt v2"
        );
    }

    #[tokio::test]
    async fn instruction_change_invalid_and_recovered_events_follow_atomic_publication() {
        const PRIVATE_FIELD: &str = "private-lkg-frontmatter-field";
        const PRIVATE_INSTRUCTIONS: &str = "Private LKG replacement instructions";
        let directory = tempfile::tempdir().expect("tempdir");
        let skills_dir = directory.path().join("data/skills");
        let root = write_skill(&skills_dir, "steady", "original", "Original prompt")
            .await
            .expect("skill");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir,
            ..Default::default()
        });
        store.initialize().await.expect("initialize");
        let mut events = store.subscribe_workflow_catalog();

        write_skill(
            root.parent().expect("skills root"),
            "steady",
            "updated",
            "Updated prompt",
        )
        .await
        .expect("update skill");
        store.reload().await.expect("changed reload");
        let changed_event = events.try_recv().expect("instruction changed event");
        assert_eq!(changed_event.workflow_id, "steady");
        assert_eq!(changed_event.kind, WorkflowCatalogEventKind::Changed);
        assert!(changed_event.public_workflow);
        assert_eq!(changed_event.scope, "global");
        assert!(matches!(
            events.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));

        fs::write(
            root.join("SKILL.md"),
            format!(
                "---\nname: steady\ndescription: changed too early\n{PRIVATE_FIELD}: secret\nallowed-tools: [\n---\n{PRIVATE_INSTRUCTIONS}\n"
            ),
        )
            .await
            .expect("break skill");
        store.reload().await.expect("invalid reload is isolated");
        let skill = store.get_skill("steady").await.expect("LKG retained");
        assert_eq!(skill.description, "updated");
        let invalid = store
            .skill_catalog_snapshot()
            .await
            .entries
            .into_iter()
            .find(|entry| entry.id == "steady")
            .expect("invalid entry");
        assert_eq!(invalid.status, WorkflowStatus::Invalid);
        let public_error = invalid.last_error.as_deref().expect("public error");
        assert!(public_error.starts_with("SKILL.md:"));
        assert!(!public_error.contains(PRIVATE_FIELD));
        assert!(!public_error.contains(PRIVATE_INSTRUCTIONS));
        assert!(!public_error.contains(root.to_string_lossy().as_ref()));
        let invalid_event = events.try_recv().expect("instruction invalid event");
        assert_eq!(invalid_event.workflow_id, "steady");
        assert_eq!(invalid_event.kind, WorkflowCatalogEventKind::Invalid);
        assert!(invalid_event.public_workflow);
        assert!(invalid_event.revision > changed_event.revision);
        assert_eq!(invalid_event.scope, "global");
        assert!(matches!(
            events.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));

        write_skill(
            root.parent().expect("skills root"),
            "steady",
            "recovered",
            "Recovered prompt",
        )
        .await
        .expect("repair skill");
        store.reload().await.expect("recovered reload");
        assert_eq!(
            store
                .get_skill("steady")
                .await
                .expect("recovered skill")
                .description,
            "recovered"
        );
        let recovered_event = events.try_recv().expect("instruction recovered event");
        assert_eq!(recovered_event.workflow_id, "steady");
        assert_eq!(recovered_event.kind, WorkflowCatalogEventKind::Recovered);
        assert!(recovered_event.public_workflow);
        assert!(recovered_event.revision > invalid_event.revision);
        assert_eq!(recovered_event.scope, "global");
        assert!(matches!(
            events.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn invalid_workflow_yaml_retains_orchestration_lkg_metadata() {
        const PRIVATE_RESOURCE: &str = "/private/resources/lkg-reference.md";
        const PRIVATE_INSTRUCTIONS: &str = "NEW BODY MUST NOT ACTIVATE";
        let directory = tempfile::tempdir().expect("tempdir");
        let skills_dir = directory.path().join("data/skills");
        let root = write_skill(&skills_dir, "orchestrate", "orchestrates", "Instructions")
            .await
            .expect("skill");
        fs::write(
            root.join("workflow.yaml"),
            "id: orchestrate\nname: Orchestrate\ndescription: Runs tools\nversion: '2'\ncomposition:\n  type: call\n  tool: read_file\n  args: {}\n",
        )
        .await
        .expect("workflow yaml");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir,
            ..Default::default()
        });
        store.initialize().await.expect("initialize");
        let original = store
            .workflow_catalog_snapshot()
            .await
            .entries
            .into_iter()
            .find(|entry| entry.id == "orchestrate")
            .expect("orchestration entry");
        assert_eq!(original.kind, crate::WorkflowKind::Orchestration);
        assert_eq!(original.version, "2");

        fs::write(
            root.join("SKILL.md"),
            format!(
                "---\nname: orchestrate\ndescription: changed too early\n---\n{PRIVATE_INSTRUCTIONS}\n"
            ),
        )
        .await
        .expect("change instructions");
        fs::write(
            root.join("workflow.yaml"),
            format!(
                "id: orchestrate\nname: Orchestrate\ndescription: Runs tools\nversion: '3'\ncomposition:\n  type: {PRIVATE_RESOURCE}\n"
            ),
        )
            .await
            .expect("break workflow yaml");
        store.reload().await.expect("isolated invalid metadata");
        let invalid = store
            .workflow_catalog_snapshot()
            .await
            .entries
            .into_iter()
            .find(|entry| entry.id == "orchestrate")
            .expect("invalid entry");
        assert_eq!(invalid.status, WorkflowStatus::Invalid);
        assert_eq!(invalid.kind, crate::WorkflowKind::Orchestration);
        assert_eq!(invalid.version, "2");
        assert!(store.get_skill("orchestrate").await.is_err());
        let active = store
            .workflow_definitions
            .read()
            .await
            .get("orchestrate")
            .cloned()
            .expect("workflow LKG active");
        assert_eq!(active.description, "orchestrates");
        assert_eq!(active.prompt, "Instructions");
        let public_error = invalid.last_error.as_deref().expect("public error");
        assert!(public_error.starts_with("workflow.yaml:"));
        assert!(!public_error.contains(PRIVATE_RESOURCE));
        assert!(!public_error.contains(PRIVATE_INSTRUCTIONS));
        assert!(!public_error.contains(root.to_string_lossy().as_ref()));
    }

    #[tokio::test]
    async fn new_orchestration_definition_is_compiled_and_pinned_from_one_publication() {
        let directory = tempfile::tempdir().expect("tempdir");
        let skills_dir = directory.path().join("data/skills");
        let root = write_skill(&skills_dir, "review-flow", "review", "Instructions")
            .await
            .expect("skill");
        fs::write(
            root.join("workflow.yaml"),
            orchestration_yaml("review-flow", 42),
        )
        .await
        .expect("workflow yaml");
        let unrelated = write_skill(&skills_dir, "unrelated-flow", "other", "Unrelated")
            .await
            .expect("unrelated skill");
        fs::write(
            unrelated.join("workflow.yaml"),
            orchestration_yaml("unrelated-flow", 9),
        )
        .await
        .expect("unrelated workflow yaml");
        let invalid = write_skill(&skills_dir, "invalid-flow", "invalid", "Unavailable")
            .await
            .expect("invalid workflow skill");
        fs::write(
            invalid.join("workflow.yaml"),
            orchestration_yaml("invalid-flow", 5),
        )
        .await
        .expect("valid definition with oversized resource");
        fs::File::create(invalid.join("large.bin"))
            .await
            .unwrap()
            .set_len((super::MAX_WORKFLOW_FILE_BYTES + 1) as u64)
            .await
            .unwrap();
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir,
            ..Default::default()
        });
        store.initialize().await.expect("initialize");

        let catalog = store.workflow_catalog_snapshot().await;
        let invalid = catalog
            .entries
            .iter()
            .find(|entry| entry.id == "invalid-flow")
            .unwrap();
        assert_eq!(invalid.status, WorkflowStatus::Invalid);
        assert!(invalid
            .last_error
            .as_deref()
            .unwrap()
            .contains("per-file limit"));
        let entry = catalog
            .entries
            .iter()
            .find(|entry| entry.id == "review-flow")
            .expect("catalog entry");
        assert_eq!(entry.kind, crate::WorkflowKind::Orchestration);
        assert_eq!(entry.revision, 42);
        assert_eq!(
            entry.argument_schema["properties"]["path"]["type"],
            "string"
        );

        let bundle = store
            .pin_workflow_definition_bundle("review-flow", 42)
            .await
            .expect("pinned definition");
        assert_eq!(bundle.publication_revision, catalog.revision);
        assert_eq!(bundle.root().expect("root").id, "review-flow");
        assert_eq!(bundle.root().expect("root").revision, 42);
        assert_eq!(
            bundle.definitions.len(),
            1,
            "unrelated definitions must not be persisted in this run bundle"
        );
    }

    #[tokio::test]
    async fn invalid_new_definition_keeps_exact_lkg_bytes_and_definition_revision() {
        let directory = tempfile::tempdir().expect("tempdir");
        let skills_dir = directory.path().join("data/skills");
        let root = write_skill(&skills_dir, "steady-flow", "review", "Original")
            .await
            .expect("skill");
        fs::write(
            root.join("workflow.yaml"),
            orchestration_yaml("steady-flow", 7),
        )
        .await
        .expect("workflow yaml");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir,
            ..Default::default()
        });
        store.initialize().await.expect("initialize");
        let original = store
            .pin_workflow_definition_bundle("steady-flow", 7)
            .await
            .expect("original pin");

        fs::write(
            root.join("workflow.yaml"),
            "workflow_schema: 1\nid: steady-flow\nrevision: 8\nsteps: []\n",
        )
        .await
        .expect("invalid replacement");
        store.reload().await.expect("invalid reload isolated");
        let entry = store
            .workflow_catalog_snapshot()
            .await
            .entries
            .into_iter()
            .find(|entry| entry.id == "steady-flow")
            .expect("LKG entry");
        assert_eq!(entry.status, WorkflowStatus::Invalid);
        assert_eq!(entry.revision, 7, "invalid bytes cannot advance identity");
        let pinned = store
            .pin_workflow_definition_bundle("steady-flow", 7)
            .await
            .expect("LKG remains executable");
        assert_eq!(pinned.root(), original.root());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn authored_workflow_refresh_rejects_a_bundle_replaced_after_discovery() {
        const ID: &str = "authored-review";
        let directory = tempfile::tempdir().unwrap();
        let skills_dir = directory.path().join("skills");
        let root = skills_dir.join(ID);
        let replacement = directory.path().join("replacement");
        let retained = directory.path().join("retained");
        for (path, revision, description) in [
            (&root, 1, "Original description"),
            (&replacement, 2, "Revised description"),
        ] {
            std::fs::create_dir_all(path).unwrap();
            std::fs::write(path.join("SKILL.md"), format!("---\nname: {ID}\ndescription: {description}\nmetadata:\n  workflow_definition_authoring: 1\n---\n\nInstructions\n")).unwrap();
            std::fs::write(path.join("workflow.yaml"), orchestration_yaml(ID, revision)).unwrap();
        }
        let unaffected = write_skill(&skills_dir, "unaffected-flow", "Ready", "Instructions")
            .await
            .unwrap();
        fs::write(
            unaffected.join("workflow.yaml"),
            orchestration_yaml("unaffected-flow", 1),
        )
        .await
        .unwrap();
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir,
            ..Default::default()
        });
        store.initialize().await.unwrap();
        store.set_source_snapshot_hook(move || {
            std::fs::rename(&root, retained).unwrap();
            std::fs::rename(replacement, root).unwrap();
        });

        store.reload().await.unwrap();
        let catalog = store.workflow_catalog_snapshot().await;
        let entry = catalog.entries.iter().find(|entry| entry.id == ID).unwrap();
        assert_eq!(entry.status, WorkflowStatus::Invalid);
        assert_eq!(
            (entry.revision, entry.description.as_str()),
            (1, "Original description")
        );
        assert_eq!(
            store.workflow_resources.read().await[ID]["workflow.yaml"].as_slice(),
            orchestration_yaml(ID, 1).as_bytes()
        );
        assert!(catalog.entries.iter().any(|entry| {
            entry.id == "unaffected-flow" && entry.status == WorkflowStatus::Valid
        }));
        store.reload().await.unwrap();
        let entry = store
            .workflow_catalog_snapshot()
            .await
            .entries
            .into_iter()
            .find(|entry| entry.id == ID)
            .unwrap();
        assert_eq!(entry.status, WorkflowStatus::Valid);
        assert_eq!(
            (entry.revision, entry.description.as_str()),
            (2, "Revised description")
        );
    }

    #[tokio::test]
    async fn first_invalid_bundle_never_enters_active_skill_store() {
        const PRIVATE_RESOURCE: &str = "/private/resources/first-load-reference.md";
        const PRIVATE_INSTRUCTIONS: &str = "Secret body";
        let directory = tempfile::tempdir().expect("tempdir");
        let skills_dir = directory.path().join("data/skills");
        let root = write_skill(
            &skills_dir,
            "never-active",
            "invalid bundle",
            PRIVATE_INSTRUCTIONS,
        )
        .await
        .expect("skill");
        fs::write(
            root.join("workflow.yaml"),
            format!(
                "id: never-active\nname: Never active\ndescription: Invalid workflow\nversion: '1'\ncomposition:\n  type: {PRIVATE_RESOURCE}\n"
            ),
        )
            .await
            .expect("invalid workflow metadata");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir,
            ..Default::default()
        });
        store
            .initialize()
            .await
            .expect("initialize isolates invalid");
        assert!(store.get_skill("never-active").await.is_err());
        let snapshot = store.workflow_catalog_snapshot().await;
        let serialized = serde_json::to_string(&snapshot).expect("serialize catalog");
        let entry = snapshot
            .entries
            .into_iter()
            .find(|entry| entry.id == "never-active")
            .expect("invalid diagnostic entry");
        assert_eq!(entry.status, WorkflowStatus::Invalid);
        let public_error = entry.last_error.as_deref().expect("public error");
        assert!(public_error.starts_with("workflow.yaml:"));
        assert!(!public_error.contains(PRIVATE_RESOURCE));
        assert!(!serialized.contains(PRIVATE_INSTRUCTIONS));
        assert!(!serialized.contains(directory.path().to_string_lossy().as_ref()));
    }

    #[tokio::test]
    async fn invalid_skill_catalog_error_does_not_echo_private_frontmatter() {
        const PRIVATE_FIELD: &str = "private-catalog-frontmatter-field";
        let directory = tempfile::tempdir().expect("tempdir");
        let skills_dir = directory.path().join("data/skills");
        let root = skills_dir.join("private-skill");
        fs::create_dir_all(&root).await.expect("skill root");
        fs::write(
            root.join("SKILL.md"),
            format!(
                "---\nname: private-skill\ndescription: Private skill\n{PRIVATE_FIELD}: secret\n---\nPrivate instructions\n"
            ),
        )
        .await
        .expect("invalid skill");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir,
            ..Default::default()
        });

        store.initialize().await.expect("isolate invalid skill");
        let serialized = serde_json::to_string(&store.skill_catalog_snapshot().await)
            .expect("serialize catalog");

        assert!(
            !serialized.contains(PRIVATE_FIELD),
            "catalog leaked: {serialized}"
        );
        assert!(!serialized.contains("Private instructions"));
        assert!(!serialized.contains(root.to_string_lossy().as_ref()));
    }

    #[tokio::test]
    async fn shadowed_invalid_skill_error_is_also_sanitized() {
        const PRIVATE_FIELD: &str = "private-shadowed-frontmatter-field";
        const PRIVATE_INSTRUCTIONS: &str = "Private shadowed instructions";
        let directory = tempfile::tempdir().expect("tempdir");
        let data_dir = directory.path().join("data");
        let skills_dir = data_dir.join("skills");
        write_skill(&skills_dir, "shared-skill", "winner", "Winner instructions")
            .await
            .expect("winner skill");
        let shadowed_root = data_dir.join("plugins/shadowed-plugin/skills/shared-skill");
        fs::create_dir_all(&shadowed_root)
            .await
            .expect("shadowed skill root");
        fs::write(
            shadowed_root.join("SKILL.md"),
            format!(
                "---\nname: shared-skill\ndescription: shadowed\n{PRIVATE_FIELD}: secret\nallowed-tools: [\n---\n{PRIVATE_INSTRUCTIONS}\n"
            ),
        )
        .await
        .expect("invalid shadowed skill");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir,
            ..Default::default()
        });

        store.initialize().await.expect("initialize");
        let snapshot = store.skill_catalog_snapshot().await;
        let serialized = serde_json::to_string(&snapshot).expect("serialize catalog");
        let entry = snapshot
            .entries
            .iter()
            .find(|entry| entry.id == "shared-skill")
            .expect("winner entry");

        assert_eq!(entry.shadowed_candidates.len(), 1);
        let public_error = entry.shadowed_candidates[0]
            .last_error
            .as_deref()
            .expect("shadowed public error");
        assert!(public_error.starts_with("SKILL.md:"));
        assert!(!serialized.contains(PRIVATE_FIELD));
        assert!(!serialized.contains(PRIVATE_INSTRUCTIONS));
        assert!(!serialized.contains(shadowed_root.to_string_lossy().as_ref()));
    }

    #[tokio::test]
    async fn unrelated_reload_preserves_each_definition_revision() {
        let directory = tempfile::tempdir().expect("tempdir");
        let skills_dir = directory.path().join("data/skills");
        let alpha_root = write_skill(&skills_dir, "alpha", "alpha", "Alpha prompt")
            .await
            .expect("alpha skill");
        write_skill(&skills_dir, "beta", "beta", "Beta prompt")
            .await
            .expect("beta skill");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir,
            ..Default::default()
        });
        store.initialize().await.expect("initialize");
        let before = store.skill_catalog_snapshot().await;
        let alpha_before = before
            .entries
            .iter()
            .find(|entry| entry.id == "alpha")
            .expect("alpha catalog entry")
            .revision;
        let beta_before = before
            .entries
            .iter()
            .find(|entry| entry.id == "beta")
            .expect("beta catalog entry")
            .revision;

        fs::write(
            alpha_root.join("SKILL.md"),
            "---\nname: alpha\ndescription: alpha changed\n---\nChanged prompt\n",
        )
        .await
        .expect("update alpha");
        store.reload().await.expect("reload");

        let after = store.skill_catalog_snapshot().await;
        assert!(after.revision > before.revision);
        assert!(
            after
                .entries
                .iter()
                .find(|entry| entry.id == "alpha")
                .expect("updated alpha")
                .revision
                > alpha_before
        );
        assert_eq!(
            after
                .entries
                .iter()
                .find(|entry| entry.id == "beta")
                .expect("unchanged beta")
                .revision,
            beta_before,
            "an unrelated definition must keep its activation revision"
        );
    }

    #[tokio::test]
    async fn watcher_plan_accepts_catalog_sources_and_rejects_workspace_build_churn() {
        let directory = tempfile::tempdir().expect("tempdir");
        let root = std::fs::canonicalize(directory.path()).expect("canonical tempdir");
        let skills_dir = root.join("data/skills");
        let project_home = root.join("project-home");
        let workspace = root.join("workspace");
        fs::create_dir_all(&skills_dir).await.expect("skills dir");
        fs::create_dir_all(&project_home)
            .await
            .expect("project home");
        fs::create_dir_all(&workspace).await.expect("workspace");
        let store = SkillStore::new_with_resource_scope(
            SkillStoreConfig {
                skills_dir: skills_dir.clone(),
                active_mode: Some("code".to_string()),
                ..Default::default()
            },
            Arc::new(RetainedResourceBudget::default()),
            SkillSnapshotLimits::default(),
            Some(project_home.clone()),
            Some(workspace.clone()),
        );
        let plan = store.catalog_watch_plan();
        let relevant = [
            skills_dir.join("global/SKILL.md"),
            root.join("data/skills-code/mode/SKILL.md"),
            root.join("data/plugins/example/skills/plugin/SKILL.md"),
            root.join("data/workflows/legacy.md"),
            project_home.join("skills/project/SKILL.md"),
            project_home.join("skills-code/project-mode/SKILL.md"),
            workspace.join(".bamboo/skills/local/SKILL.md"),
            workspace.join(".bamboo/skills-code/local-mode/SKILL.md"),
            workspace.join(".bamboo/workflows/legacy.md"),
            workspace.join(".bamboo"),
        ];
        for path in relevant {
            assert!(
                plan.is_relevant(&lexical_normalize_path(&path)),
                "catalog path should be relevant: {}",
                path.display()
            );
        }

        let irrelevant = [
            root.join("data/sessions/session.json"),
            project_home.join("memory/index.json"),
            workspace.join("target/debug/build/output"),
            workspace.join("node_modules/pkg/index.js"),
        ];
        let canonicalizations = store.watcher_activity().registration_canonicalizations;
        for _ in 0..10 {
            for path in &irrelevant {
                assert!(
                    !plan.is_relevant(&lexical_normalize_path(path)),
                    "non-catalog churn should be rejected: {}",
                    path.display()
                );
            }
        }
        assert_eq!(
            store.watcher_activity().registration_canonicalizations,
            canonicalizations,
            "event classification must remain lexical and filesystem-free"
        );
    }

    #[test]
    fn skill_catalog_startup_returns_while_native_registration_is_blocked() {
        let directory = tempfile::tempdir().unwrap();
        let skills_dir = directory.path().join("skills");
        let fixture = skills_dir.join("watcher-startup-fixture");
        std::fs::create_dir_all(&fixture).unwrap();
        std::fs::write(
            fixture.join("SKILL.md"),
            "---\nname: watcher-startup-fixture\ndescription: Watch startup fixture\n---\nFixture.\n",
        )
        .unwrap();
        let manager = SkillManager::with_config(SkillStoreConfig {
            skills_dir,
            ..Default::default()
        });
        let (entered, entry) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel();
        *manager.store().watcher_registration_hook.lock().unwrap() = Some(Box::new(move || {
            entered.send(()).unwrap();
            released.recv().unwrap();
            Err(notify::Error::generic(
                "controlled native registration failure",
            ))
        }));
        let observed = manager.store().subscribe_watcher_test_state();
        let (loaded, startup) = std::sync::mpsc::channel();
        let host = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let mut watcher = manager.store().subscribe_watcher_test_state();
                manager.initialize().await.unwrap();
                loaded
                    .send(
                        manager
                            .store()
                            .get_skill("watcher-startup-fixture")
                            .await
                            .is_ok(),
                    )
                    .unwrap();
                tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    watcher.wait_for(|state| state.phase == SkillWatcherTestPhase::Failed),
                )
                .await
                .expect("the released registration reports its failure")
                .unwrap();
            });
        });
        entry
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("initial registration entered the controlled native call");
        let catalog = startup.recv_timeout(std::time::Duration::from_secs(2));
        let phase = observed.borrow().phase;
        release.send(()).unwrap();
        host.join().unwrap();
        assert_eq!(phase, SkillWatcherTestPhase::Starting);
        assert_eq!(
            catalog,
            Ok(true),
            "the caller must resume with the loaded catalog while native registration is held"
        );
    }

    #[tokio::test]
    async fn dropping_a_skill_store_stops_its_task_during_pending_registration() {
        let directory = tempfile::tempdir().unwrap();
        let store = Arc::new(SkillStore::new(SkillStoreConfig {
            skills_dir: directory.path().join("skills"),
            ..Default::default()
        }));
        store.initialize().await.unwrap();
        let (entered, entry) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        *store.watcher_registration_hook.lock().unwrap() = Some(Box::new(move || {
            let _ = entered.send(());
            let _ = released.recv();
            Err(notify::Error::generic(
                "controlled native registration failure",
            ))
        }));
        let mut watcher = store.subscribe_watcher_test_state();
        let weak = Arc::downgrade(&store);
        store.start_live_reload();
        tokio::time::timeout(std::time::Duration::from_secs(5), entry)
            .await
            .unwrap()
            .unwrap();
        drop(store);
        assert!(weak.upgrade().is_none());
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            watcher.wait_for(|state| state.phase == SkillWatcherTestPhase::Stopped),
        )
        .await
        .expect("the store task can stop while native registration is held")
        .unwrap();
        release.send(()).unwrap();
    }

    #[tokio::test]
    async fn idle_scope_can_be_reclaimed_while_watcher_catch_up_waits_for_admission() {
        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path().to_path_buf();
        let config = SkillStoreConfig {
            skills_dir: workspace.join("data/skills"),
            ..Default::default()
        };
        let store = SkillStore::new(config.clone());
        let admission = store.retained_budget.scoped_admission.write().await;
        let scoped = store.new_scoped_store(config, None, Some(workspace.clone()));
        store.load_scoped_store(&scoped).await.unwrap();
        store
            .scoped_stores
            .write()
            .await
            .workspaces
            .insert(workspace, scoped.clone());
        let mut watcher = scoped.subscribe_watcher_test_state();
        let retired = Arc::downgrade(&scoped);
        store.start_scoped_store(&scoped, None);
        drop(scoped);

        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            watcher.wait_for(|state| state.phase == SkillWatcherTestPhase::Reconciling),
        )
        .await
        .expect("native registration finishes while scope admission is held")
        .unwrap();
        assert!(store.reclaim_one_scoped_store().await);
        assert!(retired.upgrade().is_none());
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            watcher.wait_for(|state| state.phase == SkillWatcherTestPhase::Stopped),
        )
        .await
        .expect("an evicted scope stops its watcher while admission is still held")
        .unwrap();
        drop(admission);
    }

    #[tokio::test]
    async fn first_watch_reconciles_an_edit_made_during_pending_registration() {
        let directory = tempfile::tempdir().unwrap();
        let skills_dir = directory.path().join("skills");
        let store = Arc::new(SkillStore::new(SkillStoreConfig {
            skills_dir: skills_dir.clone(),
            ..Default::default()
        }));
        store.initialize().await.unwrap();
        let (entered, entry) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        *store.watcher_registration_hook.lock().unwrap() = Some(Box::new(move || {
            let _ = entered.send(());
            released
                .recv()
                .map_err(|_| notify::Error::generic("registration fixture was dropped"))
        }));
        store.start_live_reload();
        tokio::time::timeout(std::time::Duration::from_secs(5), entry)
            .await
            .unwrap()
            .unwrap();
        let fixture = skills_dir.join("skill-added-during-registration");
        tokio::fs::create_dir_all(&fixture).await.unwrap();
        tokio::fs::write(
            fixture.join("SKILL.md"),
            "---\nname: skill-added-during-registration\ndescription: Catch-up fixture\n---\nFixture.\n",
        )
        .await
        .unwrap();
        let legacy = directory.path().join("workflows");
        let legacy_bundle = skills_dir.join("watch-legacy");
        tokio::fs::create_dir_all(&legacy).await.unwrap();
        tokio::fs::create_dir_all(&legacy_bundle).await.unwrap();
        tokio::fs::write(
            legacy_bundle.join("SKILL.md"),
            "---\nname: watch-legacy\ndescription: Legacy catch-up fixture\n---\nFixture.\n",
        )
        .await
        .unwrap();
        tokio::fs::write(
            legacy.join("watch-legacy.yaml"),
            "id: watch-legacy\nname: Catch-up\ndescription: Legacy Workflow catch-up\nversion: '1'\ncomposition:\n  type: call\n  tool: read_file\n  args: {}\n",
        )
        .await
        .unwrap();
        assert!(store
            .get_skill("skill-added-during-registration")
            .await
            .is_err());
        release.send(()).unwrap();
        store.wait_for_initial_catalog_watch().await;
        assert!(store
            .get_skill("skill-added-during-registration")
            .await
            .is_ok());
        assert!(
            legacy_bundle.join("workflow.yaml").is_file(),
            "watch startup catch-up must migrate applicable legacy Workflow YAML"
        );
    }

    #[tokio::test]
    async fn a_healthy_skill_watch_keeps_reloading_during_another_stores_registration() {
        let healthy_directory = tempfile::tempdir().unwrap();
        let skills_dir = healthy_directory.path().join("skills");
        let fixture = write_skill(
            &skills_dir,
            "independent-watcher",
            "Initial fixture",
            "Fixture.",
        )
        .await
        .unwrap();
        let skill = fixture.join("SKILL.md");
        let edit_skill = |description| {
            tokio::fs::write(
                &skill,
                format!(
                    "---\nname: independent-watcher\ndescription: {description}\n---\nFixture.\n"
                ),
            )
        };
        let healthy = Arc::new(SkillStore::new(SkillStoreConfig {
            skills_dir: skills_dir.clone(),
            ..Default::default()
        }));
        healthy.initialize().await.unwrap();
        healthy.start_live_reload();
        assert_watcher_ready_and_delivering(
            &healthy,
            healthy_directory.path(),
            &healthy_directory
                .path()
                .join(".independent-watcher-readiness-probe"),
        )
        .await;

        let blocked_directory = tempfile::tempdir().unwrap();
        let blocked = Arc::new(SkillStore::new(SkillStoreConfig {
            skills_dir: blocked_directory.path().join("skills"),
            ..Default::default()
        }));
        blocked.initialize().await.unwrap();
        let (entered, entry) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        *blocked.watcher_registration_hook.lock().unwrap() = Some(Box::new(move || {
            let _ = entered.send(());
            let _ = released.recv();
            Err(notify::Error::generic(
                "controlled native registration failure",
            ))
        }));
        blocked.start_live_reload();
        tokio::time::timeout(std::time::Duration::from_secs(5), entry)
            .await
            .unwrap()
            .unwrap();

        let mut batches = healthy.subscribe_processed_watcher_batches();
        for description in ["First independent edit", "Second independent edit"] {
            edit_skill(description).await.unwrap();
            wait_for_processed_watcher_path(
                &healthy,
                &mut batches,
                &skill,
                WatcherPathMatch::Touching,
                description,
            )
            .await;
            assert_eq!(
                healthy
                    .get_skill("independent-watcher")
                    .await
                    .unwrap()
                    .description,
                description
            );
        }

        let plugins = healthy_directory.path().join("plugins");
        let plugin = write_skill(
            &plugins.join("late/skills"),
            "independent-plugin",
            "Plugin discovered",
            "Fixture.",
        )
        .await
        .unwrap();
        wait_for_watcher_registration(&healthy, &plugins, notify::RecursiveMode::Recursive).await;
        let plugin_file = plugin.join("SKILL.md");
        let mut edits = healthy.subscribe_processed_watcher_batches();
        tokio::fs::write(
            &plugin_file,
            "---\nname: independent-plugin\ndescription: Plugin edited\n---\nFixture.\n",
        )
        .await
        .unwrap();
        wait_for_processed_watcher_path(
            &healthy,
            &mut edits,
            &plugin_file,
            WatcherPathMatch::Touching,
            "edit under the newly attached plugin root",
        )
        .await;
        assert!(healthy
            .skill_catalog_snapshot()
            .await
            .entries
            .iter()
            .any(|entry| entry.id == "independent-plugin" && entry.description == "Plugin edited"));

        let new_directory = tempfile::tempdir().unwrap();
        let new_store = Arc::new(SkillStore::new(SkillStoreConfig {
            skills_dir: new_directory.path().join("skills"),
            ..Default::default()
        }));
        new_store.initialize().await.unwrap();
        new_store.start_live_reload();
        assert_watcher_ready_and_delivering(
            &new_store,
            new_directory.path(),
            &new_directory.path().join(".new-watcher-readiness-probe"),
        )
        .await;
        release.send(()).unwrap();
    }

    #[tokio::test]
    async fn os_watcher_rebinds_missing_plugin_root_and_tracks_add_edit_remove() {
        let directory = tempfile::tempdir().expect("tempdir");
        let skills_dir = directory.path().join("data/skills");
        fs::create_dir_all(&skills_dir).await.expect("skills dir");
        let manager = SkillManager::with_config(SkillStoreConfig {
            skills_dir: skills_dir.clone(),
            ..Default::default()
        });
        manager.initialize().await.expect("initialize manager");
        let data_root = directory.path().join("data");
        let readiness_probe = data_root.join(".plugin-watcher-readiness-probe");
        assert_watcher_ready_and_delivering(manager.store(), &data_root, &readiness_probe).await;

        let initial_revision = manager.store().skill_catalog_snapshot().await.revision;
        let initial_activity = manager.store().watcher_activity();
        let plugin_skills = directory.path().join("data/plugins/late/skills");
        let mut added_batches = manager.store().subscribe_processed_watcher_batches();
        let plugin_root = write_skill(&plugin_skills, "hot-plugin", "hot discovered", "Prompt")
            .await
            .expect("plugin skill");
        let plugin_file = plugin_root.join("SKILL.md");
        let (added_batch, added_observed) = wait_for_processed_watcher_path(
            manager.store(),
            &mut added_batches,
            &plugin_file,
            WatcherPathMatch::Touching,
            "plugin skill addition",
        )
        .await;
        assert!(
            added_batch.relevant,
            "a plugin skill addition must be classified as catalog-relevant; {}",
            watcher_test_diagnostics(
                manager.store(),
                "catalog-relevant plugin skill addition",
                &added_observed,
            )
        );
        let added_snapshot = manager.store().skill_catalog_snapshot().await;
        assert!(
            added_snapshot.revision > initial_revision
                && added_snapshot
                    .entries
                    .iter()
                    .any(|entry| entry.id == "hot-plugin"),
            "processed plugin addition must already be published; {}",
            watcher_test_diagnostics(
                manager.store(),
                "published hot-plugin catalog entry",
                &added_observed,
            )
        );

        assert!(manager.store().watcher_activity().reloads > initial_activity.reloads);
        wait_for_watcher_registration(
            manager.store(),
            &directory.path().join("data/plugins"),
            notify::RecursiveMode::Recursive,
        )
        .await;
        assert!(
            manager.store().watcher_activity().watch_rebinds > initial_activity.watch_rebinds,
            "creating the missing plugins root must bind its recursive watch"
        );

        let mut edited_batches = manager.store().subscribe_processed_watcher_batches();
        fs::write(
            &plugin_file,
            "---\nname: hot-plugin\ndescription: hot edited\n---\nEdited prompt\n",
        )
        .await
        .expect("edit plugin skill");
        let (edited_batch, edited_observed) = wait_for_processed_watcher_path(
            manager.store(),
            &mut edited_batches,
            &plugin_file,
            WatcherPathMatch::Touching,
            "plugin skill edit",
        )
        .await;
        assert!(
            edited_batch.relevant,
            "a plugin skill edit must be classified as catalog-relevant; {}",
            watcher_test_diagnostics(
                manager.store(),
                "catalog-relevant plugin skill edit",
                &edited_observed,
            )
        );
        assert!(
            manager
                .store()
                .skill_catalog_snapshot()
                .await
                .entries
                .iter()
                .any(|entry| entry.id == "hot-plugin" && entry.description == "hot edited"),
            "processed plugin edit must already be published; {}",
            watcher_test_diagnostics(
                manager.store(),
                "published hot-plugin edit",
                &edited_observed,
            )
        );

        let mut removed_batches = manager.store().subscribe_processed_watcher_batches();
        fs::remove_dir_all(&plugin_root)
            .await
            .expect("remove plugin skill");
        let (removed_batch, removed_observed) = wait_for_processed_watcher_path(
            manager.store(),
            &mut removed_batches,
            &plugin_root,
            WatcherPathMatch::Touching,
            "plugin skill removal",
        )
        .await;
        assert!(
            removed_batch.relevant,
            "a plugin skill removal must be classified as catalog-relevant; {}",
            watcher_test_diagnostics(
                manager.store(),
                "catalog-relevant plugin skill removal",
                &removed_observed,
            )
        );
        assert!(
            !manager
                .store()
                .skill_catalog_snapshot()
                .await
                .entries
                .iter()
                .any(|entry| entry.id == "hot-plugin"),
            "processed plugin removal must already be published; {}",
            watcher_test_diagnostics(
                manager.store(),
                "removed hot-plugin catalog entry",
                &removed_observed,
            )
        );
    }

    #[tokio::test]
    async fn os_watcher_hot_discovers_workspace_legacy_workflow() {
        let directory = tempfile::tempdir().expect("tempdir");
        let skills_dir = directory.path().join("data/skills");
        let workspace = directory.path().join("workspace");
        fs::create_dir_all(&skills_dir).await.expect("skills dir");
        fs::create_dir_all(&workspace).await.expect("workspace");
        let manager = SkillManager::with_config(SkillStoreConfig {
            skills_dir,
            ..Default::default()
        });
        manager.initialize().await.expect("initialize manager");
        let store = manager
            .store_for_workspace(Some(&workspace))
            .await
            .expect("workspace store");
        let readiness_probe = workspace.join(".workflow-watcher-readiness-probe");
        assert_watcher_ready_and_delivering(&store, &workspace, &readiness_probe).await;

        let initial_revision = store.workflow_catalog_snapshot().await.revision;

        let workflows = workspace.join(".bamboo/workflows");
        let workflow_file = workflows.join("live-review.md");
        let mut workflow_batches = store.subscribe_processed_watcher_batches();
        fs::create_dir_all(&workflows).await.expect("workflow dir");
        fs::write(&workflow_file, "Review the live change.\n")
            .await
            .expect("legacy workflow");
        let (workflow_batch, workflow_observed) = wait_for_processed_watcher_path(
            &store,
            &mut workflow_batches,
            &workflow_file,
            WatcherPathMatch::Touching,
            "workspace legacy workflow creation",
        )
        .await;
        assert!(
            workflow_batch.relevant,
            "a workspace workflow write must be classified as catalog-relevant; {}",
            watcher_test_diagnostics(
                &store,
                "catalog-relevant workspace legacy workflow creation",
                &workflow_observed,
            )
        );
        let published = store.workflow_catalog_snapshot().await;
        assert!(
            published.revision > initial_revision
                && published.entries.iter().any(|entry| {
                    entry.id == "live-review"
                        && entry.migration_status
                            == Some(crate::LegacyWorkflowMigrationStatus::Available)
                }),
            "processed workspace workflow event must already be published; {}",
            watcher_test_diagnostics(
                &store,
                "published live-review workspace workflow",
                &workflow_observed,
            )
        );
        wait_for_watcher_registration(&store, &workflows, notify::RecursiveMode::Recursive).await;

        // The watcher keeps only a shallow registration on the workspace root
        // so it can notice `.bamboo` being recreated. A project build tree may
        // therefore yield a cheap top-level event, but its recursive churn must
        // never cause catalog reloads or event-path canonicalization.
        let stable_revision = store.workflow_catalog_snapshot().await.revision;
        let stable_activity = store.watcher_activity();
        let build_output = workspace.join("target/debug/build/example/out");
        let build_root = workspace.join("target");
        let mut build_batches = store.subscribe_processed_watcher_batches();
        fs::create_dir_all(&build_output)
            .await
            .expect("project build output");
        for index in 0..64 {
            fs::write(build_output.join(format!("artifact-{index}")), b"churn")
                .await
                .expect("project build artifact");
        }
        let (build_batch, build_observed) = wait_for_processed_watcher_path(
            &store,
            &mut build_batches,
            &build_root,
            WatcherPathMatch::Touching,
            "workspace build churn",
        )
        .await;
        assert!(
            !build_batch.relevant,
            "a project build directory must be classified as catalog-irrelevant; {}",
            watcher_test_diagnostics(
                &store,
                "catalog-irrelevant workspace build churn",
                &build_observed,
            )
        );
        let after_churn = store.watcher_activity();
        assert_eq!(
            store.workflow_catalog_snapshot().await.revision,
            stable_revision,
            "project build churn must not publish a catalog revision"
        );
        assert_eq!(
            after_churn.reloads, stable_activity.reloads,
            "project build churn must not reload the catalog"
        );
        assert_eq!(
            after_churn.registration_canonicalizations,
            stable_activity.registration_canonicalizations,
            "project build churn must not canonicalize delivered event paths"
        );
    }

    #[tokio::test]
    async fn workspace_catalog_views_are_isolated_per_session() {
        let directory = tempfile::tempdir().expect("tempdir");
        let skills_dir = directory.path().join("data/skills");
        let one = directory.path().join("one");
        let two = directory.path().join("two");
        fs::create_dir_all(one.join(".bamboo/skills"))
            .await
            .expect("workspace one");
        fs::create_dir_all(two.join(".bamboo/skills"))
            .await
            .expect("workspace two");
        write_skill(&one.join(".bamboo/skills"), "only-one", "one", "One")
            .await
            .expect("one skill");
        write_skill(&two.join(".bamboo/skills"), "only-two", "two", "Two")
            .await
            .expect("two skill");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir,
            ..Default::default()
        });
        store.initialize().await.expect("initialize");
        let mut events = store.subscribe_workflow_catalog();
        let first_store = store
            .skill_store_for_workspace(&one)
            .await
            .expect("first store");
        let second_store = store
            .skill_store_for_workspace(&two)
            .await
            .expect("second store");
        // Each watcher finishes its initial catch-up before the edit under observation.
        first_store.wait_for_initial_catalog_watch().await;
        second_store.wait_for_initial_catalog_watch().await;
        let first = first_store.skill_catalog_snapshot().await;
        let second = second_store.skill_catalog_snapshot().await;
        assert!(first.entries.iter().any(|entry| entry.id == "only-one"));
        assert!(!first.entries.iter().any(|entry| entry.id == "only-two"));
        assert!(second.entries.iter().any(|entry| entry.id == "only-two"));
        assert!(!second.entries.iter().any(|entry| entry.id == "only-one"));

        let repeated = first_store.skill_catalog_snapshot().await;
        assert_eq!(repeated.revision, first.revision, "read must not bump");

        let skill_file = one.join(".bamboo/skills/only-one/SKILL.md");
        let staging = one.join(".bamboo/skills/only-one/.SKILL.md.atomic");
        fs::write(
            &staging,
            "---\nname: only-one\ndescription: one changed\n---\nChanged\n",
        )
        .await
        .expect("atomic staging");
        fs::rename(&staging, &skill_file)
            .await
            .expect("atomic rename");
        let updated = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let snapshot = first_store.skill_catalog_snapshot().await;
                if snapshot.revision > first.revision
                    && snapshot
                        .entries
                        .iter()
                        .any(|entry| entry.id == "only-one" && entry.description == "one changed")
                {
                    break snapshot;
                }
                tokio::time::sleep(std::time::Duration::from_millis(30)).await;
            }
        })
        .await
        .expect("workspace watcher publication");
        let event = tokio::time::timeout(std::time::Duration::from_secs(1), events.recv())
            .await
            .expect("workspace catalog event bridge")
            .expect("workspace catalog event");
        assert_eq!(event.workflow_id, "only-one");
        assert_eq!(event.kind, WorkflowCatalogEventKind::Changed);
        assert!(event.public_workflow);
        assert!(event.scope.starts_with("workspace:"));
        assert!(matches!(
            events.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));
        let untouched = second_store.skill_catalog_snapshot().await;
        assert!(updated.revision > first.revision);
        assert_eq!(untouched.revision, second.revision);
        assert_eq!(
            updated
                .entries
                .iter()
                .find(|entry| entry.id == "only-one")
                .expect("updated entry")
                .description,
            "one changed"
        );
    }

    #[tokio::test]
    async fn scoped_typed_selection_uses_the_current_shared_source_revision() {
        let directory = tempfile::tempdir().unwrap();
        let skills_dir = directory.path().join("data/skills");
        let id = "shared-proof";
        write_skill(&skills_dir, id, "Shared Proof", "Original instructions")
            .await
            .unwrap();
        let workspace = directory.path().join("workspace");
        fs::create_dir(&workspace).await.unwrap();
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir: skills_dir.clone(),
            ..Default::default()
        });
        store.reload().await.unwrap();
        let global = store.skill_catalog_snapshot().await.entries.remove(0);
        let mut selection = crate::WorkflowSelection {
            id: global.id.clone(),
            source: global.source,
            revision: global.revision,
            args: serde_json::json!({}),
        };
        let access = crate::progressive::SkillCatalogEligibility {
            ceiling: None,
            explicit: std::collections::BTreeSet::from([selection.id.clone()]),
            disabled: std::collections::BTreeSet::new(),
            deny_all: false,
        };
        let scoped = store.skill_store_for_workspace(&workspace).await.unwrap();
        let mode = scoped.retain_mode_store(Some("code")).await.unwrap();
        let prepared = scoped
            .prepare_current_input_store(Some("code"))
            .await
            .unwrap();
        prepared
            .with_current_inputs(&access, std::slice::from_ref(&selection), |publication| {
                Box::pin(async move {
                    assert_eq!(
                        publication.inputs()[0].definition.prompt,
                        "Original instructions"
                    );
                    Ok(())
                })
            })
            .await
            .expect("fresh mode store accepts the exact global selection");

        write_skill(&skills_dir, id, "Shared Proof", "Changed instructions")
            .await
            .unwrap();
        let prepared = scoped
            .prepare_current_input_store(Some("code"))
            .await
            .unwrap();
        assert!(prepared
            .with_current_inputs(&access, std::slice::from_ref(&selection), |_| {
                Box::pin(async { Ok(()) })
            })
            .await
            .is_err());
        let changed_mode = mode.skill_catalog_snapshot().await;
        let changed_revision = changed_mode.entries[0].revision;
        assert!(changed_revision > selection.revision);
        assert!(changed_mode.revision >= changed_revision);

        store.reload().await.unwrap();
        scoped.reload().await.unwrap();
        for current in [
            store.skill_catalog_snapshot().await,
            scoped.skill_catalog_snapshot().await,
        ] {
            assert_eq!(current.entries[0].revision, changed_revision);
            assert!(current.revision >= changed_revision);
            assert_eq!(
                current.entries[0].content_digest,
                changed_mode.entries[0].content_digest
            );
        }
        selection.revision = changed_revision;
        prepared
            .with_current_inputs(&access, &[selection], |publication| {
                Box::pin(async move {
                    assert_eq!(
                        publication.inputs()[0].definition.prompt,
                        "Changed instructions"
                    );
                    Ok(())
                })
            })
            .await
            .expect("the shared new revision authorizes the changed bytes");
    }

    #[tokio::test]
    async fn current_input_borrow_does_not_clone_auxiliary_map_or_create_an_activation_owner() {
        let directory = tempfile::tempdir().unwrap();
        let skills_dir = directory.path().join("skills");
        let root = write_skill(&skills_dir, "borrow-only", "borrow", "Instructions")
            .await
            .unwrap();
        fs::write(root.join("large.txt"), vec![b'x'; 2 * 1024 * 1024])
            .await
            .unwrap();
        let store = Arc::new(SkillStore::new(SkillStoreConfig {
            skills_dir,
            ..Default::default()
        }));
        store.initialize().await.unwrap();
        let prepared = store.prepare_current_input_store(None).await.unwrap();
        let catalog = store.skill_catalog_snapshot().await;
        let entry = catalog
            .entries
            .iter()
            .find(|entry| entry.id == "borrow-only")
            .unwrap();
        let selection = crate::WorkflowSelection {
            id: entry.id.clone(),
            source: entry.source,
            revision: entry.revision,
            args: serde_json::json!({}),
        };
        let access = crate::progressive::SkillCatalogEligibility {
            ceiling: None,
            explicit: std::collections::BTreeSet::from([selection.id.clone()]),
            disabled: std::collections::BTreeSet::new(),
            deny_all: false,
        };
        let resources = store
            .skill_resources
            .read()
            .await
            .get("borrow-only")
            .unwrap()
            .clone();
        let map_count = Arc::strong_count(&resources);
        let bytes_count = Arc::strong_count(resources.get("large.txt").unwrap());
        prepared
            .with_current_inputs(
                &access,
                std::slice::from_ref(&selection),
                move |publication| {
                    Box::pin(async move {
                        publication.validate_current()?;
                        assert_eq!(Arc::strong_count(&resources), map_count);
                        assert_eq!(
                            Arc::strong_count(resources.get("large.txt").unwrap()),
                            bytes_count
                        );
                        assert_eq!(publication.inputs()[0].definition.prompt, "Instructions");
                        Ok(())
                    })
                },
            )
            .await
            .unwrap();
        assert_eq!(store.selected_budget().usage(), (0, 0, 0));
        assert!(store
            .activation_descriptor("not-an-activation")
            .await
            .is_none());
        fs::write(
            root.join("workflow.yaml"),
            orchestration_yaml("borrow-only", 7),
        )
        .await
        .unwrap();
        store.reload().await.unwrap();
        let workflow = store
            .workflow_catalog_snapshot()
            .await
            .entries
            .into_iter()
            .find(|entry| entry.id == "borrow-only")
            .unwrap();
        assert_eq!(workflow.kind, crate::WorkflowKind::Orchestration);
        let selection = crate::WorkflowSelection {
            id: workflow.id,
            source: workflow.source,
            revision: workflow.revision,
            args: serde_json::json!({"path":"file.rs"}),
        };
        let prepared = store.prepare_current_input_store(None).await.unwrap();
        assert!(prepared
            .with_current_inputs::<()>(&access, &[selection], |_| Box::pin(async {
                panic!("Orchestration cannot become Instruction input")
            }))
            .await
            .is_err());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cold_bundle_walk_allows_cancellation_on_a_single_runtime_worker() {
        use std::sync::mpsc;
        use std::time::Duration;

        let directory = tempfile::tempdir().unwrap();
        let skills_dir = directory.path().join("skills");
        let id = "cold-inventory";
        let root = write_skill(&skills_dir, id, "Cold inventory", "Instructions")
            .await
            .unwrap();
        fs::write(root.join("zeta.txt"), b"zeta").await.unwrap();
        fs::write(root.join("alpha.txt"), b"alpha").await.unwrap();
        let store = Arc::new(SkillStore::new(SkillStoreConfig {
            skills_dir,
            ..Default::default()
        }));

        let (started, ready) = tokio::sync::oneshot::channel();
        let (entered, physical_walk) = mpsc::channel();
        let (release, blocked) = mpsc::channel();
        let (report, acknowledgement) = mpsc::channel();
        crate::resource_helpers::walk_probe::on_next_walk(root.clone(), move || {
            entered.send(()).unwrap();
            started.send(()).unwrap();
            blocked.recv_timeout(Duration::from_secs(15)).unwrap();
        });
        let watchdog = std::thread::spawn(move || {
            physical_walk.recv_timeout(Duration::from_secs(15)).unwrap();
            let timely_cancel = acknowledgement
                .recv_timeout(Duration::from_secs(5))
                .unwrap_or(false);
            let _ = release.send(());
            timely_cancel
        });

        let loading = store.clone();
        let inventory = tokio::spawn(async move { loading.reload().await });
        tokio::time::timeout(Duration::from_secs(20), ready)
            .await
            .unwrap()
            .unwrap();
        inventory.abort();
        let cancelled = inventory.await.is_err_and(|error| error.is_cancelled());
        let _ = report.send(cancelled);
        assert!(
            watchdog.join().unwrap(),
            "cold inventory blocked the single runtime worker until the walk finished"
        );
        store.reload().await.unwrap();
        store
            .pin_current_activation("reader", &[id.to_string()], None)
            .await
            .unwrap();
        let (definition, _, _, paths) = store
            .get_pinned_skill_with_root("reader", id)
            .await
            .unwrap();
        assert_eq!(definition.prompt, "Instructions");
        assert_eq!(paths, ["alpha.txt", "zeta.txt"]);
        for (path, expected) in [("alpha.txt", &b"alpha"[..]), ("zeta.txt", &b"zeta"[..])] {
            assert_eq!(
                store
                    .read_pinned_skill_resource("reader", id, Path::new(path))
                    .await
                    .unwrap(),
                expected
            );
        }
        fs::remove_dir_all(&root).await.unwrap();
        store.reload().await.unwrap();
        assert!(store.get_skill(id).await.is_err());
    }

    #[tokio::test]
    async fn activation_pins_definition_revision_and_resources_across_reload() {
        let directory = tempfile::tempdir().expect("tempdir");
        let skills_dir = directory.path().join("skills");
        let skill_dir = write_skill(&skills_dir, "revision-demo", "revision N", "prompt N")
            .await
            .expect("skill N");
        fs::create_dir_all(skill_dir.join("references"))
            .await
            .expect("references");
        fs::write(skill_dir.join("references/value.txt"), "resource N")
            .await
            .expect("resource N");
        let store = Arc::new(SkillStore::new(SkillStoreConfig {
            skills_dir,
            ..Default::default()
        }));
        store.initialize().await.expect("initialize");
        let ids = vec!["revision-demo".to_string()];

        let revision_n = store
            .pin_current_activation("session-n", &ids, None)
            .await
            .expect("pin N");
        let (_, _, pinned_revision_n, _) = store
            .get_pinned_skill_with_root("session-n", "revision-demo")
            .await
            .expect("pinned N");
        assert_eq!(
            revision_n.skill_revisions["revision-demo"],
            pinned_revision_n
        );

        let start = Arc::new(tokio::sync::Barrier::new(2));
        let reader_observed_n = Arc::new(tokio::sync::Notify::new());
        let writer_published_n1 = Arc::new(tokio::sync::Notify::new());
        let reader = {
            let store = store.clone();
            let start = start.clone();
            let reader_observed_n = reader_observed_n.clone();
            let writer_published_n1 = writer_published_n1.clone();
            tokio::spawn(async move {
                start.wait().await;
                let before = store
                    .get_pinned_skill_with_root("session-n", "revision-demo")
                    .await
                    .expect("reader observes N before replacement");
                reader_observed_n.notify_one();
                writer_published_n1.notified().await;
                let after = store
                    .get_pinned_skill_with_root("session-n", "revision-demo")
                    .await
                    .expect("reader retains N after replacement");
                let resource = store
                    .read_pinned_skill_resource(
                        "session-n",
                        "revision-demo",
                        Path::new("references/value.txt"),
                    )
                    .await
                    .expect("reader retains resource N");
                (before, after, resource)
            })
        };
        let writer = {
            let store = store.clone();
            let start = start.clone();
            let reader_observed_n = reader_observed_n.clone();
            let writer_published_n1 = writer_published_n1.clone();
            let ids = ids.clone();
            tokio::spawn(async move {
                start.wait().await;
                reader_observed_n.notified().await;
                let staged_skill = skill_dir.join("SKILL.md.next");
                fs::write(
                    &staged_skill,
                    "---\nname: revision-demo\ndescription: revision N+1\n---\nprompt N+1\n",
                )
                .await
                .expect("stage N+1");
                fs::rename(&staged_skill, skill_dir.join("SKILL.md"))
                    .await
                    .expect("publish skill N+1");
                let staged_resource = skill_dir.join("references/value.txt.next");
                fs::write(&staged_resource, "resource N+1")
                    .await
                    .expect("stage resource N+1");
                fs::rename(&staged_resource, skill_dir.join("references/value.txt"))
                    .await
                    .expect("publish resource N+1");
                store.reload().await.expect("reload N+1");
                let revision = store
                    .pin_current_activation("session-n1", &ids, None)
                    .await
                    .expect("pin N+1");
                let new_activation = store
                    .get_pinned_skill_with_root("session-n1", "revision-demo")
                    .await
                    .expect("new activation N+1");
                let resource = store
                    .read_pinned_skill_resource(
                        "session-n1",
                        "revision-demo",
                        Path::new("references/value.txt"),
                    )
                    .await
                    .expect("new resource N+1");
                writer_published_n1.notify_one();
                (revision, new_activation, resource)
            })
        };

        let (before, after, active_resource) = reader.await.expect("reader task");
        let (revision_n1, new_activation, new_resource) = writer.await.expect("writer task");
        assert_eq!(before.0.prompt, "prompt N");
        assert_eq!(after.0.prompt, "prompt N");
        assert_eq!(before.2, pinned_revision_n);
        assert_eq!(after.2, pinned_revision_n);
        assert_eq!(active_resource, b"resource N");
        assert_eq!(new_activation.0.prompt, "prompt N+1");
        assert!(new_activation.2 > after.2);
        assert_eq!(
            revision_n1.skill_revisions["revision-demo"],
            new_activation.2
        );
        assert_eq!(new_resource, b"resource N+1");
    }

    #[tokio::test]
    async fn activation_capacity_does_not_evict_live_sessions() {
        let directory = tempfile::tempdir().expect("tempdir");
        let skills_dir = directory.path().join("skills");
        write_skill(&skills_dir, "bounded", "bounded", "bounded")
            .await
            .expect("skill");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir,
            ..Default::default()
        });
        store.initialize().await.expect("initialize");
        let ids = vec!["bounded".to_string()];
        for index in 0..super::MAX_PINNED_SKILL_ACTIVATIONS {
            store
                .pin_current_activation(&format!("active-{index}"), &ids, None)
                .await
                .expect("capacity slot");
        }
        let error = store
            .pin_current_activation("over-capacity", &ids, None)
            .await
            .expect_err("must reject instead of evicting a live activation");
        assert!(error.to_string().contains("capacity"));
        assert!(store.activation_descriptor("active-0").await.is_some());

        store.release_activation("active-0").await;
        store
            .pin_current_activation("after-release", &ids, None)
            .await
            .expect("released slot is reusable");
    }

    #[tokio::test]
    async fn durable_restore_capacity_failure_preserves_existing_activations() {
        let directory = tempfile::tempdir().expect("tempdir");
        let skills_dir = directory.path().join("skills");
        write_skill(&skills_dir, "bounded", "bounded", "bounded")
            .await
            .expect("skill");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir,
            ..Default::default()
        });
        store.initialize().await.expect("initialize");
        let ids = vec!["bounded".to_string()];
        for index in 0..super::MAX_PINNED_SKILL_ACTIVATIONS {
            store
                .pin_current_activation(&format!("active-{index}"), &ids, None)
                .await
                .expect("capacity slot");
        }
        let snapshot = store
            .export_activation_snapshot("active-0")
            .await
            .expect("durable snapshot");
        let error = store
            .restore_activation_snapshot("restore-over-capacity", snapshot)
            .await
            .expect_err("restore must fail atomically at capacity");
        assert!(error.to_string().contains("capacity"));
        assert!(store.activation_descriptor("active-0").await.is_some());
        assert!(store
            .activation_descriptor("restore-over-capacity")
            .await
            .is_none());
    }

    #[tokio::test]
    async fn invalid_transition_preserves_lkg_definition_and_resources_until_recovery() {
        let directory = tempfile::tempdir().expect("tempdir");
        let skills_dir = directory.path().join("skills");
        let skill_dir = write_skill(&skills_dir, "lkg-demo", "valid N", "prompt N")
            .await
            .expect("skill N");
        fs::create_dir_all(skill_dir.join("references"))
            .await
            .expect("references");
        fs::write(skill_dir.join("references/value.txt"), "resource N")
            .await
            .expect("resource N");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir: skills_dir.clone(),
            ..Default::default()
        });
        store.initialize().await.expect("initialize");
        let ids = vec!["lkg-demo".to_string()];
        store
            .pin_current_activation("active-n", &ids, None)
            .await
            .expect("active N");

        fs::write(skill_dir.join("SKILL.md"), "---\nname: [\n")
            .await
            .expect("corrupt skill");
        fs::write(skill_dir.join("references/value.txt"), "corrupt resource")
            .await
            .expect("corrupt resource");
        store.reload().await.expect("publish invalid LKG");
        store
            .pin_current_activation("invalid-new", &ids, None)
            .await
            .expect("pin retained LKG");
        let pinned = store
            .export_activation_snapshot("invalid-new")
            .await
            .unwrap();
        assert_eq!(
            pinned.skills["lkg-demo"].catalog_entry.status,
            WorkflowStatus::Invalid
        );
        assert_eq!(
            store
                .get_pinned_skill_with_root("invalid-new", "lkg-demo")
                .await
                .expect("retained definition")
                .0
                .prompt,
            "prompt N"
        );
        assert_eq!(
            store
                .read_pinned_skill_resource(
                    "invalid-new",
                    "lkg-demo",
                    Path::new("references/value.txt"),
                )
                .await
                .expect("retained resource"),
            b"resource N"
        );

        write_skill(&skills_dir, "lkg-demo", "valid N+1", "prompt N+1")
            .await
            .expect("recover skill");
        fs::write(skill_dir.join("references/value.txt"), "resource N+1")
            .await
            .expect("recover resource");
        store.reload().await.expect("recover N+1");
        store
            .pin_current_activation("recovered-new", &ids, None)
            .await
            .expect("pin recovered");
        assert_eq!(
            store
                .get_pinned_skill_with_root("active-n", "lkg-demo")
                .await
                .expect("old active N")
                .0
                .prompt,
            "prompt N"
        );
        assert_eq!(
            store
                .get_pinned_skill_with_root("recovered-new", "lkg-demo")
                .await
                .expect("new recovered N+1")
                .0
                .prompt,
            "prompt N+1"
        );
    }

    #[tokio::test]
    async fn direct_activation_replaces_same_ids_when_mode_changes() {
        let directory = tempfile::tempdir().expect("tempdir");
        let skills_dir = directory.path().join("skills");
        write_skill(&skills_dir, "mode-demo", "default", "default prompt")
            .await
            .expect("default skill");
        write_skill(
            &directory.path().join("skills-fast"),
            "mode-demo",
            "fast",
            "fast prompt",
        )
        .await
        .expect("fast skill");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir,
            ..Default::default()
        });
        store.initialize().await.expect("initialize");
        let ids = vec!["mode-demo".to_string()];
        store
            .pin_current_activation("mode-session", &ids, None)
            .await
            .expect("default pin");
        let descriptor = store
            .pin_current_activation("mode-session", &ids, Some("fast"))
            .await
            .expect("mode replacement");
        assert_eq!(descriptor.selected_skill_mode.as_deref(), Some("fast"));
        assert_eq!(
            store
                .get_pinned_skill_with_root("mode-session", "mode-demo")
                .await
                .expect("fast activation")
                .0
                .prompt,
            "fast prompt"
        );
    }

    #[tokio::test]
    async fn pinned_allowed_tools_use_pinned_definition_and_honor_live_disabled_skills() {
        let directory = tempfile::tempdir().expect("tempdir");
        let skills_dir = directory.path().join("skills");
        let skill_dir = skills_dir.join("tools-demo");
        fs::create_dir_all(&skill_dir).await.expect("skill root");
        fs::write(
            skill_dir.join("SKILL.md"),
            "---\nname: tools-demo\ndescription: tools N\nallowed-tools:\n  - read_file\n---\ntools N\n",
        )
        .await
        .expect("tools N");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir,
            ..Default::default()
        });
        store.initialize().await.expect("initialize");
        let ids = vec!["tools-demo".to_string()];
        store
            .pin_current_activation("tools-n", &ids, None)
            .await
            .expect("pin tools N");

        fs::write(
            skill_dir.join("SKILL.md"),
            "---\nname: tools-demo\ndescription: tools N+1\nallowed-tools:\n  - write_file\n---\ntools N+1\n",
        )
        .await
        .expect("tools N+1");
        store.reload().await.expect("reload tools N+1");
        assert_eq!(
            store
                .pinned_allowed_tools("tools-n", &std::collections::BTreeSet::new())
                .await
                .expect("pinned tools"),
            vec!["Read"]
        );
        assert_eq!(
            store
                .pinned_allowed_tools(
                    "tools-n",
                    &std::collections::BTreeSet::from(["tools-demo".to_string()]),
                )
                .await
                .expect("disabled pinned tools"),
            Vec::<String>::new()
        );
        store
            .pin_current_activation("tools-n1", &ids, None)
            .await
            .expect("pin tools N+1");
        assert_eq!(
            store
                .pinned_allowed_tools("tools-n1", &std::collections::BTreeSet::new())
                .await
                .expect("new tools"),
            vec!["Write"]
        );
    }

    #[tokio::test]
    async fn release_does_not_require_cached_workspace_to_still_exist() {
        let directory = tempfile::tempdir().expect("tempdir");
        let workspace = directory.path().join("workspace");
        let project_skills = workspace.join(".bamboo/skills");
        write_skill(
            &project_skills,
            "workspace-release",
            "workspace release",
            "workspace release",
        )
        .await
        .expect("workspace skill");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir: directory.path().join("data/skills"),
            ..Default::default()
        });
        store.initialize().await.expect("initialize");
        let workspace_store = store
            .skill_store_for_workspace(&workspace)
            .await
            .expect("workspace store");
        workspace_store
            .pin_current_activation(
                "deleted-workspace-session",
                &["workspace-release".to_string()],
                None,
            )
            .await
            .expect("workspace activation");
        fs::remove_dir_all(&workspace)
            .await
            .expect("delete workspace");

        let cached_after_delete = store
            .skill_store_for_workspace(&workspace)
            .await
            .expect("deleted workspace must resolve cached immutable store");
        assert!(Arc::ptr_eq(&workspace_store, &cached_after_delete));
        assert_eq!(
            cached_after_delete
                .get_pinned_skill_with_root("deleted-workspace-session", "workspace-release")
                .await
                .expect("pinned definition after delete")
                .0
                .prompt,
            "workspace release"
        );

        store
            .release_activation_across_cached_scopes("deleted-workspace-session")
            .await;
        assert!(workspace_store
            .activation_descriptor("deleted-workspace-session")
            .await
            .is_none());
    }

    #[tokio::test]
    async fn release_reaches_project_and_nested_mode_pins_without_touching_other_sessions() {
        let directory = tempfile::tempdir().expect("tempdir");
        let skills_dir = directory.path().join("skills");
        let project_home = directory.path().join("project");
        let workspace = directory.path().join("workspace");
        fs::create_dir_all(&project_home).await.unwrap();
        fs::create_dir_all(&workspace).await.unwrap();
        write_skill(&skills_dir, "release-scope", "scope", "private scope")
            .await
            .unwrap();
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir,
            ..Default::default()
        });
        store.initialize().await.unwrap();
        let project_id = bamboo_domain::ProjectId::new();
        let project = store
            .skill_store_for_project_workspace(&project_id, &project_home, Some(&workspace))
            .await
            .unwrap();
        let mode = project
            .skill_store_for_mode(Some("code"))
            .await
            .unwrap()
            .unwrap();
        let ids = ["release-scope".to_string()];
        project
            .pin_current_activation("retiring-session", &ids, None)
            .await
            .unwrap();
        mode.pin_current_activation("retiring-session", &ids, None)
            .await
            .unwrap();
        mode.pin_current_activation("other-session", &ids, None)
            .await
            .unwrap();
        fs::remove_dir_all(project_home).await.unwrap();
        fs::remove_dir_all(workspace).await.unwrap();

        store
            .release_activation_across_cached_scopes("retiring-session")
            .await;

        assert!(project
            .activation_descriptor("retiring-session")
            .await
            .is_none());
        assert!(mode
            .activation_descriptor("retiring-session")
            .await
            .is_none());
        assert!(mode.activation_descriptor("other-session").await.is_some());
    }

    #[tokio::test]
    async fn oversized_reload_isolates_bundle_and_preserves_last_known_good_bytes() {
        let directory = tempfile::tempdir().expect("tempdir");
        let skills_dir = directory.path().join("skills");
        let skill_dir = write_skill(&skills_dir, "bounded-bytes", "bounded", "prompt N")
            .await
            .expect("skill");
        fs::create_dir_all(skill_dir.join("references"))
            .await
            .expect("references");
        fs::write(skill_dir.join("references/value.txt"), vec![b'a'; 32])
            .await
            .expect("resource N");
        let store = SkillStore::new_with_snapshot_limits(
            SkillStoreConfig {
                skills_dir,
                ..Default::default()
            },
            super::SkillSnapshotLimits {
                max_file_bytes: 128,
                max_skill_bytes: 512,
                max_publication_bytes: 4096,
                max_retained_bytes: 2048,
            },
        );
        store.reload().await.expect("publish N");
        let catalog_n = store.skill_catalog_snapshot().await;
        let ids = vec!["bounded-bytes".to_string()];
        store
            .pin_current_activation("bounded-active", &ids, None)
            .await
            .expect("pin N");
        fs::write(skill_dir.join("references/value.txt"), vec![b'b'; 129])
            .await
            .expect("oversize resource");
        let skills_root = skill_dir.parent().unwrap();
        write_skill(skills_root, "bounded-bytes", "bounded", "prompt N+1")
            .await
            .expect("replacement definition paired with oversized resource");
        write_skill(skills_root, "healthy", "healthy", "ready")
            .await
            .expect("unrelated skill");
        store.reload().await.expect("publish healthy entries");
        let invalid = store.skill_catalog_snapshot().await;
        let invalid_entry = invalid
            .entries
            .iter()
            .find(|entry| entry.id == "bounded-bytes")
            .unwrap();
        assert_eq!(invalid_entry.status, WorkflowStatus::Invalid);
        assert!(invalid_entry
            .last_error
            .as_deref()
            .unwrap()
            .contains("per-file limit"));
        let original = catalog_n
            .entries
            .iter()
            .find(|entry| entry.id == "bounded-bytes")
            .unwrap();
        assert_eq!(invalid_entry.content_digest, original.content_digest);
        assert_eq!(
            store.get_skill("bounded-bytes").await.unwrap().prompt,
            "prompt N"
        );
        assert_eq!(store.get_skill("healthy").await.unwrap().prompt, "ready");
        store.reload().await.expect("repeat invalid reload");
        assert_eq!(store.skill_catalog_snapshot().await, invalid);
        assert_eq!(
            store
                .get_pinned_skill_with_root("bounded-active", "bounded-bytes")
                .await
                .expect("old pin")
                .0
                .prompt,
            "prompt N"
        );

        store.release_activation("bounded-active").await;
        store
            .pin_current_activation("bounded-lkg", &ids, None)
            .await
            .expect("new legacy activation uses only the published LKG");
        assert_eq!(
            store
                .read_pinned_skill_resource(
                    "bounded-lkg",
                    "bounded-bytes",
                    Path::new("references/value.txt"),
                )
                .await
                .expect("LKG resource"),
            vec![b'a'; 32]
        );
        store.release_activation("bounded-lkg").await;
        fs::write(skill_dir.join("references/value.txt"), vec![b'c'; 32])
            .await
            .expect("bounded resource");
        store.reload().await.expect("recovered publication");
        assert_eq!(
            store.get_skill("bounded-bytes").await.unwrap().prompt,
            "prompt N+1"
        );
        store
            .pin_current_activation("bounded-reused", &ids, None)
            .await
            .expect("released retained budget is reusable");
    }

    #[tokio::test]
    async fn retained_distinct_generation_budget_rejects_new_pin_without_evicting_old() {
        let directory = tempfile::tempdir().expect("tempdir");
        let skills_dir = directory.path().join("skills");
        let skill_dir = write_skill(&skills_dir, "generation-budget", "budget", "prompt N")
            .await
            .expect("skill N");
        fs::create_dir_all(skill_dir.join("references"))
            .await
            .expect("references");
        fs::write(skill_dir.join("references/value.txt"), vec![b'n'; 32])
            .await
            .expect("resource N");
        let definition_n = serde_json::to_vec(&crate::SkillDefinition::new(
            "generation-budget",
            "generation-budget",
            "budget",
            "prompt N",
        ))
        .expect("definition N")
        .len();
        let definition_n1 = serde_json::to_vec(&crate::SkillDefinition::new(
            "generation-budget",
            "generation-budget",
            "budget",
            "prompt N+1",
        ))
        .expect("definition N+1")
        .len();
        let store = SkillStore::new_with_snapshot_limits(
            SkillStoreConfig {
                skills_dir,
                ..Default::default()
            },
            super::SkillSnapshotLimits {
                max_file_bytes: 256,
                max_skill_bytes: 1024,
                max_publication_bytes: 2048,
                max_retained_bytes: definition_n + definition_n1 + 65,
            },
        );
        store.reload().await.expect("publish N");
        let ids = vec!["generation-budget".to_string()];
        store
            .pin_current_activation("active-n", &ids, None)
            .await
            .expect("pin N");
        write_skill(
            skill_dir.parent().expect("skills root"),
            "generation-budget",
            "budget",
            "prompt N+1",
        )
        .await
        .expect("skill N+1");
        fs::write(skill_dir.join("references/value.txt"), vec![b'1'; 32])
            .await
            .expect("resource N+1");
        store.reload().await.expect("publish N+1");
        let catalog_n1 = store.skill_catalog_snapshot().await;
        let error = store
            .pin_current_activation("new-n1", &ids, None)
            .await
            .expect_err("N and current N+1 fit, but pinning retained N+1 must exceed budget");
        assert!(error.to_string().contains("budget"));
        assert_eq!(store.skill_catalog_snapshot().await, catalog_n1);
        assert_eq!(
            store
                .read_pinned_skill_resource(
                    "active-n",
                    "generation-budget",
                    Path::new("references/value.txt"),
                )
                .await
                .expect("active N retained"),
            vec![b'n'; 32]
        );
        store.release_activation("active-n").await;
        store
            .pin_current_activation("new-n1", &ids, None)
            .await
            .expect("release frees N generation budget");
        assert_eq!(
            store
                .get_pinned_skill_with_root("new-n1", "generation-budget")
                .await
                .expect("N+1 pin")
                .0
                .prompt,
            "prompt N+1"
        );
    }

    #[tokio::test]
    async fn publication_without_a_cache_observation_keeps_no_reuse_candidates() {
        let dir = tempfile::tempdir().unwrap();
        let skills = dir.path().join("skills");
        write_skill(&skills, "available", "available", "Body")
            .await
            .unwrap();
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir: skills,
            ..Default::default()
        });
        let mut winners = super::refresh::Winners::new();
        let _reload = store.reload_lock.lock().await;
        assert_eq!(
            store
                .prepare_publication(
                    Some(&store),
                    &super::refresh::Reusable::new(),
                    None,
                    &mut winners
                )
                .await
                .unwrap(),
            Some(1)
        );
        assert!(winners.is_empty());
        assert!(store.get_skill("available").await.is_ok());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reclaimed_scope_keeps_its_publication_charge_while_a_cancelled_probe_finishes() {
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("workspace");
        let global = dir.path().join("skills");
        let skill = write_skill(
            &workspace.join(".bamboo/skills"),
            "reading",
            "Reading",
            "Body",
        )
        .await
        .unwrap();
        fs::write(skill.join("data.bin"), vec![b'x'; 4096])
            .await
            .unwrap();
        let mut manager = SkillStore::new(SkillStoreConfig {
            skills_dir: global.clone(),
            ..Default::default()
        });
        // Install the real scoped publication without a native watcher racing reclamation.
        let scoped = manager.new_scoped_store(
            SkillStoreConfig {
                skills_dir: global.clone(),
                project_dir: Some(workspace.clone()),
                active_mode: None,
            },
            None,
            Some(workspace.clone()),
        );
        {
            let _admission = manager.retained_budget.scoped_admission.write().await;
            manager.load_scoped_store(&scoped).await.unwrap();
            manager
                .scoped_stores
                .write()
                .await
                .workspaces
                .insert(workspace, scoped.clone());
        }
        let weak = Arc::downgrade(&scoped);
        let (ready, started) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        scoped.set_projection_hook(move || {
            ready.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
        });
        let reader = tokio::spawn(async move {
            let access = crate::progressive::SkillCatalogEligibility {
                ceiling: None,
                explicit: Default::default(),
                disabled: Default::default(),
                deny_all: false,
            };
            scoped.progressive_catalog_for_mode(None, &access).await
        });
        started.await.unwrap();
        let charged = manager.retained_budget.retained_bytes();
        assert!(charged >= 4096);
        reader.abort();
        assert!(reader.await.unwrap_err().is_cancelled());
        assert!(manager.reclaim_one_scoped_store().await);
        assert!(weak.upgrade().is_none());
        assert_eq!(manager.retained_budget.retained_bytes(), charged);
        manager.snapshot_limits.max_retained_bytes = charged;
        write_skill(&global, "other", "Other", "Body")
            .await
            .unwrap();
        assert!(matches!(
            manager.reload().await,
            Err(crate::SkillError::PublicationBudgetExceeded { .. })
        ));
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while manager.retained_budget.retained_bytes() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(manager.reload().await.unwrap(), 1);
    }

    #[tokio::test]
    async fn project_workspace_admission_reclaims_idle_workspace_at_global_budget() {
        let directory = tempfile::tempdir().expect("tempdir");
        let workspace_a = directory.path().join("workspace-a");
        let workspace_b = directory.path().join("workspace-b");
        let project_home = directory.path().join("project");
        let project_id = bamboo_domain::ProjectId::new();
        fs::create_dir(&project_home).await.expect("project home");
        for workspace in [&workspace_a, &workspace_b] {
            let root = write_skill(
                &workspace.join(".bamboo/skills"),
                "publication-demo",
                "publication",
                "publication",
            )
            .await
            .expect("workspace skill");
            fs::create_dir_all(root.join("references"))
                .await
                .expect("references");
            fs::write(root.join("references/value.bin"), vec![b'x'; 128])
                .await
                .expect("resource");
        }
        let store = SkillStore::new_with_snapshot_limits(
            SkillStoreConfig {
                skills_dir: directory.path().join("data/skills"),
                ..Default::default()
            },
            super::SkillSnapshotLimits {
                max_file_bytes: 256,
                max_skill_bytes: 1024,
                max_publication_bytes: 1024,
                max_retained_bytes: 400,
            },
        );
        store.reload().await.expect("empty root publication");
        let first = store
            .skill_store_for_workspace(&workspace_a)
            .await
            .expect("first workspace publication fits");
        let old = first.skill_catalog_snapshot().await.entries.remove(0);
        let first_weak = Arc::downgrade(&first);
        let mut watcher = first.subscribe_watcher_test_state();
        let error = store
            .skill_store_for_project_workspace(&project_id, &project_home, Some(&workspace_b))
            .await
            .err()
            .expect("a held workspace publication still counts against the shared budget");
        assert!(matches!(
            error,
            crate::SkillError::PublicationBudgetExceeded { .. }
        ));
        assert!(error
            .to_string()
            .contains("global workflow snapshot budget"));
        drop(first);

        let second = store
            .skill_store_for_project_workspace(&project_id, &project_home, Some(&workspace_b))
            .await
            .expect("Project/workspace can reclaim the idle workspace");
        assert!(first_weak.upgrade().is_none());
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while watcher.borrow_and_update().phase != SkillWatcherTestPhase::Stopped {
                watcher.changed().await.expect("watcher stopped");
            }
        })
        .await
        .expect("native watcher exits without another filesystem event");
        let second_weak = Arc::downgrade(&second);
        drop(second);

        write_skill(
            &workspace_a.join(".bamboo/skills"),
            "publication-demo",
            "publication",
            "replacement",
        )
        .await
        .expect("edit retired workspace");
        let recreated = store
            .skill_store_for_workspace(&workspace_a)
            .await
            .expect("workspace can reclaim the idle Project/workspace");
        assert!(second_weak.upgrade().is_none());
        let current = recreated.skill_catalog_snapshot().await.entries.remove(0);
        assert_eq!(old.id, current.id);
        assert_eq!(old.source, current.source);
        assert_ne!(old.content_digest, current.content_digest);
        assert!(current.revision > old.revision);
    }

    #[tokio::test]
    async fn hot_reload_reclaims_idle_shared_budget_without_retiring_held_or_pinned_store() {
        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path().join("workspace");
        let skills_dir = directory.path().join("global-skills");
        let workspace_root = write_skill(
            &workspace.join(".bamboo/skills"),
            "pressure-skill",
            "Pressure Skill",
            "Instructions",
        )
        .await
        .unwrap();
        fs::write(workspace_root.join("data.bin"), vec![b'x'; 128])
            .await
            .unwrap();
        let mut store = SkillStore::new(SkillStoreConfig {
            skills_dir: skills_dir.clone(),
            ..Default::default()
        });
        store.reload().await.unwrap();
        let original = store.skill_catalog_snapshot().await;
        let workspace_store = store.new_scoped_store(
            SkillStoreConfig {
                skills_dir: skills_dir.clone(),
                project_dir: Some(workspace.clone()),
                active_mode: None,
            },
            None,
            Some(workspace.clone()),
        );
        // Populate the real cache under the admission guard without starting a
        // filesystem watcher that could reload between the assertions.
        {
            let _admission = store.retained_budget.scoped_admission.write().await;
            store.load_scoped_store(&workspace_store).await.unwrap();
            store
                .scoped_stores
                .write()
                .await
                .workspaces
                .insert(workspace, workspace_store.clone());
        }
        let workspace_bytes = store.retained_budget.retained_bytes();
        let cached = Arc::downgrade(&workspace_store);
        let global_root = write_skill(
            &skills_dir,
            "pressure-skill",
            "Pressure Skill",
            "Instructions",
        )
        .await
        .unwrap();
        let resource = global_root.join("data.bin");
        fs::write(&resource, vec![b'y'; 128]).await.unwrap();

        store.snapshot_limits.max_retained_bytes = workspace_bytes + 32;
        assert!(store.reload().await.is_err());
        assert_eq!(store.skill_catalog_snapshot().await, original);

        let pin = workspace_store
            .pin_current_activation("hot-reload-pin", &["pressure-skill".into()], None)
            .await
            .unwrap();
        store.snapshot_limits.max_retained_bytes = store.retained_budget.retained_bytes();
        drop(workspace_store);
        assert!(store.reload().await.is_err());
        assert_eq!(
            cached
                .upgrade()
                .unwrap()
                .activation_descriptor("hot-reload-pin")
                .await,
            Some(pin)
        );
        assert_eq!(store.skill_catalog_snapshot().await, original);

        store
            .release_activation_across_cached_scopes("hot-reload-pin")
            .await;
        store.snapshot_limits.max_retained_bytes = workspace_bytes + 32;
        fs::write(&resource, vec![b'y'; workspace_bytes + 32])
            .await
            .unwrap();
        assert!(store.reload().await.is_err());
        assert!(cached.upgrade().is_some());
        assert_eq!(store.skill_catalog_snapshot().await, original);

        fs::write(&resource, vec![b'y'; 128]).await.unwrap();
        store
            .reload()
            .await
            .expect("hot reload can reclaim the now-idle workspace publication");
        assert!(cached.upgrade().is_none());
        let published = store.skill_catalog_snapshot().await;
        assert_eq!(published.entries.len(), 1);
        assert!(published.revision > original.revision);
        assert!(store.retained_budget.retained_bytes() <= store.snapshot_limits.max_retained_bytes);

        store.reload().await.unwrap();
        assert_eq!(store.skill_catalog_snapshot().await, published);
    }

    #[tokio::test]
    async fn budget_pressure_preserves_a_pinned_mode_and_its_project_scope() {
        let directory = tempfile::tempdir().expect("tempdir");
        let first_path = directory.path().join("pinned");
        let second_path = directory.path().join("incoming");
        for (workspace, value) in [(&first_path, b'1'), (&second_path, b'2')] {
            let root = write_skill(
                &workspace.join(".bamboo/skills"),
                "pressure-skill",
                "Pressure Skill",
                "Instructions",
            )
            .await
            .unwrap();
            fs::write(root.join("data.bin"), vec![value; 128])
                .await
                .unwrap();
        }
        let project_home = directory.path().join("project");
        fs::create_dir(&project_home).await.unwrap();
        let project_id = bamboo_domain::ProjectId::new();
        let mut store = SkillStore::new(SkillStoreConfig {
            skills_dir: directory.path().join("data/skills"),
            ..Default::default()
        });
        let project = store
            .skill_store_for_project_workspace(&project_id, &project_home, Some(&first_path))
            .await
            .unwrap();
        let mode = project.retain_mode_store(Some("code")).await.unwrap();
        let original_project = Arc::downgrade(&project);
        let original_mode = Arc::downgrade(&mode);
        store.snapshot_limits.max_retained_bytes = store.retained_budget.retained_bytes();
        drop(project);

        assert!(store.skill_store_for_workspace(&second_path).await.is_err());
        assert!(original_project.upgrade().is_some());
        let pinned = mode
            .pin_current_activation("suspended", &["pressure-skill".into()], None)
            .await
            .unwrap();
        // Leave enough budget for the existing publications and suspended
        // activation, then make the next scope admission cross that limit.
        store.snapshot_limits.max_retained_bytes = store.retained_budget.retained_bytes();
        drop(mode);
        assert!(store.skill_store_for_workspace(&second_path).await.is_err());
        let project = original_project
            .upgrade()
            .expect("pinned mode retains parent");
        let mode = project.retain_mode_store(Some("code")).await.unwrap();
        assert!(Arc::ptr_eq(&mode, &original_mode.upgrade().unwrap()));
        assert_eq!(mode.activation_descriptor("suspended").await, Some(pinned));
        assert_eq!(
            mode.read_pinned_skill_resource("suspended", "pressure-skill", Path::new("data.bin"))
                .await
                .unwrap(),
            vec![b'1'; 128]
        );

        drop(mode);
        drop(project);
        store
            .release_activation_across_cached_scopes("suspended")
            .await;
        store
            .skill_store_for_workspace(&second_path)
            .await
            .expect("released scope can make room for the new workspace");
        assert!(original_mode.upgrade().is_none());
        assert!(store.retained_budget.retained_bytes() <= store.snapshot_limits.max_retained_bytes);
    }

    #[tokio::test]
    async fn budget_pressure_reclaims_idle_mode_under_protected_project() {
        let directory = tempfile::tempdir().expect("tempdir");
        let project_workspace = directory.path().join("pinned");
        let incoming_workspace = directory.path().join("incoming");
        for (workspace, value) in [(&project_workspace, b'1'), (&incoming_workspace, b'2')] {
            let root = write_skill(
                &workspace.join(".bamboo/skills"),
                "pressure-skill",
                "Pressure Skill",
                "Instructions",
            )
            .await
            .unwrap();
            fs::write(root.join("data.bin"), vec![value; 128])
                .await
                .unwrap();
        }
        let project_home = directory.path().join("project");
        fs::create_dir(&project_home).await.unwrap();
        let project_id = bamboo_domain::ProjectId::new();
        let mut store = SkillStore::new(SkillStoreConfig {
            skills_dir: directory.path().join("data/skills"),
            ..Default::default()
        });
        let project = store
            .skill_store_for_project_workspace(&project_id, &project_home, Some(&project_workspace))
            .await
            .unwrap();
        let pinned = project
            .pin_current_activation("suspended", &["pressure-skill".into()], None)
            .await
            .unwrap();
        let mode = project.retain_mode_store(Some("code")).await.unwrap();
        let original_mode = Arc::downgrade(&mode);
        drop(mode);
        store.snapshot_limits.max_retained_bytes = store.retained_budget.retained_bytes();

        store
            .skill_store_for_workspace(&incoming_workspace)
            .await
            .expect("reclaim idle mode bytes through the held and pinned parent");
        assert!(original_mode.upgrade().is_none());
        let current_project = store
            .skill_store_for_project_workspace(&project_id, &project_home, Some(&project_workspace))
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&project, &current_project));
        assert_eq!(
            current_project.activation_descriptor("suspended").await,
            Some(pinned)
        );
        assert_eq!(
            current_project
                .read_pinned_skill_resource("suspended", "pressure-skill", Path::new("data.bin"))
                .await
                .unwrap(),
            vec![b'1'; 128]
        );
    }

    #[tokio::test]
    async fn empty_workspace_store_cache_is_globally_bounded() {
        let directory = tempfile::tempdir().expect("tempdir");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir: directory.path().join("data/skills"),
            ..Default::default()
        });
        let overflow = directory.path().join("workspace-overflow");
        fs::create_dir_all(&overflow)
            .await
            .expect("overflow workspace");
        let paths = (0..super::MAX_CACHED_WORKSPACE_STORES)
            .map(|index| directory.path().join(format!("workspace-{index}")))
            .collect::<Vec<_>>();
        for workspace in &paths {
            fs::create_dir_all(workspace).await.expect("workspace");
        }
        let mut held = Vec::new();
        for workspace in &paths {
            held.push(
                store
                    .skill_store_for_workspace(workspace)
                    .await
                    .expect("bounded workspace store slot"),
            );
        }
        let error = store
            .skill_store_for_workspace(&overflow)
            .await
            .err()
            .expect("empty workspace stores must be capped");
        assert!(error.to_string().contains("workspace store capacity"));
        let retired = Arc::downgrade(held.last().unwrap());
        held.pop();
        store
            .skill_store_for_workspace(&overflow)
            .await
            .expect("count pressure can reuse an idle slot");
        assert!(retired.upgrade().is_none());
        assert_eq!(
            store.cached_workspace_stores().await.len(),
            super::MAX_CACHED_WORKSPACE_STORES
        );
    }

    #[tokio::test]
    async fn global_legacy_workflow_is_discovered_without_materializing_a_skill() {
        let directory = tempfile::tempdir().expect("tempdir");
        let data = directory.path().join("data");
        let workflows = data.join("workflows");
        fs::create_dir_all(&workflows).await.expect("workflows");
        let source = workflows.join("daily-report.md");
        fs::write(
            &source,
            "---\ndescription: Use for the daily report.\n---\nReport instructions.\n",
        )
        .await
        .expect("legacy workflow");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir: data.join("skills"),
            ..Default::default()
        });

        store.initialize().await.expect("initialize");
        let catalog = store.workflow_catalog_snapshot().await;
        let entry = catalog
            .public_workflows()
            .entries
            .into_iter()
            .find(|entry| entry.id == "daily-report")
            .expect("legacy workflow");
        assert!(entry.legacy);
        assert_eq!(
            entry.migration_status,
            Some(crate::LegacyWorkflowMigrationStatus::Available)
        );
        assert!(source.exists());
        assert!(
            !data.join("skills/daily-report/SKILL.md").exists(),
            "discovery must not turn a Workflow into a Skill"
        );

        store.reload().await.expect("reload");
        assert!(
            !data.join("skills/daily-report/SKILL.md").exists(),
            "reload must remain read-only for legacy Workflow sources"
        );
    }

    #[tokio::test]
    async fn same_id_skill_and_legacy_workflow_publish_independent_winners() {
        let directory = tempfile::tempdir().expect("tempdir");
        let data = directory.path().join("data");
        let skill_root = write_skill(
            &data.join("skills"),
            "shared",
            "Independent Skill",
            "Skill instructions.",
        )
        .await
        .expect("skill");
        let workflow_source = data.join("workflows/shared.md");
        fs::create_dir_all(workflow_source.parent().unwrap())
            .await
            .expect("workflows");
        fs::write(
            &workflow_source,
            "---\ndescription: Independent Workflow\n---\nWorkflow instructions.\n",
        )
        .await
        .expect("workflow");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir: data.join("skills"),
            ..Default::default()
        });
        store.initialize().await.expect("initialize");

        let skills = store.list_skills(None, false).await;
        let shared = skills
            .iter()
            .filter(|skill| skill.id == "shared")
            .collect::<Vec<_>>();
        assert_eq!(shared.len(), 1);
        assert_eq!(shared[0].description, "Independent Skill");
        let (skill_catalog, workflow_catalog) = store.command_catalog_snapshots().await;
        assert_eq!(
            skill_catalog.revision, workflow_catalog.revision,
            "cross-namespace readers must observe one publication generation"
        );
        let skill_entry = skill_catalog
            .entries
            .iter()
            .find(|entry| entry.id == "shared")
            .expect("skill winner");
        assert!(skill_entry.winner);
        assert!(!skill_entry.legacy);
        assert_eq!(skill_entry.description, "Independent Skill");
        let workflow_entry = workflow_catalog
            .entries
            .iter()
            .find(|entry| entry.id == "shared")
            .expect("workflow winner");
        assert!(workflow_entry.winner);
        assert_eq!(
            workflow_entry.migration_status,
            Some(crate::LegacyWorkflowMigrationStatus::Available)
        );
        assert_eq!(workflow_entry.description, "Independent Workflow");
        assert_eq!(store.get_skill_root("shared").await.unwrap(), skill_root);
        assert_eq!(
            store.get_workflow_root("shared").await.unwrap(),
            workflow_source
        );
    }

    #[tokio::test]
    async fn authoritative_legacy_source_wins_over_stale_automatic_import_bundle() {
        let directory = tempfile::tempdir().expect("tempdir");
        let data = directory.path().join("data");
        let source = data.join("workflows/legacy.md");
        fs::create_dir_all(source.parent().unwrap())
            .await
            .expect("workflows");
        fs::write(
            &source,
            "---\ndescription: Current Workflow description.\n---\nCurrent Workflow body.\n",
        )
        .await
        .expect("source");
        let bundle = data.join("skills/legacy/SKILL.md");
        fs::create_dir_all(bundle.parent().unwrap())
            .await
            .expect("skills");
        let stale = format!(
            "---\nname: legacy\ndescription: Stale imported description\nmetadata:\n  legacy_import: true\n  legacy_name: legacy\n  original_source: '{}'\n---\nStale copied body.\n",
            source.display()
        );
        fs::write(&bundle, &stale).await.expect("stale bundle");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir: data.join("skills"),
            ..Default::default()
        });

        store.initialize().await.expect("initialize");
        assert!(store.get_skill("legacy").await.is_err());
        assert!(store
            .skill_catalog_snapshot()
            .await
            .entries
            .iter()
            .all(|entry| entry.id != "legacy"));
        let entry = store
            .workflow_catalog_snapshot()
            .await
            .public_workflows()
            .entries
            .into_iter()
            .find(|entry| entry.id == "legacy")
            .expect("workflow catalog entry");
        assert_eq!(entry.description, "Current Workflow description.");
        assert_eq!(
            entry.migration_status,
            Some(crate::LegacyWorkflowMigrationStatus::Available)
        );
        assert!(entry.shadowed_candidates.iter().any(|candidate| {
            candidate.migration_status == Some(crate::LegacyWorkflowMigrationStatus::Migrated)
        }));
        assert_eq!(
            fs::read_to_string(&bundle).await.expect("bundle preserved"),
            stale
        );
    }

    #[tokio::test]
    async fn workspace_legacy_workflow_is_read_only_catalog_input_with_lkg() {
        let directory = tempfile::tempdir().expect("tempdir");
        let workspace = directory.path().join("workspace");
        let workflows = workspace.join(".bamboo/workflows");
        fs::create_dir_all(&workflows).await.expect("workflows");
        let source = workflows.join("review.md");
        fs::write(
            &source,
            "---\ndescription: Use when reviewing a code change.\n---\nStable review instructions.\n",
        )
        .await
        .expect("legacy workflow");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir: directory.path().join("data/skills"),
            ..Default::default()
        });
        let workspace_store = store
            .skill_store_for_workspace(&workspace)
            .await
            .expect("workspace store");
        let catalog = workspace_store.workflow_catalog_snapshot().await;
        let entry = catalog
            .entries
            .iter()
            .find(|entry| entry.id == "review")
            .expect("legacy entry");
        assert_eq!(entry.source, crate::WorkflowSource::Workspace);
        assert!(entry.legacy);
        assert_eq!(
            entry.migration_status,
            Some(crate::LegacyWorkflowMigrationStatus::Available)
        );
        assert_eq!(entry.status, WorkflowStatus::Valid);
        assert_eq!(entry.invocation_policy["automatic"], true);
        assert!(workspace_store.get_skill("review").await.is_err());
        assert_eq!(
            fs::canonicalize(
                workspace_store
                    .get_legacy_workflow_source("review")
                    .await
                    .expect("legacy source")
            )
            .await
            .expect("canonical resolved source"),
            fs::canonicalize(&source)
                .await
                .expect("canonical expected source")
        );
        assert!(source.exists());
        assert!(!workspace.join(".bamboo/skills/review/SKILL.md").exists());

        fs::write(
            &source,
            "---\ndescription: [private-broken-value\n---\nPRIVATE BROKEN BODY\n",
        )
        .await
        .expect("break source");
        workspace_store
            .reload()
            .await
            .expect("isolated invalid reload");
        let catalog = workspace_store.workflow_catalog_snapshot().await;
        let entry = catalog
            .entries
            .iter()
            .find(|entry| entry.id == "review")
            .expect("LKG entry");
        assert_eq!(entry.status, WorkflowStatus::Invalid);
        assert!(entry.legacy);
        assert_eq!(
            entry.migration_status,
            Some(crate::LegacyWorkflowMigrationStatus::Available)
        );
        let public = serde_json::to_string(entry).expect("catalog JSON");
        assert!(!public.contains("private-broken-value"));
        assert!(!public.contains("PRIVATE BROKEN BODY"));
        assert!(!public.contains(workspace.to_string_lossy().as_ref()));
        assert!(workspace_store.get_skill("review").await.is_err());
        assert!(workspace_store
            .get_legacy_workflow_source("review")
            .await
            .is_err());
    }

    #[tokio::test]
    async fn explicit_migrated_skill_coexists_with_legacy_workflow_source() {
        let directory = tempfile::tempdir().expect("tempdir");
        let workspace = directory.path().join("workspace");
        let workflows = workspace.join(".bamboo/workflows");
        let skills = workspace.join(".bamboo/skills");
        fs::create_dir_all(&workflows).await.expect("workflows");
        let source = workflows.join("review.md");
        fs::write(&source, "Review the diff.\n")
            .await
            .expect("legacy source");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir: directory.path().join("data/skills"),
            ..Default::default()
        });
        let workspace_store = store
            .skill_store_for_workspace(&workspace)
            .await
            .expect("workspace store");
        crate::legacy::migrate_legacy_markdown_workflow(
            &source,
            ".bamboo/workflows/review.md",
            &skills,
            "review",
            Some("Use when reviewing a code change."),
        )
        .await
        .expect("migration");
        workspace_store.reload().await.expect("reload migration");
        let (skill_catalog, workflow_catalog) = workspace_store.command_catalog_snapshots().await;
        assert_eq!(skill_catalog.revision, workflow_catalog.revision);
        let skill_entry = skill_catalog
            .entries
            .iter()
            .find(|entry| entry.id == "review")
            .expect("migrated Skill");
        assert!(skill_entry.legacy);
        assert_eq!(
            skill_entry.migration_status,
            Some(crate::LegacyWorkflowMigrationStatus::Migrated)
        );
        assert_eq!(skill_entry.source, crate::WorkflowSource::Workspace);
        let workflow_entry = workflow_catalog
            .entries
            .iter()
            .find(|entry| entry.id == "review")
            .expect("source Workflow");
        assert_eq!(
            workflow_entry.migration_status,
            Some(crate::LegacyWorkflowMigrationStatus::Available)
        );
        assert_eq!(
            workspace_store
                .get_skill("review")
                .await
                .expect("migrated Skill")
                .prompt,
            "Review the diff."
        );
        assert_eq!(
            fs::canonicalize(
                workspace_store
                    .get_workflow_root("review")
                    .await
                    .expect("source Workflow")
            )
            .await
            .expect("canonical resolved source"),
            fs::canonicalize(&source)
                .await
                .expect("canonical expected source")
        );
    }

    #[tokio::test]
    async fn plugin_legacy_workflow_is_discovered_in_place_without_global_copy() {
        let directory = tempfile::tempdir().expect("tempdir");
        let data = directory.path().join("data");
        let workflows = data.join("plugins/reporter/workflows");
        fs::create_dir_all(&workflows)
            .await
            .expect("plugin workflows");
        fs::write(
            workflows.join("daily-report.md"),
            "---\ndescription: Use for the daily report.\n---\nReport instructions.\n",
        )
        .await
        .expect("plugin workflow");
        fs::write(
            data.join("plugins/reporter/plugin.json"),
            r#"{"id":"reporter","provides":{"workflows":["daily-report.md"]}}"#,
        )
        .await
        .expect("plugin manifest");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir: data.join("skills"),
            ..Default::default()
        });
        store.reload().await.expect("plugin catalog");
        let catalog = store.workflow_catalog_snapshot().await;
        let entry = catalog
            .entries
            .iter()
            .find(|entry| entry.id == "daily-report")
            .expect("plugin legacy entry");
        assert_eq!(entry.source, crate::WorkflowSource::Plugin);
        assert_eq!(
            entry.migration_status,
            Some(crate::LegacyWorkflowMigrationStatus::Available)
        );
        assert!(!data.join("workflows/daily-report.md").exists());
        assert!(!data.join("skills/daily-report/SKILL.md").exists());
    }

    #[tokio::test]
    async fn undeclared_plugin_workflow_is_not_published() {
        let directory = tempfile::tempdir().expect("tempdir");
        let data = directory.path().join("data");
        let plugin = data.join("plugins/reporter");
        fs::create_dir_all(plugin.join("workflows"))
            .await
            .expect("plugin workflows");
        fs::write(
            plugin.join("workflows/private-notes.md"),
            "Private undeclared instructions.\n",
        )
        .await
        .expect("undeclared workflow");
        fs::write(
            plugin.join("plugin.json"),
            r#"{"id":"reporter","provides":{"workflows":[]}}"#,
        )
        .await
        .expect("plugin manifest");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir: data.join("skills"),
            ..Default::default()
        });
        store.reload().await.expect("plugin catalog");
        assert!(store
            .workflow_catalog_snapshot()
            .await
            .entries
            .iter()
            .all(|entry| entry.id != "private-notes"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn workspace_alias_cache_is_bounded_for_one_canonical_store() {
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().expect("tempdir");
        let target = directory.path().join("target");
        fs::create_dir_all(&target).await.expect("target");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir: directory.path().join("data/skills"),
            ..Default::default()
        });
        let held = store
            .skill_store_for_workspace(&target)
            .await
            .expect("canonical target");
        let initial_aliases = store.scoped_stores.read().await.workspaces.len();
        for index in 0..(super::MAX_CACHED_WORKSPACE_ALIASES - initial_aliases) {
            let alias = directory.path().join(format!("alias-{index}"));
            symlink(&target, &alias).expect("alias");
            store
                .skill_store_for_workspace(&alias)
                .await
                .expect("bounded alias slot");
        }
        let overflow = directory.path().join("alias-overflow");
        symlink(&target, &overflow).expect("overflow alias");
        let error = store
            .skill_store_for_workspace(&overflow)
            .await
            .err()
            .expect("aliases must be capped");
        assert!(error.to_string().contains("workspace alias capacity"));
        let retired = Arc::downgrade(&held);
        drop(held);
        let reopened = store
            .skill_store_for_workspace(&overflow)
            .await
            .expect("alias pressure can reclaim all entries of an idle store");
        assert!(retired.upgrade().is_none());
        assert_eq!(store.scoped_stores.read().await.workspaces.len(), 2);
        assert!(Arc::ptr_eq(
            &reopened,
            &store.skill_store_for_workspace(&target).await.unwrap()
        ));
    }
}

#[cfg(test)]
mod input_tests;

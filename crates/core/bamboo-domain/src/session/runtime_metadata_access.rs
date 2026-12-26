//! Symmetric accessor layer for [`SessionRuntimeMetadata`].
//!
//! Every accessor follows two rules, mirroring the existing
//! `agent_runtime_state` <-> `metadata["agent.runtime.state"]` idiom:
//!
//! - **Fallback-read**: getters read the typed `runtime_metadata` field first,
//!   then fall back to the legacy `metadata["<key>"]` string. This keeps reads
//!   correct for sessions persisted before the typed field existed.
//! - **Dual-write**: setters write BOTH the typed field AND the legacy metadata
//!   string. This keeps the ~120 un-migrated call sites that still read the raw
//!   `metadata` map correct until a future cleanup wave removes the mirror.
//!
//! Clearers remove from both planes symmetrically.

use super::runtime_metadata::{keys, SessionRuntimeMetadata};
use super::types::{Session, SessionKind};
use chrono::{DateTime, SecondsFormat, Utc};

pub const PENDING_TURN_ID_KEY: &str = "execute.pending_turn_message_id";
pub const QUEUED_CHAT_INGRESS_KEY: &str = "chat.queued_ingress.v1";
pub const STARTUP_HANDOFF_AT_KEY: &str = "execute.startup_handoff_at";

const MODEL_SELECTION_REVISION: &str = "session.model_selection_revision";

impl Session {
    /// Mutable handle to the typed runtime metadata, creating it on demand.
    fn runtime_metadata_mut(&mut self) -> &mut SessionRuntimeMetadata {
        self.runtime_metadata.get_or_insert_with(Default::default)
    }

    /// Drop the typed runtime metadata object if it carries no values, so an
    /// emptied session does not serialize an empty `runtime_metadata` object.
    fn prune_runtime_metadata(&mut self) {
        if self
            .runtime_metadata
            .as_ref()
            .is_some_and(SessionRuntimeMetadata::is_empty)
        {
            self.runtime_metadata = None;
        }
    }

    /// Read a typed `Option<String>` field, falling back to the legacy key.
    fn runtime_str(
        &self,
        select: impl FnOnce(&SessionRuntimeMetadata) -> Option<&String>,
        legacy_key: &str,
    ) -> Option<String> {
        self.runtime_metadata
            .as_ref()
            .and_then(select)
            .cloned()
            .or_else(|| self.metadata.get(legacy_key).cloned())
    }

    // ------------------------------------------------------------------
    // subagent_type
    // ------------------------------------------------------------------

    pub fn subagent_type(&self) -> Option<String> {
        self.runtime_str(|m| m.subagent_type.as_ref(), keys::SUBAGENT_TYPE)
    }

    pub fn set_subagent_type(&mut self, value: impl Into<String>) {
        let value = value.into();
        self.runtime_metadata_mut().subagent_type = Some(value.clone());
        self.metadata.insert(keys::SUBAGENT_TYPE.to_string(), value);
    }

    // ------------------------------------------------------------------
    // last_run_status
    // ------------------------------------------------------------------

    pub fn last_run_status(&self) -> Option<String> {
        self.runtime_str(|m| m.last_run_status.as_ref(), keys::LAST_RUN_STATUS)
    }

    pub fn set_last_run_status(&mut self, value: impl Into<String>) {
        let value = value.into();
        self.runtime_metadata_mut().last_run_status = Some(value.clone());
        self.metadata
            .insert(keys::LAST_RUN_STATUS.to_string(), value);
    }

    // ------------------------------------------------------------------
    // last_run_error
    // ------------------------------------------------------------------

    pub fn last_run_error(&self) -> Option<String> {
        self.runtime_str(|m| m.last_run_error.as_ref(), keys::LAST_RUN_ERROR)
    }

    pub fn set_last_run_error(&mut self, value: impl Into<String>) {
        let value = value.into();
        self.retain_llm_request_diagnostic_for_error(&value);
        self.runtime_metadata_mut().last_run_error = Some(value.clone());
        self.metadata
            .insert(keys::LAST_RUN_ERROR.to_string(), value);
    }

    pub fn clear_last_run_error(&mut self) {
        self.clear_llm_request_diagnostic();
        if let Some(rm) = self.runtime_metadata.as_mut() {
            rm.last_run_error = None;
        }
        self.metadata.remove(keys::LAST_RUN_ERROR);
        self.prune_runtime_metadata();
    }

    pub fn mark_startup_handoff_at(&mut self, at: DateTime<Utc>) {
        self.metadata.insert(
            STARTUP_HANDOFF_AT_KEY.into(),
            at.to_rfc3339_opts(SecondsFormat::Millis, true),
        );
    }

    /// Project the current transcript tail as work pending execution.
    pub fn mark_turn_pending_at(&mut self, at: DateTime<Utc>) {
        if let Some(message) = self.messages.last() {
            self.metadata
                .insert(PENDING_TURN_ID_KEY.into(), message.id.clone());
        }
        self.set_last_run_status("pending");
        self.clear_last_run_error();
        self.mark_startup_handoff_at(at);
    }

    /// Remove the legacy pending projection for this exact retired input.
    pub fn retire_queued_chat_projection(&mut self, id: &super::SessionMessageId) -> bool {
        if self
            .metadata
            .get(QUEUED_CHAT_INGRESS_KEY)
            .map(String::as_str)
            != Some(id.as_str())
        {
            return false;
        }
        self.metadata.remove(QUEUED_CHAT_INGRESS_KEY);
        self.metadata.remove(PENDING_TURN_ID_KEY);
        self.metadata.remove(STARTUP_HANDOFF_AT_KEY);
        if self.last_run_status().as_deref() == Some("pending") {
            let status = if self.has_runtime_wait() {
                "suspended"
            } else {
                "cancelled"
            };
            self.set_last_run_status(status);
        }
        true
    }

    /// The queued launch identity is durable on the logical Child session,
    /// independent of a process-local runner or scheduler entry.
    pub fn child_launch_generation(&self) -> u64 {
        self.runtime_metadata
            .as_ref()
            .and_then(|metadata| metadata.child_launch_generation)
            .unwrap_or(0)
    }

    pub fn advance_child_launch_generation(&mut self) -> Option<u64> {
        let next = self.child_launch_generation().checked_add(1)?;
        self.runtime_metadata_mut().child_launch_generation = Some(next);
        Some(next)
    }

    pub fn is_child_launch_cancelled(&self, generation: u64) -> bool {
        self.runtime_metadata
            .as_ref()
            .and_then(|metadata| metadata.child_cancelled_generation)
            .is_some_and(|cancelled| cancelled >= generation)
    }

    pub fn cancel_child_launch_generation(&mut self) {
        let generation = self.child_launch_generation();
        self.runtime_metadata_mut().child_cancelled_generation = Some(generation);
    }

    /// Explicitly promise to launch the current Child generation. A draft
    /// never acquires this marker merely by being `pending`.
    pub fn mark_child_auto_run_launch_intent(&mut self) {
        let generation = self.child_launch_generation();
        self.runtime_metadata_mut()
            .child_auto_run_launch_intent_generation = Some(generation);
    }

    /// Reconciliation is deliberately narrower than a `pending` status:
    /// an old intent cannot borrow a later draft/retry generation.
    pub fn recoverable_child_launch_generation(&self) -> Option<u64> {
        if self.kind != SessionKind::Child || self.last_run_status().as_deref() != Some("pending") {
            return None;
        }
        let generation = self.child_launch_generation();
        self.runtime_metadata
            .as_ref()
            .and_then(|metadata| metadata.child_auto_run_launch_intent_generation)
            .filter(|intent| *intent == generation && !self.is_child_launch_cancelled(*intent))
    }

    // ------------------------------------------------------------------
    // provider_name
    // ------------------------------------------------------------------

    pub fn provider_name(&self) -> Option<String> {
        self.runtime_str(|m| m.provider_name.as_ref(), keys::PROVIDER_NAME)
    }

    pub fn set_provider_name(&mut self, value: impl Into<String>) {
        let value = value.into();
        self.runtime_metadata_mut().provider_name = Some(value.clone());
        self.metadata.insert(keys::PROVIDER_NAME.to_string(), value);
    }

    // ------------------------------------------------------------------
    /// Revision of the model/effort explicitly selected through the Session API.
    /// Older sessions keep their original execution defaults until edited.
    pub fn model_selection_revision(&self) -> Option<u64> {
        self.metadata.get(MODEL_SELECTION_REVISION)?.parse().ok()
    }

    pub fn advance_model_selection_revision(&mut self) -> Option<u64> {
        let revision = self
            .model_selection_revision()
            .unwrap_or_default()
            .checked_add(1)?;
        self.metadata
            .insert(MODEL_SELECTION_REVISION.into(), revision.to_string());
        Some(revision)
    }

    /// A Responses continuation belongs to the provider and model that issued it.
    pub fn clear_responses_continuation(&mut self) {
        self.metadata.remove("responses.previous_response_id");
        if let Some(runtime) = self.agent_runtime_state.as_mut() {
            runtime.llm.responses_previous_id = None;
        }
    }

    /// Runtime snapshots own the transcript. Only an explicit selection may
    /// supersede a saved selection for the same session lifetime.
    pub fn adopt_model_selection(&mut self, latest: &Self) {
        let Some(revision) = latest.model_selection_revision() else {
            return;
        };
        if self.id != latest.id
            || self.created_at != latest.created_at
            || self.authority_identity != latest.authority_identity
            || self
                .model_selection_revision()
                .is_some_and(|own| own > revision)
        {
            return;
        }
        let selected_provider = latest.provider_name();
        if self.model != latest.model || self.provider_name() != selected_provider {
            self.clear_responses_continuation();
        }
        self.model.clone_from(&latest.model);
        self.model_ref.clone_from(&latest.model_ref);
        self.reasoning_effort = latest.reasoning_effort;
        match selected_provider {
            Some(provider) => self.set_provider_name(provider),
            None => {
                self.metadata.remove(keys::PROVIDER_NAME);
                if let Some(meta) = self.runtime_metadata.as_mut() {
                    meta.provider_name = None;
                }
            }
        }
        self.metadata
            .insert(MODEL_SELECTION_REVISION.into(), revision.to_string());
    }

    // pending_injected_messages (JSON-string on the legacy map)
    // ------------------------------------------------------------------

    /// Read the pending injected messages, decoding the legacy JSON-string form
    /// defensively. Malformed legacy JSON yields `None` (never a panic).
    pub fn pending_injected_messages(&self) -> Option<Vec<serde_json::Value>> {
        if let Some(messages) = self
            .runtime_metadata
            .as_ref()
            .and_then(|m| m.pending_injected_messages.clone())
        {
            return Some(messages);
        }
        let raw = self.metadata.get(keys::PENDING_INJECTED_MESSAGES)?;
        match serde_json::from_str::<Vec<serde_json::Value>>(raw) {
            Ok(messages) => Some(messages),
            Err(_) => Some(Vec::new()),
        }
    }

    /// Set pending injected messages on both planes. The legacy mirror stores
    /// the JSON-encoded string form to preserve byte-for-byte compatibility.
    pub fn set_pending_injected_messages(&mut self, messages: Vec<serde_json::Value>) {
        let serialized = serde_json::to_string(&messages).unwrap_or_else(|_| "[]".to_string());
        self.runtime_metadata_mut().pending_injected_messages = Some(messages);
        self.metadata
            .insert(keys::PENDING_INJECTED_MESSAGES.to_string(), serialized);
    }

    /// True when there are queued injected messages on either plane.
    pub fn has_pending_injected_messages(&self) -> bool {
        if self
            .runtime_metadata
            .as_ref()
            .is_some_and(|m| m.pending_injected_messages.is_some())
        {
            return true;
        }
        self.metadata.contains_key(keys::PENDING_INJECTED_MESSAGES)
    }

    /// Take and clear pending injected messages from both planes.
    pub fn take_pending_injected_messages(&mut self) -> Option<Vec<serde_json::Value>> {
        let value = self.pending_injected_messages();
        self.clear_pending_injected_messages();
        value
    }

    pub fn clear_pending_injected_messages(&mut self) {
        if let Some(rm) = self.runtime_metadata.as_mut() {
            rm.pending_injected_messages = None;
        }
        self.metadata.remove(keys::PENDING_INJECTED_MESSAGES);
        self.prune_runtime_metadata();
    }

    // ------------------------------------------------------------------
    // typed durable SessionInbox admission state (no legacy mirror)
    // ------------------------------------------------------------------

    pub fn session_inbox_admission(&self) -> Option<&super::SessionInboxAdmissionState> {
        self.runtime_metadata
            .as_ref()
            .and_then(|metadata| metadata.session_inbox_admission.as_ref())
    }

    pub fn session_inbox_admission_mut(&mut self) -> &mut super::SessionInboxAdmissionState {
        self.runtime_metadata_mut()
            .session_inbox_admission
            .get_or_insert_with(Default::default)
    }

    // ------------------------------------------------------------------
    // selected_skill_ids (JSON-array-string on the legacy map)
    // ------------------------------------------------------------------

    /// Read selected skill ids. The typed field is preferred; the legacy
    /// fallback parses the stored JSON-array string defensively (malformed →
    /// `None`).
    pub fn selected_skill_ids(&self) -> Option<Vec<String>> {
        if let Some(ids) = self
            .runtime_metadata
            .as_ref()
            .and_then(|m| m.selected_skill_ids.clone())
        {
            return Some(ids);
        }
        let raw = self.metadata.get(keys::SELECTED_SKILL_IDS)?;
        serde_json::from_str::<Vec<String>>(raw).ok()
    }

    /// Set selected skill ids on both planes. The legacy mirror stores the
    /// JSON-array string form.
    pub fn set_selected_skill_ids(&mut self, ids: Vec<String>) {
        let serialized = serde_json::to_string(&ids).unwrap_or_else(|_| "[]".to_string());
        self.runtime_metadata_mut().selected_skill_ids = Some(ids);
        self.metadata
            .insert(keys::SELECTED_SKILL_IDS.to_string(), serialized);
    }

    pub fn clear_selected_skill_ids(&mut self) {
        if let Some(rm) = self.runtime_metadata.as_mut() {
            rm.selected_skill_ids = None;
        }
        self.metadata.remove(keys::SELECTED_SKILL_IDS);
        self.prune_runtime_metadata();
    }

    // ------------------------------------------------------------------
    // skill_mode (canonical) / mode (legacy duplicate)
    // ------------------------------------------------------------------

    /// Read the skill mode. Resolution order: typed field, then legacy
    /// `skill_mode` key, then the historical `mode` key. When both legacy keys
    /// are present and disagree, a warning is logged and `skill_mode` wins.
    pub fn skill_mode(&self) -> Option<String> {
        if let Some(mode) = self
            .runtime_metadata
            .as_ref()
            .and_then(|m| m.skill_mode.clone())
        {
            return Some(mode);
        }
        let canonical = self.metadata.get(keys::SKILL_MODE);
        let legacy = self.metadata.get(keys::SKILL_MODE_LEGACY);
        if let (Some(canonical), Some(legacy)) = (canonical, legacy) {
            if canonical != legacy {
                tracing::warn!(
                    canonical = %canonical,
                    legacy = %legacy,
                    "session metadata has divergent skill_mode and legacy mode keys; preferring skill_mode"
                );
            }
        }
        canonical.or(legacy).cloned()
    }

    /// Set the skill mode. Writes the typed field and the canonical
    /// `skill_mode` legacy key (the legacy `mode` key is never written).
    pub fn set_skill_mode(&mut self, value: impl Into<String>) {
        let value = value.into();
        self.runtime_metadata_mut().skill_mode = Some(value.clone());
        self.metadata.insert(keys::SKILL_MODE.to_string(), value);
    }

    pub fn clear_skill_mode(&mut self) {
        if let Some(rm) = self.runtime_metadata.as_mut() {
            rm.skill_mode = None;
        }
        self.metadata.remove(keys::SKILL_MODE);
        self.prune_runtime_metadata();
    }

    // ------------------------------------------------------------------
    // reasoning_effort (string form)
    // ------------------------------------------------------------------

    pub fn reasoning_effort_meta(&self) -> Option<String> {
        self.runtime_str(|m| m.reasoning_effort.as_ref(), keys::REASONING_EFFORT)
    }

    pub fn set_reasoning_effort_meta(&mut self, value: impl Into<String>) {
        let value = value.into();
        self.runtime_metadata_mut().reasoning_effort = Some(value.clone());
        self.metadata
            .insert(keys::REASONING_EFFORT.to_string(), value);
    }

    pub fn clear_reasoning_effort_meta(&mut self) {
        if let Some(metadata) = self.runtime_metadata.as_mut() {
            metadata.reasoning_effort = None;
        }
        self.metadata.remove(keys::REASONING_EFFORT);
        self.prune_runtime_metadata();
    }

    // ------------------------------------------------------------------
    // enhance_prompt
    // ------------------------------------------------------------------

    pub fn enhance_prompt(&self) -> Option<String> {
        self.runtime_str(|m| m.enhance_prompt.as_ref(), keys::ENHANCE_PROMPT)
    }

    pub fn set_enhance_prompt(&mut self, value: impl Into<String>) {
        let value = value.into();
        self.runtime_metadata_mut().enhance_prompt = Some(value.clone());
        self.metadata
            .insert(keys::ENHANCE_PROMPT.to_string(), value);
    }

    pub fn clear_enhance_prompt(&mut self) {
        if let Some(rm) = self.runtime_metadata.as_mut() {
            rm.enhance_prompt = None;
        }
        self.metadata.remove(keys::ENHANCE_PROMPT);
        self.prune_runtime_metadata();
    }

    // ------------------------------------------------------------------
    // root_orchestration_prompt
    // ------------------------------------------------------------------

    /// Only a standard interactive Root can carry this choice across a
    /// queued turn. Check both at ingress and against the owner's checkpoint.
    pub fn accepts_queued_root_delegation(&self) -> bool {
        self.kind == SessionKind::Root
            && self.parent_session_id.is_none()
            && self.spawn_depth == 0
            && self.root_session_id == self.id
            && self.authority_identity.is_ordinary()
            && self.id != super::DEFAULT_SUPERVISOR_SESSION_ID
            && !self.root_orchestration_only_enabled()
            && !self.is_project_manager_session()
            && !self
                .metadata
                .contains_key(super::inbox::TICKET_DISPATCH_KEY)
    }

    /// Host-selected delegation guidance is scoped to a genuine root Session.
    /// An imported or malformed child cannot acquire it from inherited metadata.
    pub fn root_orchestration_prompt_enabled(&self) -> bool {
        self.kind == SessionKind::Root
            && self.parent_session_id.is_none()
            && self
                .runtime_metadata
                .as_ref()
                .and_then(|metadata| metadata.root_orchestration_prompt)
                .or_else(|| {
                    self.metadata
                        .get(keys::ROOT_ORCHESTRATION_PROMPT)
                        .and_then(|value| value.parse::<bool>().ok())
                })
                .unwrap_or(false)
    }

    /// An explicit `false` clears the selection while preserving the default
    /// serialization of ordinary roots. Omitted chat values leave it untouched.
    pub fn set_root_orchestration_prompt_enabled(&mut self, enabled: bool) {
        if self.kind != SessionKind::Root || self.parent_session_id.is_some() {
            return;
        }
        let changed = self.root_orchestration_prompt_enabled() != enabled;
        if enabled {
            self.runtime_metadata_mut().root_orchestration_prompt = Some(true);
            self.metadata.insert(
                keys::ROOT_ORCHESTRATION_PROMPT.to_string(),
                "true".to_string(),
            );
        } else {
            if let Some(metadata) = self.runtime_metadata.as_mut() {
                metadata.root_orchestration_prompt = None;
            }
            self.metadata.remove(keys::ROOT_ORCHESTRATION_PROMPT);
            self.prune_runtime_metadata();
        }
        // A disabled enhancement must disappear from the next provider input,
        // including old ledger snapshots. A new epoch also prevents an old
        // native continuation from bypassing the changed prompt selection.
        if changed && self.model_context_state.is_some() {
            self.reset_model_context_epoch(
                super::model_context::ModelContextResetReason::CacheScopeChanged,
            );
        }
    }

    // ------------------------------------------------------------------
    // task_list_version / todo_list_version (string form)
    // ------------------------------------------------------------------

    pub fn task_list_version_meta(&self) -> Option<String> {
        self.runtime_str(|m| m.task_list_version.as_ref(), keys::TASK_LIST_VERSION)
    }

    pub fn set_task_list_version_meta(&mut self, value: impl Into<String>) {
        let value = value.into();
        self.runtime_metadata_mut().task_list_version = Some(value.clone());
        self.metadata
            .insert(keys::TASK_LIST_VERSION.to_string(), value);
    }

    pub fn todo_list_version_meta(&self) -> Option<String> {
        self.runtime_str(|m| m.todo_list_version.as_ref(), keys::TODO_LIST_VERSION)
    }

    pub fn set_todo_list_version_meta(&mut self, value: impl Into<String>) {
        let value = value.into();
        self.runtime_metadata_mut().todo_list_version = Some(value.clone());
        self.metadata
            .insert(keys::TODO_LIST_VERSION.to_string(), value);
    }

    // ------------------------------------------------------------------
    // workspace_path
    // ------------------------------------------------------------------

    pub fn workspace_path_meta(&self) -> Option<String> {
        self.runtime_str(|m| m.workspace_path.as_ref(), keys::WORKSPACE_PATH)
    }

    pub fn set_workspace_path_meta(&mut self, value: impl Into<String>) {
        let value = value.into();
        self.runtime_metadata_mut().workspace_path = Some(value.clone());
        self.metadata
            .insert(keys::WORKSPACE_PATH.to_string(), value);
    }

    // ------------------------------------------------------------------
    // project_id
    // ------------------------------------------------------------------

    /// Read the stable Project identity, preferring typed runtime metadata and
    /// falling back to the legacy metadata string during migration.
    pub fn project_id_meta(&self) -> Option<String> {
        self.runtime_str(|m| m.project_id.as_ref(), keys::PROJECT_ID)
    }

    /// Persist Project identity on both planes while legacy raw-map readers
    /// remain in the tree.
    pub fn set_project_id_meta(&mut self, value: impl Into<String>) {
        let value = value.into();
        self.runtime_metadata_mut().project_id = Some(value.clone());
        self.metadata.insert(keys::PROJECT_ID.to_string(), value);
    }

    pub fn clear_project_id_meta(&mut self) {
        if let Some(runtime_metadata) = self.runtime_metadata.as_mut() {
            runtime_metadata.project_id = None;
        }
        self.metadata.remove(keys::PROJECT_ID);
        self.prune_runtime_metadata();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn root_chat_delegation_requires_an_ordinary_standard_root() {
        let root = Session::new("root", "model");
        assert!(root.accepts_queued_root_delegation());
        let mut ultra = root.clone();
        ultra.set_root_orchestration_only(true).unwrap();
        let mut manager = root.clone();
        manager.set_project_id_meta("project");
        manager.metadata.insert(
            crate::PROJECT_MANAGER_SESSION_HINT.into(),
            manager.id.clone(),
        );
        let mut worker = root.clone();
        worker.metadata.insert(
            crate::session::inbox::TICKET_DISPATCH_KEY.into(),
            "managed".into(),
        );
        let mut supervisor = root.clone();
        supervisor.authority_identity = crate::SessionAuthorityIdentity::Supervisor {
            incarnation_id: uuid::Uuid::new_v4(),
        };
        for other in [
            ultra,
            manager,
            worker,
            supervisor,
            Session::new(crate::DEFAULT_SUPERVISOR_SESSION_ID, "model"),
            Session::new_child_of("child", &root, "model", "child"),
        ] {
            assert!(!other.accepts_queued_root_delegation());
        }
    }

    #[test]
    fn root_orchestration_selection_survives_reload_but_never_applies_to_child() {
        let mut root = Session::new("root-orchestration", "model");
        assert!(!root.root_orchestration_prompt_enabled());
        root.set_root_orchestration_prompt_enabled(true);
        let stored = serde_json::to_string(&root).expect("serialize root");
        let mut reloaded: Session = serde_json::from_str(&stored).expect("reload root");
        assert!(reloaded.root_orchestration_prompt_enabled());
        assert_eq!(
            reloaded
                .metadata
                .get(keys::ROOT_ORCHESTRATION_PROMPT)
                .map(String::as_str),
            Some("true")
        );

        let mut child = Session::new_child_of("child", &reloaded, "model", "child");
        child.set_root_orchestration_prompt_enabled(true);
        assert!(!child.root_orchestration_prompt_enabled());

        reloaded.set_root_orchestration_prompt_enabled(false);
        assert!(!reloaded.root_orchestration_prompt_enabled());
        assert!(!reloaded
            .metadata
            .contains_key(keys::ROOT_ORCHESTRATION_PROMPT));
        assert!(reloaded
            .runtime_metadata
            .as_ref()
            .and_then(|metadata| metadata.root_orchestration_prompt)
            .is_none());
    }

    /// Hand-written OLD-format session JSON: only the legacy `metadata` map,
    /// no `runtime_metadata` field. Includes a JSON-string
    /// `pending_injected_messages`, a JSON-array-string `selected_skill_ids`,
    /// the legacy `mode` key (not `skill_mode`), and open-ended keys that must
    /// survive untouched.
    const OLD_FORMAT_SESSION: &str = r#"{
        "id": "sess-old",
        "messages": [],
        "created_at": "2025-01-01T00:00:00Z",
        "updated_at": "2025-01-01T00:00:00Z",
        "model": "gpt-test",
        "metadata": {
            "subagent_type": "researcher",
            "last_run_status": "completed",
            "provider_name": "openai",
            "workspace_path": "/tmp/ws",
            "project_id": "01JLEGACYPROJECT000000000000",
            "pending_injected_messages": "[{\"content\":\"hello\"},{\"content\":\"world\"}]",
            "selected_skill_ids": "[\"pdf\",\"web\"]",
            "mode": "ask",
            "task_list_version": "7",
            "gold_config": "{\"goal\":\"x\"}",
            "a2a.foo": "bar",
            "responses.previous_response_id": "resp-123"
        }
    }"#;

    #[test]
    fn old_format_deserializes_and_typed_getters_fall_back() {
        let session: Session = serde_json::from_str(OLD_FORMAT_SESSION).unwrap();
        // No runtime_metadata in old JSON.
        assert!(session.runtime_metadata.is_none());

        // Typed getters resolve via the legacy metadata fallback.
        assert_eq!(session.subagent_type().as_deref(), Some("researcher"));
        assert_eq!(session.last_run_status().as_deref(), Some("completed"));
        assert_eq!(session.provider_name().as_deref(), Some("openai"));
        assert_eq!(session.workspace_path_meta().as_deref(), Some("/tmp/ws"));
        assert_eq!(
            session.project_id_meta().as_deref(),
            Some("01JLEGACYPROJECT000000000000")
        );
        assert_eq!(session.task_list_version_meta().as_deref(), Some("7"));

        // skill_mode falls back to the legacy `mode` key.
        assert_eq!(session.skill_mode().as_deref(), Some("ask"));

        // JSON-string pending_injected_messages decodes into the typed vector.
        let pending = session
            .pending_injected_messages()
            .expect("pending should decode");
        assert_eq!(pending.len(), 2);
        assert_eq!(pending[0]["content"], "hello");
        assert_eq!(pending[1]["content"], "world");

        // JSON-array-string selected_skill_ids decodes.
        let ids = session
            .selected_skill_ids()
            .expect("skill ids should decode");
        assert_eq!(ids, vec!["pdf".to_string(), "web".to_string()]);
    }

    #[test]
    fn setters_dual_write_both_planes() {
        let mut session: Session = serde_json::from_str(OLD_FORMAT_SESSION).unwrap();

        session.set_subagent_type("planner");
        // Typed field updated.
        assert_eq!(
            session
                .runtime_metadata
                .as_ref()
                .and_then(|m| m.subagent_type.as_deref()),
            Some("planner")
        );
        // Legacy string mirror updated.
        assert_eq!(
            session.metadata.get("subagent_type").map(String::as_str),
            Some("planner")
        );

        session.set_skill_mode("code");
        assert_eq!(
            session
                .runtime_metadata
                .as_ref()
                .and_then(|m| m.skill_mode.as_deref()),
            Some("code")
        );
        assert_eq!(
            session.metadata.get("skill_mode").map(String::as_str),
            Some("code")
        );
        // Typed/canonical skill_mode now wins over the legacy `mode` key.
        assert_eq!(session.skill_mode().as_deref(), Some("code"));

        // pending_injected_messages dual-writes typed vec + JSON string mirror.
        session.set_pending_injected_messages(vec![json!({"content": "again"})]);
        assert_eq!(
            session
                .runtime_metadata
                .as_ref()
                .and_then(|m| m.pending_injected_messages.as_ref())
                .map(Vec::len),
            Some(1)
        );
        let raw = session.metadata.get("pending_injected_messages").unwrap();
        let decoded: Vec<serde_json::Value> = serde_json::from_str(raw).unwrap();
        assert_eq!(decoded[0]["content"], "again");

        // selected_skill_ids dual-writes typed vec + JSON string mirror.
        session.set_selected_skill_ids(vec!["audio".to_string()]);
        let raw = session.metadata.get("selected_skill_ids").unwrap();
        let decoded: Vec<String> = serde_json::from_str(raw).unwrap();
        assert_eq!(decoded, vec!["audio".to_string()]);

        session.set_project_id_meta("01JNEWPROJECT000000000000000");
        assert_eq!(
            session
                .runtime_metadata
                .as_ref()
                .and_then(|metadata| metadata.project_id.as_deref()),
            Some("01JNEWPROJECT000000000000000")
        );
        assert_eq!(
            session.metadata.get("project_id").map(String::as_str),
            Some("01JNEWPROJECT000000000000000")
        );
        session.clear_project_id_meta();
        assert!(session.project_id_meta().is_none());
    }

    #[test]
    fn round_trip_preserves_open_ended_and_typed_values() {
        let mut session: Session = serde_json::from_str(OLD_FORMAT_SESSION).unwrap();
        session.set_subagent_type("planner");
        session.set_skill_mode("code");

        // Serialize -> deserialize again.
        let serialized = serde_json::to_string(&session).unwrap();
        let restored: Session = serde_json::from_str(&serialized).unwrap();

        // Open-ended keys survive untouched.
        assert_eq!(
            restored.metadata.get("gold_config").map(String::as_str),
            Some("{\"goal\":\"x\"}")
        );
        assert_eq!(
            restored.metadata.get("a2a.foo").map(String::as_str),
            Some("bar")
        );
        assert_eq!(
            restored
                .metadata
                .get("responses.previous_response_id")
                .map(String::as_str),
            Some("resp-123")
        );

        // Typed values round-trip through the new runtime_metadata object.
        assert!(restored.runtime_metadata.is_some());
        assert_eq!(restored.subagent_type().as_deref(), Some("planner"));
        assert_eq!(restored.skill_mode().as_deref(), Some("code"));
        // And the legacy mirror is still there for un-migrated readers.
        assert_eq!(
            restored.metadata.get("subagent_type").map(String::as_str),
            Some("planner")
        );
    }

    #[test]
    fn malformed_pending_injected_messages_never_panics() {
        let json = r#"{
            "id": "sess-bad",
            "messages": [],
            "created_at": "2025-01-01T00:00:00Z",
            "updated_at": "2025-01-01T00:00:00Z",
            "model": "gpt-test",
            "metadata": { "pending_injected_messages": "not-json{" }
        }"#;
        let session: Session = serde_json::from_str(json).unwrap();
        // Defensive parse: malformed legacy JSON => empty vec, not a panic.
        assert_eq!(session.pending_injected_messages(), Some(Vec::new()));
        assert!(session.has_pending_injected_messages());
    }

    #[test]
    fn divergent_skill_mode_and_mode_prefers_skill_mode() {
        let json = r#"{
            "id": "sess-div",
            "messages": [],
            "created_at": "2025-01-01T00:00:00Z",
            "updated_at": "2025-01-01T00:00:00Z",
            "model": "gpt-test",
            "metadata": { "skill_mode": "code", "mode": "ask" }
        }"#;
        let session: Session = serde_json::from_str(json).unwrap();
        assert_eq!(session.skill_mode().as_deref(), Some("code"));
    }

    #[test]
    fn take_pending_clears_both_planes() {
        let mut session: Session = serde_json::from_str(OLD_FORMAT_SESSION).unwrap();
        let taken = session.take_pending_injected_messages().unwrap();
        assert_eq!(taken.len(), 2);
        assert!(!session.has_pending_injected_messages());
        assert!(!session.metadata.contains_key("pending_injected_messages"));
        assert!(session
            .runtime_metadata
            .as_ref()
            .map(|m| m.pending_injected_messages.is_none())
            .unwrap_or(true));
    }

    #[test]
    fn empty_runtime_metadata_not_serialized() {
        let session = Session::new("sess-empty", "gpt-test");
        assert!(session.runtime_metadata.is_none());
        let json = serde_json::to_string(&session).unwrap();
        assert!(
            !json.contains("runtime_metadata"),
            "absent runtime_metadata must not serialize: {json}"
        );
    }
}

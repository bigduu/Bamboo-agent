// Copyright 2025 OpenAI. Licensed under Apache-2.0.
// Adapted from Codex ext/skills/src/tools/{list.rs,read.rs,mod.rs}, revision
// 7f892275e31002f0422477c6219189284560e689. See third_party/codex/NOTICE.
use super::{skill_store_error, SkillCatalogCaller, SkillCatalogCallerResolver, SkillToolAccess};
use async_trait::async_trait;
use bamboo_agent_core::tools::{Tool, ToolClass, ToolCtx, ToolError, ToolOutcome, ToolResult};
use bamboo_llm::Config;
use bamboo_skills::{
    capability_discovery::{bounded_summary, AutomaticSkillOutcome},
    progressive::{
        render_skill_catalog, skill_metadata_budget, CachedSkillRead, SelectedSkillReadCache,
        SkillCatalogEligibility, SkillCatalogMetadata, SkillCatalogRender,
        SkillCatalogRenderPolicy, SkillCatalogSnapshot,
    },
    SkillError, SkillManager, SkillStore,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::RwLock;

pub const MAX_SKILLS_LIST_BYTES: usize = 512 * 1024;
const MAX_HANDLE_BYTES: usize = 2_048;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListArgs {
    cursor: Option<String>,
    limit: Option<usize>,
}
#[derive(Serialize)]
struct ListedSkill {
    package: String,
    name: String,
    description: String,
    main_resource: String,
}
#[derive(Serialize)]
struct ListResponse {
    skills: Vec<ListedSkill>,
    warnings: Vec<String>,
    next_cursor: Option<String>,
}

/// Historical owned bytes with current-call identity; never a bearer grant.
#[derive(Clone)]
pub struct SelectedSkillSource {
    pub snapshot: Arc<bamboo_skills::progressive::SelectedSkillSnapshot>,
    pub identity: String,
}

/// Explicit host provenance for a real unappended User's Session. New requires
/// the host's actual unsaved Session; storage absence alone cannot create one.
pub enum SkillInputSession<'a> {
    New(&'a bamboo_agent_core::Session),
    Existing,
}

/// Unwired preappend factory. Returns ordinary data, never a reader/activation
/// grant. `prepare_input` acquires the existing persistence owner itself;
/// `prepare_input_with_owner` borrows an authenticated owner without reentry.
pub struct SkillInputFactory {
    access: SkillToolAccess,
    resolver: Arc<dyn SkillCatalogCallerResolver>,
}
impl SkillInputFactory {
    pub fn new(
        manager: Arc<SkillManager>,
        config: Arc<RwLock<Config>>,
        sessions: bamboo_engine::SessionRepository,
        resolver: Arc<dyn SkillCatalogCallerResolver>,
    ) -> Self {
        Self {
            access: SkillToolAccess::new(manager, config, sessions),
            resolver,
        }
    }
    pub fn with_project_store(mut self, projects: Arc<bamboo_projects::ProjectStore>) -> Self {
        self.access = self.access.with_project_store(projects);
        self
    }
    pub async fn prepare_input(
        &self,
        ctx: &ToolCtx,
        user: &bamboo_agent_core::Message,
        host: SkillInputSession<'_>,
        selections: &[bamboo_skills::WorkflowSelection],
    ) -> Result<bamboo_engine::session_app::skill_input::PreparedSkillInput, ToolError> {
        let caller = self.resolver.resolve(ctx).await?;
        let requested = validate_input_caller(ctx, user, &caller, selections)?;
        // A fallible direct storage read cannot turn a failed existing lookup
        // into New. Classification is independent of the cache's fast path.
        let first = self
            .access
            .session_repo
            .storage()
            .load_session(&caller.session_id)
            .await
            .map_err(|error| ToolError::Execution(error.to_string()))?;
        let (session, is_new) = match (host, first) {
            (SkillInputSession::New(session), None)
                if session.id == caller.session_id
                    && self.access.session_repo.cache().get(&session.id).is_none() =>
            {
                (session.clone(), true)
            }
            (SkillInputSession::Existing, Some(session)) if session.id == caller.session_id => {
                let session = self
                    .access
                    .session_repo
                    .try_load(&session.id)
                    .await
                    .map_err(|error| ToolError::Execution(error.to_string()))?
                    .ok_or_else(|| {
                        ToolError::Execution("Skill existing Session is unavailable".into())
                    })?;
                (session, false)
            }
            _ => {
                return Err(ToolError::Execution(
                    "Skill host New/existing Session provenance does not match storage".into(),
                ))
            }
        };
        let expected = serde_json::to_value(&session).map_err(json_error)?;
        self.prepare_from_session(InputPreparation {
            ctx,
            user,
            selections,
            caller,
            requested,
            session,
            expected,
            is_new,
            owner: None,
        })
        .await
    }

    /// Prepare a real unappended User under the host's existing persistence owner.
    /// `durable_checkpoint` is the exact snapshot loaded/saved by that transaction,
    /// independent from `candidate`. Only hook observation fields and its prompt
    /// precheck may differ; staged authority/history changes are unsupported.
    /// New still requires the real unsaved Session and absent storage/cache.
    /// This does not append, persist, classify Fresh or grant a later Skill read.
    pub async fn prepare_input_with_owner(
        &self,
        ctx: &ToolCtx,
        user: &bamboo_agent_core::Message,
        host: SkillInputSession<'_>,
        selections: &[bamboo_skills::WorkflowSelection],
        owner: &bamboo_storage::session_merge::SessionLockGuard,
        durable_checkpoint: Option<&bamboo_agent_core::Session>,
        candidate: &bamboo_agent_core::Session,
    ) -> Result<bamboo_engine::session_app::skill_input::PreparedSkillInput, ToolError> {
        self.access
            .session_repo
            .persistence()
            .validate_lock(owner, &candidate.id)
            .map_err(|error| ToolError::Execution(error.to_string()))?;
        let caller = self.resolver.resolve_preappend(ctx)?;
        let requested = validate_input_caller(ctx, user, &caller, selections)?;
        if candidate.id != caller.session_id {
            return Err(ToolError::Execution(
                "Skill candidate Session identity does not match caller".into(),
            ));
        }
        let (expected, is_new) = match (host, durable_checkpoint) {
            (SkillInputSession::New(actual), None)
                if serde_json::to_value(actual).map_err(json_error)?
                    == serde_json::to_value(candidate).map_err(json_error)? =>
            {
                (serde_json::to_value(actual).map_err(json_error)?, true)
            }
            (SkillInputSession::Existing, Some(checkpoint))
                if current_input_candidate_matches(checkpoint, candidate)? =>
            {
                (serde_json::to_value(checkpoint).map_err(json_error)?, false)
            }
            _ => {
                return Err(ToolError::Execution(
                    "Skill candidate/checkpoint provenance does not match".into(),
                ))
            }
        };
        // Direct durable read only: no cache backfill or owner-acquiring try_load.
        let current = self
            .access
            .session_repo
            .storage()
            .load_session(&caller.session_id)
            .await
            .map_err(|error| ToolError::Execution(error.to_string()))?;
        if !current_input_session_matches(
            &self.access.session_repo,
            &caller.session_id,
            current.as_ref(),
            &expected,
            is_new,
        ) {
            return Err(ToolError::Execution(
                "Skill durable checkpoint changed before preparation".into(),
            ));
        }
        self.prepare_from_session(InputPreparation {
            ctx,
            user,
            selections,
            caller,
            requested,
            session: candidate.clone(),
            expected,
            is_new,
            owner: Some(owner),
        })
        .await
    }

    async fn prepare_from_session(
        &self,
        input: InputPreparation<'_>,
    ) -> Result<bamboo_engine::session_app::skill_input::PreparedSkillInput, ToolError> {
        use bamboo_engine::session_app::skill_input::{
            prepare_current_skill_input, SkillInputRestrictions,
        };
        let InputPreparation {
            ctx,
            user,
            selections,
            caller,
            requested,
            session,
            expected,
            is_new,
            owner,
        } = input;
        if session.messages.iter().any(|message| message.id == user.id) {
            return Err(ToolError::Execution(
                "Skill input is already appended or its ID collides".into(),
            ));
        }
        if session.model_orchestration_only_enabled()
            && (caller.invocation.is_some() || !selections.is_empty())
        {
            return Err(ToolError::Execution(
                "Skill input is unavailable in orchestration-only sessions; delegate execution to an authorized worker".into(),
            ));
        }
        let access = SkillCatalogEligibility {
            ceiling: caller.ceiling.clone(),
            explicit: requested,
            disabled: self
                .access
                .config
                .read()
                .await
                .disabled_skill_ids()
                .into_iter()
                .collect(),
            deny_all: session.model_orchestration_only_enabled(),
        };
        // No Skill intent needs no publication, but still uses the same final
        // caller, Config and durable Session acceptance below.
        let prepared = if caller.invocation.is_none() && selections.is_empty() {
            None
        } else {
            // Resolve aliases before choosing a store: legacy alias caching exists
            // for pinned activations and cannot authorize a new current input.
            let scope = canonical_input_scope(&self.access, &session)?;
            let expected_scope = (scope.workspace.clone(), scope.project.clone());
            let store = self
                .access
                .store_for_scope(scope)
                .await
                .map_err(skill_store_error)?;
            let prepared = store
                .prepare_current_input_store(caller.mode.as_deref())
                .await
                .map_err(|error| ToolError::Execution(error.to_string()))?;
            prepared
                .validate_scope(
                    expected_scope.1.as_ref().map(|(_, home)| home.as_path()),
                    expected_scope.0.as_deref(),
                )
                .map_err(|error| ToolError::Execution(error.to_string()))?;
            Some((prepared, expected_scope))
        };
        let fresh = if owner.is_some() {
            self.resolver.resolve_preappend(ctx)?
        } else {
            // Arbitrary async resolvers run before this factory owns Session/Config.
            self.resolver.resolve(ctx).await?
        };
        let _acquired_owner = if owner.is_none() {
            Some(
                self.access
                    .session_repo
                    .persistence()
                    .acquire_lock(&session.id)
                    .await,
            )
        } else {
            None
        };
        // Both entrypoints retain Session -> Config -> publication ordering.
        let config = self.access.config.read().await;
        if fingerprint(&caller)? != fingerprint(&fresh)?
            || access.disabled != config.disabled_skill_ids().into_iter().collect()
        {
            return Err(ToolError::Execution(
                "Skill host caller/config changed during preparation".into(),
            ));
        }
        let sessions = self.access.session_repo.clone();
        // Compare JSON structure: Session contains HashMaps whose iteration
        // order legitimately changes across independent durable decodes.
        let user = user.clone();
        let restrictions = access.clone();
        let host_access = self.access.clone();
        let result = if let Some((prepared, expected_scope)) = prepared {
            prepared
                .with_current_inputs(&access, selections, move |publication| {
                    Box::pin(async move {
                        // Last await: do not call try_load while the owner/publication are
                        // held. That reentry deadlocks on a legitimate cache miss.
                        let current = sessions
                            .storage()
                            .load_session(&caller.session_id)
                            .await
                            .map_err(|error| {
                                bamboo_skills::SkillError::Validation(error.to_string())
                            })?;
                        if !current_input_session_matches(
                            &sessions,
                            &caller.session_id,
                            current.as_ref(),
                            &expected,
                            is_new,
                        ) {
                            return Err(bamboo_skills::SkillError::Validation(
                                "Skill Session changed during preparation".into(),
                            ));
                        }
                        // Synchronous final scope resolution after the last await.
                        // An unchanged Session path may now resolve elsewhere.
                        let current_scope =
                            canonical_input_scope(&host_access, &session).map_err(|error| {
                                bamboo_skills::SkillError::Validation(error.to_string())
                            })?;
                        if (current_scope.workspace, current_scope.project) != expected_scope {
                            return Err(bamboo_skills::SkillError::Validation(
                                "Skill Project/workspace scope changed during preparation".into(),
                            ));
                        }
                        publication.validate_current()?;
                        let caller_intent = caller.invocation.is_some();
                        let caller = SkillInputRestrictions {
                            input_id: &caller.input_id,
                            ceiling: restrictions.ceiling.as_ref(),
                            disabled: &restrictions.disabled,
                            root_ultra: restrictions.deny_all,
                            mode: caller.mode.as_deref(),
                        };
                        prepare_current_skill_input(
                            &user,
                            Ok(&caller),
                            caller_intent.then_some((user.id.as_str(), publication.inputs())),
                        )
                        .map_err(bamboo_skills::SkillError::Validation)
                    })
                })
                .await
                .map_err(|error| ToolError::Execution(error.to_string()))?
        } else {
            let current = sessions
                .storage()
                .load_session(&caller.session_id)
                .await
                .map_err(|error| ToolError::Execution(error.to_string()))?;
            if !current_input_session_matches(
                &sessions,
                &caller.session_id,
                current.as_ref(),
                &expected,
                is_new,
            ) {
                return Err(ToolError::Execution(
                    "Skill Session changed during preparation".into(),
                ));
            }
            prepare_current_skill_input(&user, Err("ordinary input has no Skill invocation"), None)
                .map_err(ToolError::Execution)?
        };
        // Explicit Source validation has completed and publication has released.
        // Ordinary input has no Source; both branches accept the same authority.
        // Config/Session owners remain held; no await follows this acceptance.
        self.resolver.validate_current(ctx, &fresh)?;
        Ok(result)
    }
}

struct InputPreparation<'a> {
    ctx: &'a ToolCtx,
    user: &'a bamboo_agent_core::Message,
    selections: &'a [bamboo_skills::WorkflowSelection],
    caller: SkillCatalogCaller,
    requested: std::collections::BTreeSet<String>,
    session: bamboo_agent_core::Session,
    expected: Value,
    is_new: bool,
    owner: Option<&'a bamboo_storage::session_merge::SessionLockGuard>,
}

fn validate_input_caller(
    ctx: &ToolCtx,
    user: &bamboo_agent_core::Message,
    caller: &SkillCatalogCaller,
    selections: &[bamboo_skills::WorkflowSelection],
) -> Result<std::collections::BTreeSet<String>, ToolError> {
    use bamboo_engine::session_app::skill_input::MAX_EXPLICIT_SKILLS;
    let invalid =
        || ToolError::Execution("Skill preappend caller/input is stale or invalid".into());
    if ctx.session_id() != Some(caller.session_id.as_str())
        || user.role != bamboo_agent_core::Role::User
        || user.id != caller.input_id
        || [&caller.caller_id, &caller.input_id, &caller.session_id]
            .iter()
            .any(|id| id.is_empty() || id.len() > MAX_HANDLE_BYTES)
        || caller.mode.as_ref().is_some_and(|mode| {
            mode.is_empty()
                || mode.len() > 256
                || !mode
                    .chars()
                    .all(|ch| ch.is_ascii_alphanumeric() || ch == '-')
        })
        || caller
            .invocation
            .as_ref()
            .is_some_and(|intent| intent.input_id != user.id)
        || selections.len() > MAX_EXPLICIT_SKILLS
    {
        return Err(invalid());
    }
    let requested = selections
        .iter()
        .map(|selection| selection.id.clone())
        .collect::<std::collections::BTreeSet<_>>();
    if caller
        .invocation
        .as_ref()
        .is_some_and(|intent| intent.skills != requested)
        || (!requested.is_empty() && caller.invocation.is_none())
    {
        return Err(invalid());
    }
    Ok(requested)
}

fn current_input_candidate_matches(
    checkpoint: &bamboo_agent_core::Session,
    candidate: &bamboo_agent_core::Session,
) -> Result<bool, ToolError> {
    // Allow the existing UserPromptSubmit observation checkpoint only. Preserve
    // all runtime permission/control fields, identity, history and host authority.
    let normalize = |session: &bamboo_agent_core::Session| -> Result<Value, ToolError> {
        let mut value = serde_json::to_value(session).map_err(json_error)?;
        let default_runtime = bamboo_domain::AgentRuntimeState::new(&session.id);
        let mut runtime = serde_json::to_value(
            session
                .agent_runtime_state
                .as_ref()
                .unwrap_or(&default_runtime),
        )
        .map_err(json_error)?;
        for key in [
            "checkpoints",
            "hook_contexts",
            "stop_hook_forced_continuations",
        ] {
            runtime.as_object_mut().expect("runtime object").remove(key);
        }
        value["agent_runtime_state"] = runtime;
        if let Some(metadata) = value.get_mut("metadata").and_then(Value::as_object_mut) {
            metadata.remove("runtime.plugin_prompt_prechecked");
        }
        Ok(value)
    };
    Ok(normalize(checkpoint)? == normalize(candidate)?)
}

fn current_input_session_matches(
    sessions: &bamboo_engine::SessionRepository,
    session_id: &str,
    current: Option<&bamboo_agent_core::Session>,
    expected: &Value,
    is_new: bool,
) -> bool {
    if is_new {
        current.is_none() && sessions.cache().get(session_id).is_none()
    } else {
        current.is_some_and(|current| {
            serde_json::to_value(current).is_ok_and(|actual| &actual == expected)
        })
    }
}

// No await or store/cache mutation: compare the actual canonical scope at the
// acceptance boundary while the Session owner and publication remain held.
fn canonical_input_scope(
    access: &SkillToolAccess,
    session: &bamboo_agent_core::Session,
) -> Result<super::SessionSkillScope, ToolError> {
    let mut scope = access.skill_scope_for_session(session)?;
    let resolve = |path: &std::path::Path| {
        std::fs::canonicalize(path).map_err(|error| {
            ToolError::Execution(format!("Skill input scope is unavailable: {error}"))
        })
    };
    scope.workspace = scope.workspace.as_deref().map(resolve).transpose()?;
    if let Some((_, home)) = &mut scope.project {
        *home = resolve(home)?;
    }
    Ok(scope)
}

type SkillScopeIdentity = (Option<String>, Option<String>, bool, u64);

struct SelectedCatalogContext {
    caller: SkillCatalogCaller,
    snapshot: SkillCatalogSnapshot,
    identity: String,
    store: Arc<SkillStore>,
    access: SkillCatalogEligibility,
    scope: SkillScopeIdentity,
    automatic_prompt: Option<(Vec<SkillCatalogMetadata>, AutomaticSkillOutcome)>,
}

enum MetadataError {
    Tool(ToolError),
    OptionalCapacity(SkillError),
}

impl From<ToolError> for MetadataError {
    fn from(error: ToolError) -> Self {
        Self::Tool(error)
    }
}

impl From<MetadataError> for ToolError {
    fn from(error: MetadataError) -> Self {
        match error {
            MetadataError::Tool(error) => error,
            MetadataError::OptionalCapacity(error) => skill_store_error(error),
        }
    }
}

/// Keeps the current Skill store alive for a finite host execution. The lease
/// grants no access. Each catalog and Reader call still verifies its caller.
#[derive(Default)]
pub struct SkillScopeLease {
    state: Mutex<SkillScopeLeaseState>,
}

#[derive(Default)]
struct SkillScopeLeaseState {
    store: Option<Arc<SkillStore>>,
    closed: bool,
}

impl SkillScopeLease {
    pub fn close(&self) {
        let mut state = self.state.lock().expect("Skill scope lease lock");
        state.closed = true;
        state.store = None;
    }

    fn retain(&self, store: Arc<SkillStore>) -> Result<(), ToolError> {
        let mut state = self.state.lock().expect("Skill scope lease lock");
        if state.closed {
            return Err(ToolError::Execution("Skill scope lease has ended".into()));
        }
        state.store = Some(store);
        Ok(())
    }

    fn check_open(&self) -> Result<(), ToolError> {
        if self.state.lock().expect("Skill scope lease lock").closed {
            return Err(ToolError::Execution("Skill scope lease has ended".into()));
        }
        Ok(())
    }
}

/// Exported metadata Tool; a trusted resolver is mandatory at construction.
/// It is intentionally not installed in any live registry by this API slice.
pub struct SkillsListTool {
    access: SkillToolAccess,
    resolver: Arc<dyn SkillCatalogCallerResolver>,
    scope_lease: Option<Weak<SkillScopeLease>>,
    #[cfg(test)]
    pub(super) store_selection_barrier: Option<Arc<(tokio::sync::Notify, tokio::sync::Notify)>>,
}
impl SkillsListTool {
    pub fn new(
        manager: Arc<SkillManager>,
        config: Arc<RwLock<Config>>,
        sessions: bamboo_engine::SessionRepository,
        resolver: Arc<dyn SkillCatalogCallerResolver>,
    ) -> Self {
        Self {
            access: SkillToolAccess::new(manager, config, sessions),
            resolver,
            scope_lease: None,
            #[cfg(test)]
            store_selection_barrier: None,
        }
    }
    pub fn with_project_store(mut self, projects: Arc<bamboo_projects::ProjectStore>) -> Self {
        self.access = self.access.with_project_store(projects);
        self
    }

    pub fn with_scope_lease(mut self, lease: &Arc<SkillScopeLease>) -> Self {
        self.scope_lease = Some(Arc::downgrade(lease));
        self
    }

    /// Render eligible metadata using the same fresh caller/input projection as
    /// skills_list. This does not install a live Tool or read Skill bodies.
    pub async fn render_catalog(&self, ctx: &ToolCtx) -> Result<SkillCatalogRender, ToolError> {
        Ok(Self::render_prepared(self.metadata(ctx, false).await?))
    }

    /// Project the current authorized User's task onto the Native prompt.
    /// An unselected ordinary Root can continue without this optional metadata
    /// when publishing its effective catalog encounters snapshot budget pressure.
    pub async fn render_task_catalog(
        &self,
        ctx: &ToolCtx,
    ) -> Result<Option<SkillCatalogRender>, ToolError> {
        match self.metadata(ctx, true).await {
            Ok(prepared) => Ok(Some(Self::render_prepared(prepared))),
            Err(MetadataError::OptionalCapacity(error)) => {
                tracing::debug!(%error, "Optional Skill catalog deferred under snapshot pressure");
                Ok(None)
            }
            Err(error) => Err(error.into()),
        }
    }

    fn render_prepared(prepared: SelectedCatalogContext) -> SkillCatalogRender {
        let budget = skill_metadata_budget(
            prepared.caller.context_window,
            prepared.caller.metadata_tokens,
        );
        let Some((mut candidates, outcome)) = prepared.automatic_prompt else {
            return render_skill_catalog(
                &prepared.snapshot.entries,
                SkillCatalogRenderPolicy::ExtensionCompatible,
                budget,
            );
        };
        for candidate in &mut candidates {
            candidate.description = bounded_summary(&candidate.description);
            if let Some(summary) = &mut candidate.short_description {
                *summary = bounded_summary(summary);
            }
        }
        let rendered = render_skill_catalog(
            &candidates,
            SkillCatalogRenderPolicy::ExtensionCompatible,
            budget,
        );
        let outcome = if rendered.omitted_count > 0 {
            AutomaticSkillOutcome::BudgetDropped
        } else {
            outcome
        };
        tracing::debug!(
            outcome = ?outcome,
            advertised_candidates = rendered.included_count,
            "Native automatic Skill prompt evaluated"
        );
        rendered
    }

    async fn metadata(
        &self,
        ctx: &ToolCtx,
        match_current_task: bool,
    ) -> Result<SelectedCatalogContext, MetadataError> {
        // Await the trusted adapter before any Source publication guard is held.
        let caller = self.resolver.resolve(ctx).await?;
        if ctx.session_id() != Some(caller.session_id.as_str())
            || [&caller.caller_id, &caller.input_id, &caller.session_id]
                .iter()
                .any(|id| id.is_empty() || id.len() > MAX_HANDLE_BYTES)
            || caller.mode.as_ref().is_some_and(|mode| {
                mode.is_empty()
                    || mode.len() > 256
                    || !mode
                        .chars()
                        .all(|ch| ch.is_ascii_alphanumeric() || ch == '-')
            })
            || caller
                .invocation
                .as_ref()
                .is_some_and(|intent| intent.input_id != caller.input_id)
        {
            return Err(ToolError::Execution(
                "Skill caller/input binding is stale or invalid".into(),
            )
            .into());
        }
        let session = self
            .access
            .session_for_context(ctx.session_id())
            .await
            .ok_or_else(|| ToolError::Execution("Skill caller session is unavailable".into()))?;
        let Some(input) = session.messages.iter().find(|message| {
            message.id == caller.input_id && message.role == bamboo_agent_core::Role::User
        }) else {
            return Err(ToolError::Execution("Accepted Skill input is unavailable".into()).into());
        };
        let access = SkillCatalogEligibility {
            ceiling: caller.ceiling.clone(),
            explicit: caller
                .invocation
                .as_ref()
                .map(|intent| intent.skills.clone())
                .unwrap_or_default(),
            disabled: self
                .access
                .config
                .read()
                .await
                .disabled_skill_ids()
                .into_iter()
                .collect(),
            deny_all: session.model_orchestration_only_enabled(),
        };
        let scope = scope_identity(&session);
        let resolved_scope = self.access.skill_scope_for_session(&session)?;
        let projection = async {
            let store = self.access.store_for_scope(resolved_scope).await?;
            #[cfg(test)]
            if let Some((entered, release)) = self.store_selection_barrier.as_deref() {
                entered.notify_one();
                release.notified().await;
            }
            let store = store.retain_mode_store(caller.mode.as_deref()).await?;
            let (snapshot, automatic_prompt) = if match_current_task && caller.invocation.is_none()
            {
                let (snapshot, candidates, outcome) = store
                    .progressive_automatic_catalog_for_mode(None, &access, &input.content)
                    .await?;
                (snapshot, Some((candidates, outcome)))
            } else {
                let snapshot = store.progressive_catalog_for_mode(None, &access).await?;
                (snapshot, None)
            };
            Ok::<_, SkillError>((store, snapshot, automatic_prompt))
        }
        .await;
        let (store, snapshot, automatic_prompt) = match projection {
            Err(error @ SkillError::PublicationBudgetExceeded { .. })
                if match_current_task
                    && caller.invocation.is_none()
                    && caller.ceiling.is_none()
                    && !access.deny_all
                    && bamboo_domain::SessionCallerReference::from(&session).is_ordinary_root() =>
            {
                self.recheck_scope(ctx, &caller, &access, &scope).await?;
                if let Some(lease) = &self.scope_lease {
                    lease
                        .upgrade()
                        .ok_or_else(|| ToolError::Execution("Skill scope lease has ended".into()))?
                        .check_open()?;
                }
                return Err(MetadataError::OptionalCapacity(error));
            }
            result => result.map_err(skill_store_error)?,
        };
        let identity = fingerprint(&(
            &snapshot.identity,
            &caller,
            &access,
            session.workspace_path_meta(),
            session.project_id_meta(),
            session.root_tool_authority_revision,
        ))?;
        let prepared = SelectedCatalogContext {
            caller,
            snapshot,
            identity,
            store,
            access,
            scope,
            automatic_prompt,
        };
        self.recheck(ctx, &prepared).await?;
        if let Some(lease) = &self.scope_lease {
            lease
                .upgrade()
                .ok_or_else(|| ToolError::Execution("Skill scope lease has ended".into()))?
                .retain(prepared.store.clone())?;
        }
        Ok(prepared)
    }

    async fn recheck(
        &self,
        ctx: &ToolCtx,
        prepared: &SelectedCatalogContext,
    ) -> Result<(), ToolError> {
        self.recheck_scope(ctx, &prepared.caller, &prepared.access, &prepared.scope)
            .await
    }

    async fn recheck_scope(
        &self,
        ctx: &ToolCtx,
        expected: &SkillCatalogCaller,
        access: &SkillCatalogEligibility,
        scope: &SkillScopeIdentity,
    ) -> Result<(), ToolError> {
        // Resolve first: the adapter may await while official Session/config setters run.
        let caller = self.resolver.resolve(ctx).await?;
        // Hold configuration stable before the last Session await. Everything after
        // that read compares the current caller/scope/input/config synchronously.
        let config = self.access.config.read().await;
        let current = self
            .access
            .session_for_context(ctx.session_id())
            .await
            .ok_or_else(|| ToolError::Execution("Skill caller session is unavailable".into()))?;
        if scope != &scope_identity(&current)
            || !current.messages.iter().any(|message| {
                message.id == caller.input_id && message.role == bamboo_agent_core::Role::User
            })
            || fingerprint(&caller)? != fingerprint(expected)?
            || access.disabled != config.disabled_skill_ids().into_iter().collect()
        {
            return Err(ToolError::Execution(
                "Skill host scope/caller changed during projection".into(),
            ));
        }
        Ok(())
    }

    /// Unregistered Rust helper: materialize one complete current chosen file.
    /// Mandatory trusted resolution and the same list/render authorizer apply.
    pub async fn selected_source(
        &self,
        ctx: &ToolCtx,
        package: &str,
        resource: &str,
    ) -> Result<SelectedSkillSource, ToolError> {
        let prepared = self.metadata(ctx, false).await?;
        self.selected_prepared(ctx, &prepared, package, resource)
            .await
    }

    async fn selected_prepared(
        &self,
        ctx: &ToolCtx,
        prepared: &SelectedCatalogContext,
        package: &str,
        resource: &str,
    ) -> Result<SelectedSkillSource, ToolError> {
        let snapshot = prepared
            .store
            .selected_source_for_mode(
                None,
                &prepared.access,
                &prepared.snapshot,
                package,
                resource,
            )
            .await
            .map_err(|error| ToolError::Execution(error.to_string()))?;
        self.recheck(ctx, prepared).await?;
        let identity = fingerprint(&(&prepared.identity, &snapshot.identity))?;
        Ok(SelectedSkillSource { snapshot, identity })
    }

    /// Revalidate historical owned data without materializing another whole file.
    /// R2 may reuse this probe; no cache/cursor/Tool is installed by this API.
    pub async fn probe_selected_source(
        &self,
        ctx: &ToolCtx,
        selected: &SelectedSkillSource,
    ) -> Result<(), ToolError> {
        let prepared = self.metadata(ctx, false).await?;
        self.probe_prepared(ctx, &prepared, selected).await
    }

    async fn probe_prepared(
        &self,
        ctx: &ToolCtx,
        prepared: &SelectedCatalogContext,
        selected: &SelectedSkillSource,
    ) -> Result<(), ToolError> {
        let identity = prepared
            .store
            .probe_selected_source_for_mode(
                None,
                &prepared.access,
                &prepared.snapshot,
                &selected.snapshot.package,
                &selected.snapshot.resource,
            )
            .await
            .map_err(|error| ToolError::Execution(error.to_string()))?;
        self.recheck(ctx, prepared).await?;
        if fingerprint(&(&prepared.identity, identity))? != selected.identity {
            return Err(ToolError::Execution(
                "selected Skill caller/source changed. Run skills_list again to select an eligible package, then start skills_read without a cursor."
                    .into(),
            ));
        }
        Ok(())
    }
}

#[async_trait]
impl Tool for SkillsListTool {
    fn name(&self) -> &str {
        "skills_list"
    }
    fn description(&self) -> &str {
        "List currently eligible Instruction Skill metadata, package and main-resource locators. Continue with next_cursor until metadata EOF."
    }
    fn parameters_schema(&self) -> Value {
        json!({"type":"object","properties":{"cursor":{"type":"string","maxLength":MAX_HANDLE_BYTES},"limit":{"type":"integer","minimum":1,"maximum":20}},"additionalProperties":false})
    }
    fn classify(&self, _: &Value) -> ToolClass {
        ToolClass::READONLY_PARALLEL
    }
    async fn invoke(&self, args: Value, ctx: ToolCtx) -> Result<ToolOutcome, ToolError> {
        let args: ListArgs = serde_json::from_value(args)
            .map_err(|error| ToolError::InvalidArguments(error.to_string()))?;
        let limit = args.limit.unwrap_or(20);
        if !(1..=20).contains(&limit) {
            return Err(ToolError::InvalidArguments(
                "skills_list limit must be 1..20".into(),
            ));
        }
        let prepared = self.metadata(&ctx, false).await?;
        let snapshot = prepared.snapshot;
        let identity = fingerprint(&(prepared.identity, limit))?;
        let budget = prepared.caller.response_bytes.min(MAX_SKILLS_LIST_BYTES);
        let start = parse_cursor(args.cursor.as_deref(), &identity, snapshot.entries.len())?;
        let mut end = snapshot.entries.len().min(start.saturating_add(limit));
        loop {
            let skills = snapshot.entries[start..end]
                .iter()
                .map(|entry| {
                    let description = entry
                        .short_description
                        .as_deref()
                        .unwrap_or(&entry.description);
                    ListedSkill {
                        package: entry.package.clone(),
                        name: truncate_name(&entry.name),
                        description: truncate_description(description),
                        main_resource: entry.main_resource.clone(),
                    }
                })
                .collect();
            let response = ListResponse {
                skills,
                warnings: Vec::new(),
                next_cursor: (end < snapshot.entries.len()).then(|| format!("{identity}:{end}")),
            };
            let result =
                ToolResult::text(true, serde_json::to_string(&response).map_err(json_error)?);
            if page_size(&result, &ctx.tool_call_id)? <= budget {
                return Ok(ToolOutcome::Completed(result));
            }
            if end > start.saturating_add(1) {
                end -= 1;
            } else {
                return Err(ToolError::Execution(
                    "skills_list response budget cannot fit one complete metadata entry/envelope"
                        .into(),
                ));
            }
        }
    }
}

fn scope_identity(session: &bamboo_agent_core::Session) -> SkillScopeIdentity {
    (
        session.workspace_path_meta(),
        session.project_id_meta(),
        session.model_orchestration_only_enabled(),
        session.root_tool_authority_revision,
    )
}
fn json_error(error: serde_json::Error) -> ToolError {
    ToolError::Execution(error.to_string())
}
fn fingerprint(value: &impl Serialize) -> Result<String, ToolError> {
    Ok(hex::encode(Sha256::digest(
        serde_json::to_vec(value).map_err(json_error)?,
    )))
}
fn parse_cursor(cursor: Option<&str>, identity: &str, count: usize) -> Result<usize, ToolError> {
    let Some(cursor) = cursor else {
        return Ok(0);
    };
    let invalid = || ToolError::InvalidArguments("skills_list cursor is stale or invalid".into());
    if cursor.len() > MAX_HANDLE_BYTES {
        return Err(invalid());
    }
    let (fingerprint, offset) = cursor.split_once(':').ok_or_else(invalid)?;
    let offset = offset.parse::<usize>().map_err(|_| invalid())?;
    if fingerprint != identity || offset > count {
        return Err(invalid());
    }
    Ok(offset)
}
fn truncate_name(value: &str) -> String {
    let mut end = value.len().min(256);
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    value[..end].to_owned()
}
fn truncate_description(value: &str) -> String {
    if value.chars().count() <= 1_024 {
        return value.to_string();
    }
    format!("{}...", value.chars().take(1_021).collect::<String>())
}

// Count serialized bytes without retaining cloned response/provider strings.
#[derive(Default)]
struct WireCount {
    bytes: usize,
    escaped: usize,
}
impl std::io::Write for WireCount {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.bytes += bytes.len();
        self.escaped += bytes
            .iter()
            .map(|byte| match byte {
                b'"' | b'\\' | b'\n' | b'\r' | b'\t' | 8 | 12 => 2,
                0..=31 => 6,
                _ => 1,
            })
            .sum::<usize>();
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
fn serialized_size(value: &impl Serialize) -> Result<usize, ToolError> {
    let mut count = WireCount::default();
    serde_json::to_writer(&mut count, value).map_err(json_error)?;
    Ok(count.bytes)
}
#[derive(Serialize)]
struct OpenAiOutput<'a, T: Serialize> {
    #[serde(rename = "type")]
    kind: &'static str,
    call_id: &'a str,
    output: T,
}
#[derive(Serialize)]
struct CacheText<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    text: &'a str,
    prompt_cache_breakpoint: ExplicitCache,
}
#[derive(Serialize)]
struct ExplicitCache {
    mode: &'static str,
}
#[derive(Serialize)]
struct AnthropicOutput<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    tool_use_id: &'a str,
    content: &'a str,
    is_error: bool,
    cache_control: AnthropicCache,
}
#[derive(Serialize)]
struct AnthropicCache {
    #[serde(rename = "type")]
    kind: &'static str,
    ttl: &'static str,
}
#[derive(Serialize)]
struct ChatOutput<'a> {
    role: &'static str,
    tool_call_id: &'a str,
    content: &'a str,
}
#[derive(Serialize)]
struct GeminiOutput<'a> {
    #[serde(rename = "functionResponse")]
    function_response: GeminiResponse<'a>,
}
#[derive(Serialize)]
struct GeminiResponse<'a> {
    name: &'a str,
    response: Option<()>,
}
// Charge the actual largest page-bearing block, including 1h cache TTL.
// List/read construct compact JSON objects. Gemini keeps that object, so its
// raw serialized length replaces null in a borrowed skeleton without parsing,
// retaining or cloning the page; all other providers carry an escaped string.
pub(super) fn page_size(result: &ToolResult, call_id: &str) -> Result<usize, ToolError> {
    Ok([
        serialized_size(result)?,
        serialized_size(&ChatOutput {
            role: "tool",
            tool_call_id: call_id,
            content: &result.result,
        })?,
        serialized_size(&GeminiOutput {
            function_response: GeminiResponse {
                name: call_id,
                response: None,
            },
        })? - 4
            + result.result.len(),
        serialized_size(&OpenAiOutput {
            kind: "function_call_output",
            call_id,
            output: result.result.as_str(),
        })?,
        serialized_size(&OpenAiOutput {
            kind: "function_call_output",
            call_id,
            output: [CacheText {
                kind: "input_text",
                text: &result.result,
                prompt_cache_breakpoint: ExplicitCache { mode: "explicit" },
            }],
        })?,
        serialized_size(&AnthropicOutput {
            kind: "tool_result",
            tool_use_id: call_id,
            content: &result.result,
            is_error: false,
            cache_control: AnthropicCache {
                kind: "ephemeral",
                ttl: "1h",
            },
        })?,
    ]
    .into_iter()
    .max()
    .unwrap_or(0))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadArgs {
    package: String,
    resource: Option<String>,
    cursor: Option<String>,
}
#[derive(Serialize)]
struct ReadResponse<'a> {
    package: &'a str,
    resource: &'a str,
    contents: &'a str,
    next_cursor: Option<String>,
}

/// Complete-file paging API; deliberately unregistered until runtime migration.
/// It shares list/render's mandatory fresh host resolver and selected source path.
pub struct SkillsReadTool {
    catalog: SkillsListTool,
    cache: SelectedSkillReadCache,
    // First-page calls share one in-flight file budget through the final
    // probe. Continuations never wait on this lock.
    first_page: tokio::sync::Mutex<()>,
}
impl SkillsReadTool {
    pub fn new(catalog: SkillsListTool) -> Self {
        Self {
            catalog,
            cache: SelectedSkillReadCache::default(),
            first_page: tokio::sync::Mutex::new(()),
        }
    }
    async fn start_read(
        &self,
        ctx: &ToolCtx,
        prepared: &SelectedCatalogContext,
        package: &str,
        resource: &str,
    ) -> Result<Arc<CachedSkillRead>, ToolError> {
        // Repeating page one must not evict a continuation already in flight
        // for the same selection. Never recover an entry after real eviction.
        if let Some(entry) = self.cache.current_for(package, resource) {
            let selected = SelectedSkillSource {
                snapshot: entry.snapshot.clone(),
                identity: entry.identity.clone(),
            };
            if self
                .catalog
                .probe_prepared(ctx, prepared, &selected)
                .await
                .is_ok()
            {
                return Ok(entry);
            }
        }
        self.cache.clear();
        let selected = self
            .catalog
            .selected_prepared(ctx, prepared, package, resource)
            .await?;
        Ok(self.cache.admit(selected.snapshot, selected.identity))
    }

    fn validate_handle(value: &str) -> Result<(), ToolError> {
        if value.is_empty() || value.len() > MAX_HANDLE_BYTES || value.chars().any(char::is_control)
        {
            return Err(ToolError::InvalidArguments(
                "skills_read handle is empty, oversized or contains controls".into(),
            ));
        }
        Ok(())
    }
    fn response<'a>(
        entry: &'a CachedSkillRead,
        contents: &'a str,
        offset: Option<usize>,
    ) -> ReadResponse<'a> {
        ReadResponse {
            package: &entry.snapshot.package,
            resource: &entry.snapshot.resource,
            contents,
            next_cursor: offset.map(|offset| entry.cursor(offset)),
        }
    }
}
#[async_trait]
impl Tool for SkillsReadTool {
    fn name(&self) -> &str {
        "skills_read"
    }
    fn description(&self) -> &str {
        "Read a selected Skill package file; continue next_cursor until complete EOF."
    }
    fn parameters_schema(&self) -> Value {
        json!({"type":"object","properties":{"package":{"type":"string","maxLength":MAX_HANDLE_BYTES},"resource":{"type":"string","maxLength":MAX_HANDLE_BYTES},"cursor":{"type":"string","maxLength":MAX_HANDLE_BYTES}},"required":["package"],"additionalProperties":false})
    }
    fn classify(&self, _: &Value) -> ToolClass {
        ToolClass::READONLY_PARALLEL
    }
    async fn invoke(&self, args: Value, ctx: ToolCtx) -> Result<ToolOutcome, ToolError> {
        let args: ReadArgs = serde_json::from_value(args)
            .map_err(|error| ToolError::InvalidArguments(error.to_string()))?;
        Self::validate_handle(&args.package)?;
        let resource = args.resource.as_deref().unwrap_or("SKILL.md");
        Self::validate_handle(resource)?;
        Self::validate_handle(&ctx.tool_call_id)?;
        if let Some(cursor) = &args.cursor {
            Self::validate_handle(cursor)?;
        }
        // One context, store and authorizer, resolved before cache access.
        let prepared = self.catalog.metadata(&ctx, false).await?;
        if !prepared
            .snapshot
            .entries
            .iter()
            .any(|entry| entry.package == args.package)
        {
            return Err(ToolError::Execution(
                "selected Skill is not currently eligible. Use a package identifier returned by skills_list for the current session."
                    .into(),
            ));
        }
        let _first_page;
        let (entry, start) = if let Some(cursor) = &args.cursor {
            let (entry, offset) = self.cache.lookup(cursor).map_err(|error| {
                ToolError::Execution(format!(
                    "{error}. Restart skills_read for this package and resource without a cursor."
                ))
            })?;
            if entry.snapshot.package != args.package || entry.snapshot.resource != resource {
                return Err(ToolError::InvalidArguments(
                    "skills_read cursor resource changed".into(),
                ));
            }
            (entry, offset)
        } else {
            _first_page = self.first_page.lock().await;
            let entry = self
                .start_read(&ctx, &prepared, &args.package, resource)
                .await?;
            (entry, 0)
        };
        let budget = prepared.caller.response_bytes.min(MAX_SKILLS_LIST_BYTES);
        let overhead = page_size(&ToolResult::text(true, ""), &ctx.tool_call_id)?;
        let page = entry
            .snapshot
            .page_response(
                start,
                budget,
                |contents, offset| {
                    let mut count = WireCount::default();
                    serde_json::to_writer(&mut count, &Self::response(&entry, contents, offset))
                        .map_err(|e| bamboo_skills::SkillError::Validation(e.to_string()))?;
                    Ok(overhead.saturating_add(count.escaped))
                },
                |contents, offset, writer| {
                    serde_json::to_writer(writer, &Self::response(&entry, contents, offset))
                        .map_err(|e| bamboo_skills::SkillError::Validation(e.to_string()))
                },
            )
            .map_err(skill_error)?;
        // Keep the page and selected allocation charged through final fresh checks.
        let selected = SelectedSkillSource {
            snapshot: entry.snapshot.clone(),
            identity: entry.identity.clone(),
        };
        self.catalog
            .probe_prepared(&ctx, &prepared, &selected)
            .await?;
        if !self.cache.contains(&entry) {
            return Err(ToolError::Execution(
                "skills_read cursor was evicted during read".into(),
            ));
        }
        Ok(ToolOutcome::Completed(ToolResult::text(
            true,
            page.into_text(),
        )))
    }
}
fn skill_error(error: bamboo_skills::SkillError) -> ToolError {
    ToolError::Execution(error.to_string())
}

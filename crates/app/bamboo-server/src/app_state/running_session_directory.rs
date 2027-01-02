use std::{
    collections::HashMap,
    sync::{Arc, OnceLock, Weak},
};

use async_trait::async_trait;
use bamboo_agent_core::tools::{ToolCtx, ToolError};
use bamboo_domain::{
    session::TaskItemStatus, HostSessionRight, Session, SessionActivationPort,
    SessionCallerReference, Storage, CONNECT_SESSION_ORIGIN_KEY, DEFAULT_SUPERVISOR_SESSION_ID,
};
use bamboo_engine::{SessionActivationRouter, SessionMessenger};
use bamboo_server_tools::session_coordination::{RunningSessionDirectory, RunningSessionTarget};
use chrono::Utc;
use tokio::sync::RwLock;

use super::{AgentRunner, AgentStatus};

pub(super) struct ProjectRunningSessionDirectory {
    pub(super) storage: Arc<dyn Storage>,
    pub(super) messenger: Arc<SessionMessenger>,
    pub(super) router: Arc<SessionActivationRouter>,
    pub(super) runners: Arc<RwLock<HashMap<String, AgentRunner>>>,
    pub(super) scheduler: OnceLock<Weak<super::SpawnScheduler>>,
}

impl ProjectRunningSessionDirectory {
    async fn caller_session(&self, caller: &SessionCallerReference) -> Result<Session, ToolError> {
        let current = self
            .storage
            .load_runtime_control_plane(&caller.session_id)
            .await
            .map_err(|_| authority_unavailable())?
            .filter(|session| caller.matches_session(session))
            .ok_or_else(authority_unavailable)?;
        current
            .check_execution_compatibility()
            .map_err(|_| authority_unavailable())?;
        Ok(current)
    }

    fn runner_live(runners: &RwLock<HashMap<String, AgentRunner>>, id: &str, run_id: &str) -> bool {
        runners.try_read().is_ok_and(|entries| {
            entries.get(id).is_some_and(|runner| {
                runner.run_id == run_id
                    && matches!(runner.status, AgentStatus::Running)
                    && !runner.cancel_token.is_cancelled()
            })
        })
    }

    // Native Child runs own a physical task, but their activation registration
    // is not a birth-bound delivery lease. Only an ID-only observation may
    // use this proof. Explicit directory/send operations keep their own guard.
    async fn active_worker(&self, target: &Session, run_id: &str) -> bool {
        let Some(native_run) = target.raw_metadata("runtime.local_task.run_id") else {
            return self.is_running(target, run_id).await;
        };
        if native_run != run_id
            || target.raw_metadata("runtime.local_task.state") != Some("running")
            || !self.router.owns_run(&target.id, run_id).await
        {
            return false;
        }
        self.scheduler
            .get()
            .and_then(Weak::upgrade)
            .and_then(|scheduler| {
                scheduler.native_task_liveness(&target.id, run_id, target.created_at)
            })
            .is_some()
            && Self::runner_live(&self.runners, &target.id, run_id)
    }

    async fn is_running(&self, target: &Session, run_id: &str) -> bool {
        let id = target.id.clone();
        let birth = target.created_at;
        let run_id = run_id.to_owned();
        let runners = self.runners.clone();
        let router = self.router.clone();
        tokio::task::spawn_blocking(move || {
            let Ok(_owner) = router.retain_expected_run_blocking(&id, birth, &run_id) else {
                return false;
            };
            // Never wait for the runner table while holding its publication fence.
            Self::runner_live(&runners, &id, &run_id)
        })
        .await
        .unwrap_or(false)
    }
}

#[async_trait]
impl RunningSessionDirectory for ProjectRunningSessionDirectory {
    async fn active_sibling_workers(&self, caller: &SessionCallerReference) -> Vec<String> {
        self.targets(caller, None, 3, true)
            .await
            .unwrap_or_default()
            .into_iter()
            .map(|target| target.session_id)
            .collect()
    }

    async fn list_running(
        &self,
        ctx: &ToolCtx,
        query: Option<&str>,
        limit: usize,
    ) -> Result<Vec<RunningSessionTarget>, ToolError> {
        let caller = ctx
            .session_id()
            .and_then(|id| ctx.executing_caller_for(id))
            .ok_or_else(authority_unavailable)?;
        self.targets(caller, query, limit, false).await
    }
}

fn ordinary_worker(session: &Session) -> bool {
    use bamboo_engine::session_app::child_session::named_profile::{
        has_named_profile, NATIVE_LEAF_ROLE_HINT,
    };
    session.kind == bamboo_domain::SessionKind::Child
        && session.parent_session_id.is_some()
        && session.parent_created_at.is_some()
        && !session.is_child_launch_cancelled(session.child_launch_generation())
        && session.subagent_type().as_deref() == Some("worker")
        && session
            .metadata
            .get("spawned_by")
            .is_some_and(|v| v == "SubAgent")
        && !session
            .metadata
            .contains_key(bamboo_engine::ticket_runtime::TICKET_DISPATCH_KEY)
        && !session.metadata.contains_key(CONNECT_SESSION_ORIGIN_KEY)
        && !has_named_profile(session)
        && !session.metadata.contains_key(NATIVE_LEAF_ROLE_HINT)
}

impl ProjectRunningSessionDirectory {
    async fn targets(
        &self,
        caller: &SessionCallerReference,
        query: Option<&str>,
        limit: usize,
        siblings_only: bool,
    ) -> Result<Vec<RunningSessionTarget>, ToolError> {
        let source = self.caller_session(caller).await?;
        let scope = self
            .storage
            .find_host_session_scope(caller)
            .await
            .map_err(|_| authority_unavailable())?;
        // Automatic hints are narrower than an explicit directory request.
        // Leave finite scopes to their own, explicitly requested directory.
        if siblings_only && (scope.is_some() || !ordinary_worker(&source)) {
            return Ok(Vec::new());
        }
        let mut candidates: Vec<_> = self
            .runners
            .read()
            .await
            .iter()
            .filter(|(id, runner)| {
                *id != &caller.session_id && matches!(runner.status, AgentStatus::Running)
            })
            .map(|(id, runner)| {
                (
                    id.clone(),
                    runner.run_id.clone(),
                    runner.last_activity_at().unwrap_or(runner.started_at),
                )
            })
            .collect();
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        candidates.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| a.0.cmp(&b.0)));
        if siblings_only {
            candidates.truncate(8);
        }

        let scoped = match scope.as_ref() {
            Some(token) => self
                .storage
                .list_host_scoped_targets(token, caller)
                .await
                .map_err(|_| authority_unavailable())?
                .into_iter()
                .map(|target| (target.observation.identity.session_id.clone(), target))
                .collect::<HashMap<_, _>>(),
            None if caller.authority_identity.is_ordinary() => HashMap::new(),
            None => return Ok(Vec::new()),
        };
        let source_project = source.project_id_meta();
        let can_discover_project = project_root(&source) && source_project.is_some();
        let query = query.map(str::to_lowercase);
        let mut result = Vec::new();
        for (id, run_id, _) in candidates {
            let (target, can_send, may_include_task) = if scope.is_some() {
                let Some(grant) = scoped.get(&id) else {
                    continue;
                };
                let Ok(Some(target)) = self.storage.load_runtime_control_plane(&id).await else {
                    continue;
                };
                if grant.observation.check_session(&target).is_err()
                    || target.project_id_meta() != source_project
                    || (target.root_session_id != source.root_session_id
                        && !(can_discover_project && project_root(&target)))
                {
                    continue;
                }
                (
                    target,
                    grant.rights.contains(&HostSessionRight::SendPeer),
                    grant.rights.contains(&HostSessionRight::ReadContextView),
                )
            } else {
                let target = match self
                    .messenger
                    .load_same_tree_peer_control(caller, &id)
                    .await
                {
                    Ok(target) if target.project_id_meta() == source_project => target,
                    _ if can_discover_project => {
                        let Ok(target) =
                            self.storage.load_same_project_root_peer(caller, &id).await
                        else {
                            continue;
                        };
                        target
                    }
                    _ => continue,
                };
                (target, true, true)
            };
            if siblings_only
                && (!ordinary_worker(&target)
                    || target.parent_session_id != source.parent_session_id
                    || target.parent_created_at != source.parent_created_at)
            {
                continue;
            }
            let title = if siblings_only {
                String::new()
            } else {
                bounded_label(&target.title, 160)
            };
            let brief = (may_include_task && !siblings_only)
                .then(|| task_brief(&target))
                .flatten()
                .unwrap_or_else(|| title.clone());
            if query.as_ref().is_some_and(|query| {
                ![&id, &title, &brief]
                    .iter()
                    .any(|field| field.to_lowercase().contains(query))
            }) {
                continue;
            }
            let active = if siblings_only {
                self.active_worker(&target, &run_id).await
            } else {
                self.is_running(&target, &run_id).await
            };
            if !active {
                continue;
            }
            result.push(RunningSessionTarget {
                session_id: id,
                run_id,
                title,
                brief,
                observed_at: Utc::now(),
                can_send: can_send
                    && !target
                        .metadata
                        .contains_key(bamboo_engine::ticket_runtime::TICKET_DISPATCH_KEY),
            });
            if result.len() == limit {
                break;
            }
        }
        let current_scope = self
            .storage
            .find_host_session_scope(caller)
            .await
            .map_err(|_| authority_unavailable())?;
        if !match (scope, current_scope) {
            (Some(original), Some(current)) => original.same_installation(&current),
            (None, None) => true,
            _ => false,
        } || self.caller_session(caller).await?.project_id_meta() != source_project
        {
            return Err(authority_unavailable());
        }
        Ok(result)
    }
}

fn authority_unavailable() -> ToolError {
    ToolError::execution(
        "running_session_directory_unavailable: caller scope could not be verified",
    )
}

fn project_root(session: &Session) -> bool {
    session.has_ordinary_root_authority()
        && session.id != DEFAULT_SUPERVISOR_SESSION_ID
        && !session.metadata.contains_key(CONNECT_SESSION_ORIGIN_KEY)
}

fn bounded_label(value: &str, max_chars: usize) -> String {
    value
        .chars()
        .take(max_chars)
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn task_brief(session: &Session) -> Option<String> {
    let tasks = session.own_task_list()?;
    let task = tasks
        .items
        .iter()
        .find(|task| task.status == TaskItemStatus::InProgress)?;
    let description = task.active_form.as_deref().unwrap_or(&task.description);
    let label = bounded_label(description, 200);
    (!label.is_empty()).then_some(label)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_agent_core::tools::{with_executing_session_caller, ToolCall, ToolExecutionContext};
    use bamboo_domain::{
        session::{TaskItem, TaskList},
        HostScopeSessionObservation, HostSessionScopeBinding, HostSessionTargetScope, Message,
        SessionKind, HOST_SESSION_SCOPE_VERSION,
    };
    use serde_json::{json, Value};

    use crate::{app_state::AppState, tools::ToolSurface};

    async fn list(
        state: &AppState,
        caller: &Session,
        query: Option<&str>,
        plan_read_only: bool,
    ) -> Value {
        let call = ToolCall::function(
            "coordination-list",
            "session_coordination",
            json!({ "action": "list_running", "query": query, "limit": 1 }).to_string(),
        );
        let mut ctx = ToolExecutionContext::none(&call.id);
        ctx.session_id = Some(&caller.id);
        ctx.plan_read_only = plan_read_only;
        let surface = match caller.kind {
            SessionKind::Root => ToolSurface::Root,
            SessionKind::Child => ToolSurface::Child,
        };
        let tools = state.tools_for(surface);
        assert!(tools
            .framework_session_tool_for_exact("session_coordination")
            .is_some_and(|proof| proof.is_current()));
        let result = with_executing_session_caller(
            Some(Arc::new(SessionCallerReference::from(caller))),
            tools.execute_with_context(&call, ctx),
        )
        .await
        .unwrap();
        assert!(result.success, "{}", result.result);
        serde_json::from_str(&result.result).unwrap()
    }

    fn root(id: &str, project: &str) -> Session {
        let mut session = Session::new(id, "model");
        session.title = id.into();
        session.set_project_id_meta(project);
        session.set_last_run_status("running");
        session
    }

    #[tokio::test]
    async fn assembled_coordination_directory_lists_current_project_runs_and_respects_finite_scope()
    {
        let home = tempfile::tempdir().unwrap();
        let state = Box::pin(AppState::new_with_provider(
            home.path().into(),
            bamboo_llm::Config::default(),
            Arc::new(super::super::UnconfiguredProvider {
                message: "running directory must never call a model".into(),
            }),
        ))
        .await
        .unwrap();
        let caller = root("coordination-caller", "coordination-project");
        let mut peer = root("coordination-peer", "coordination-project");
        let mut tracked = root("tracked-project-worker", "coordination-project");
        tracked.metadata.insert(
            bamboo_engine::ticket_runtime::TICKET_DISPATCH_KEY.into(),
            "pending".into(),
        );
        let unrelated = root("unrelated-active", "different-project");
        let idle = root("stale-running-mirror", "coordination-project");
        let mut child = Session::new_child_of("coordination-child", &caller, "model", "Child");
        child.set_project_id_meta("coordination-project");
        peer.add_message(Message::user("private transcript must never be listed"));
        peer.set_task_list(TaskList::for_test(
            peer.id.clone(),
            "Migration".into(),
            vec![TaskItem {
                id: "active".into(),
                description: "Prepare the database migration".into(),
                active_form: Some("Validating the database migration".into()),
                status: TaskItemStatus::InProgress,
                ..Default::default()
            }],
        ));
        for session in [&caller, &peer, &unrelated, &idle, &child, &tracked] {
            state.storage.save_session(session).await.unwrap();
        }
        let mut registrations = Vec::new();
        for session in [&peer, &unrelated, &caller, &child, &tracked] {
            let mut runner = AgentRunner::new();
            runner.status = AgentStatus::Running;
            registrations.push(
                state
                    .session_activation_router
                    .register_session_run(session, &runner.run_id)
                    .await
                    .unwrap(),
            );
            state
                .agent_runners
                .write()
                .await
                .insert(session.id.clone(), runner);
        }

        let page = list(&state, &caller, Some("database"), false).await;
        assert_eq!(page["targets"][0]["session_id"], peer.id);
        assert_eq!(
            page["targets"][0]["brief"],
            "Validating the database migration"
        );
        assert_eq!(page["targets"][0]["can_send"], true);
        let observed = list(&state, &caller, Some(&tracked.id), false).await;
        assert_eq!(observed["targets"][0]["can_send"], false, "{observed}");
        let planned = list(&state, &caller, Some("database"), true).await;
        assert_eq!(planned["targets"][0]["session_id"], peer.id);
        assert_eq!(planned["targets"][0]["can_send"], false);
        assert!(page["targets"][0]["run_id"]
            .as_str()
            .is_some_and(|id| !id.is_empty()));
        assert!(!page.to_string().contains("private transcript"));
        for query in ["unrelated-active", "stale-running-mirror"] {
            assert_eq!(
                list(&state, &caller, Some(query), false).await["targets"],
                json!([])
            );
        }
        let same_tree = list(&state, &child, None, false).await;
        assert_eq!(same_tree["targets"][0]["session_id"], caller.id);
        assert_eq!(same_tree["targets"][0]["can_send"], true);
        assert_eq!(
            list(&state, &child, Some(&peer.id), false).await["targets"],
            json!([])
        );

        state
            .session_store
            .install_host_session_scope(
                0,
                HostSessionScopeBinding {
                    schema_version: HOST_SESSION_SCOPE_VERSION,
                    grant_id: uuid::Uuid::new_v4(),
                    revision: 1,
                    caller: HostScopeSessionObservation::capture(&caller, vec![]).unwrap(),
                    targets: [
                        (
                            peer.id.clone(),
                            HostSessionTargetScope {
                                observation: HostScopeSessionObservation::capture(&peer, vec![])
                                    .unwrap(),
                                rights: [HostSessionRight::ListMetadata].into(),
                            },
                        ),
                        (
                            tracked.id.clone(),
                            HostSessionTargetScope {
                                observation: HostScopeSessionObservation::capture(&tracked, vec![])
                                    .unwrap(),
                                rights: [
                                    HostSessionRight::ListMetadata,
                                    HostSessionRight::SendPeer,
                                ]
                                .into(),
                            },
                        ),
                    ]
                    .into(),
                    creates: Default::default(),
                },
            )
            .await
            .unwrap();
        let granted = list(&state, &caller, Some(&tracked.id), false).await;
        assert_eq!(granted["targets"][0]["can_send"], false, "{granted}");
        registrations.last_mut().unwrap().begin_finalization().await;
        let scoped = list(&state, &caller, None, false).await;
        assert_eq!(scoped["targets"][0]["session_id"], peer.id);
        assert_eq!(scoped["targets"][0]["brief"], peer.title);
        assert_eq!(scoped["targets"][0]["can_send"], false);

        registrations[0].begin_finalization().await;
        assert_eq!(
            list(&state, &caller, None, false).await["targets"],
            json!([])
        );
    }

    #[tokio::test]
    async fn active_sibling_workers_require_live_ordinary_peers_of_the_same_parent() {
        let home = tempfile::tempdir().unwrap();
        let state = Box::pin(AppState::new_with_provider(
            home.path().into(),
            bamboo_llm::Config::default(),
            Arc::new(super::super::UnconfiguredProvider {
                message: "running directory must never call a model".into(),
            }),
        ))
        .await
        .unwrap();
        let project = "coordination-tree";
        let parent = root("parent", project);
        state.storage.save_session(&parent).await.unwrap();
        let worker = |id: &str, parent: &Session| {
            let mut session = Session::new_child_of(id, parent, "model", "PRIVATE TITLE");
            session.set_project_id_meta(project);
            session.set_raw_metadata("spawned_by", "SubAgent");
            session.set_subagent_type("worker");
            session
        };
        let caller = worker("caller", &parent);
        let mut peer = worker("sibling", &parent);
        peer.advance_child_launch_generation().unwrap();
        peer.cancel_child_launch_generation();
        peer.advance_child_launch_generation().unwrap();
        let mut cancelled = worker("cancelled", &parent);
        cancelled.advance_child_launch_generation().unwrap();
        cancelled.cancel_child_launch_generation();
        let mut stale_run = worker("stale", &parent);
        stale_run.set_raw_metadata("runtime.local_task.run_id", "previous");
        stale_run.set_raw_metadata("runtime.local_task.state", "running");
        let mut explorer = worker("explorer", &parent);
        explorer.set_subagent_type("explorer");
        let descendant = worker("descendant", &peer);
        let mut registrations = Vec::new();
        for session in [
            &caller,
            &peer,
            &explorer,
            &descendant,
            &cancelled,
            &stale_run,
        ] {
            state.storage.save_session(session).await.unwrap();
            let mut runner = AgentRunner::new();
            runner.status = AgentStatus::Running;
            registrations.push(
                state
                    .session_activation_router
                    .register_session_run(session, &runner.run_id)
                    .await
                    .unwrap(),
            );
            state
                .agent_runners
                .write()
                .await
                .insert(session.id.clone(), runner);
        }
        let proof = state
            .tools_for(ToolSurface::Child)
            .framework_session_tool_for_exact("session_coordination")
            .unwrap();
        let caller = SessionCallerReference::from(&caller);
        assert_eq!(proof.active_sibling_workers(&caller).await, vec![peer.id]);
        let mut stale = caller.clone();
        stale.created_at += chrono::Duration::seconds(1);
        assert!(proof.active_sibling_workers(&stale).await.is_empty());
        assert!(proof
            .active_sibling_workers(&SessionCallerReference::from(&explorer))
            .await
            .is_empty());
        registrations[1].begin_finalization().await;
        assert!(proof.active_sibling_workers(&caller).await.is_empty());
    }

    #[tokio::test]
    async fn running_directory_finds_live_child_beyond_historical_peer_page() {
        use bamboo_engine::session_messaging::MAX_PEER_TARGETS;

        let home = tempfile::tempdir().unwrap();
        let state = Box::pin(AppState::new_with_provider(
            home.path().into(),
            bamboo_llm::Config::default(),
            Arc::new(super::super::UnconfiguredProvider {
                message: "running directory must never call a model".into(),
            }),
        ))
        .await
        .unwrap();
        let project = "large-coordination-tree";
        let caller = root("large-tree-parent", project);
        state.storage.save_session(&caller).await.unwrap();
        for index in 0..MAX_PEER_TARGETS {
            let mut idle = Session::new_child_of(
                format!("large-tree-child-{index:03}"),
                &caller,
                "model",
                "Idle child",
            );
            idle.set_project_id_meta(project);
            state.storage.save_session(&idle).await.unwrap();
        }
        let mut live =
            Session::new_child_of("large-tree-child-live", &caller, "model", "Running child");
        live.set_project_id_meta(project);
        state.storage.save_session(&live).await.unwrap();
        let historical = state
            .session_messenger
            .list_peer_targets(&caller.id)
            .await
            .unwrap();
        assert!(historical.truncated);
        assert_eq!(historical.targets.len(), MAX_PEER_TARGETS);
        assert!(historical
            .targets
            .iter()
            .all(|peer| peer.session_id != live.id));

        let mut runner = AgentRunner::new();
        runner.status = AgentStatus::Running;
        let run_id = runner.run_id.clone();
        let _registration = state
            .session_activation_router
            .register_session_run(&live, &run_id)
            .await
            .unwrap();
        state
            .agent_runners
            .write()
            .await
            .insert(live.id.clone(), runner);

        let page = list(&state, &caller, Some(&live.id), false).await;
        let targets = page["targets"].as_array().unwrap();
        assert_eq!(targets.len(), 1);
        assert_eq!(targets[0]["session_id"], live.id);
        assert_eq!(targets[0]["run_id"], run_id);
        assert_eq!(targets[0]["can_send"], true);
    }
}

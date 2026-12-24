use super::*;
use crate::project_context::{
    ProjectContextError, ProjectContextSource, ProjectDescriptor, ProjectPromptDescriptions,
};
use crate::runtime::runner::{
    prompt_context::refresh_external_memory_context,
    tool_execution::per_call::PortableToolExecution,
};
use async_trait::async_trait;
use bamboo_agent_core::{
    storage::Storage,
    tools::{ToolCall, ToolSchema},
    Message, ToolError, ToolResult,
};
use bamboo_domain::{ProjectResourceSummary, ProjectSidebarSection, SessionKind};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct Sessions(Mutex<HashMap<String, Session>>);

#[async_trait]
impl Storage for Sessions {
    async fn save_session(&self, session: &Session) -> std::io::Result<()> {
        self.0
            .lock()
            .unwrap()
            .insert(session.id.clone(), session.clone());
        Ok(())
    }
    async fn load_session(&self, id: &str) -> std::io::Result<Option<Session>> {
        Ok(self.0.lock().unwrap().get(id).cloned())
    }
    async fn delete_session(&self, id: &str) -> std::io::Result<bool> {
        Ok(self.0.lock().unwrap().remove(id).is_some())
    }
}

struct Source(PathBuf, Mutex<Option<&'static str>>);

#[async_trait]
impl ProjectContextSource for Source {
    async fn find_project(
        &self,
        id: &ProjectId,
    ) -> Result<Option<ProjectDescriptor>, ProjectContextError> {
        Ok(Some(ProjectDescriptor {
            id: id.clone(),
            name: "Sample".into(),
            home: self.0.join("home"),
            project_path: Some(self.0.clone()),
            workspace_bindings: vec![],
            resources: ProjectResourceSummary {
                project_id: id.clone(),
                resource_revision: 1,
                resources: vec![],
            },
        }))
    }
    async fn find_session_project(
        &self,
        id: &ProjectId,
        session: &Session,
    ) -> Result<Option<(ProjectDescriptor, ProjectPromptDescriptions)>, ProjectContextError> {
        let section = self
            .1
            .lock()
            .unwrap()
            .filter(|_| session.kind == SessionKind::Root)
            .map(|id| ProjectSidebarSection {
                id: id.to_string(),
                name: "Section".into(),
                description: None,
            });
        Ok(self.find_project(id).await?.map(|descriptor| {
            (
                descriptor,
                ProjectPromptDescriptions {
                    project: None,
                    section,
                },
            )
        }))
    }
}

struct Owner(bool);

#[async_trait]
impl ToolExecutor for Owner {
    async fn execute(&self, _: &ToolCall) -> Result<ToolResult, ToolError> {
        unreachable!()
    }
    fn list_tools(&self) -> Vec<ToolSchema> {
        vec![]
    }
    fn exact_tool_owner(&self, name: &str) -> Option<&dyn ToolExecutor> {
        // Mirror the server's memory overlay and use the real native registry
        // for shell provenance. A same-name replacement has no such proof.
        if name == "memory" || !self.0 {
            return Some(self);
        }
        static NATIVE: std::sync::OnceLock<bamboo_tools::BuiltinToolExecutor> =
            std::sync::OnceLock::new();
        NATIVE
            .get_or_init(bamboo_tools::BuiltinToolExecutor::new)
            .exact_tool_owner(name)
    }
}

fn reply(name: &str, input: Value, result: Value) -> ToolExecutionOutcome {
    ToolExecutionOutcome {
        portable_tool: Some(PortableToolExecution::with_input_fixture(name, input)),
        output_cap: Some(None),
        permission_replay_origin: None,
        result: Ok(ToolResult::text(true, result.to_string())),
        needs_human: None,
        post_tool_hook_eligible: true,
        managed_running_violation: false,
        rejected_before_dispatch: false,
        tool_duration: std::time::Duration::ZERO,
    }
}

impl Learning {
    // Simulate the approved native start separately from the terminal
    // receipt. Production supplies this observer only inside ExecCommandTool.
    async fn simulate(
        &mut self,
        session: &Session,
        config: &AgentLoopConfig,
        tools: &dyn ToolExecutor,
        plan: bool,
        outcome: &ToolExecutionOutcome,
    ) {
        use bamboo_tools::tools::exec_command::StartObserver;
        let tool = outcome.portable_tool.as_ref().unwrap();
        let start = Start::prepare(
            Some(session),
            config,
            tools,
            plan,
            tool.execution_name(),
            tool.input(),
            "call",
        );
        let mut attempt = None;
        if let Some(start) = start {
            let mut ctx = bamboo_agent_core::ToolCtx::none("call");
            ctx.session_id = Some(Arc::from(session.id.as_str()));
            ctx.executing_caller = Some(Arc::new(SessionCallerReference::from(session)));
            let invocation = capture_native_shell(
                &session.id,
                tool.execution_name(),
                tool.input(),
                tools,
                None,
            )
            .map(|receipt| receipt.invocation);
            if let Some(ShellInvocation::Start {
                directory: Some(cwd),
            }) = invocation
            {
                start
                    .before_spawn(
                        &ctx,
                        tool.input()["cmd"].as_str().unwrap(),
                        std::path::Path::new(&cwd),
                    )
                    .await;
                attempt = start.attempt.get().cloned();
            }
        }
        self.finish(session, config, tools, plan, outcome, attempt)
            .await;
    }
}

fn exit(code: i32) -> Value {
    json!({"status":"completed","output":"confidential transcript","exit_code":code})
}

/// Seed independently of the native learning observer. The pinned legacy
/// plugin can expose existing lessons but must not accept new runner evidence.
pub(in crate::runtime::runner) async fn seed(
    store: &MemoryStore,
    scope: MemoryScope,
    experience: Experience,
    outcome: Feedback,
) -> String {
    if store.supports_guarded_feedback().await.unwrap() {
        let proposal = store
            .reflect_guarded(scope, "seed", experience)
            .await
            .unwrap();
        let id = proposal.reflection.id;
        store
            .record_feedback_guarded(scope, &id, &proposal.generation, "decision", outcome)
            .await
            .unwrap();
        id
    } else {
        let id = store.reflect(scope, "seed", experience).await.unwrap().id;
        store
            .record_feedback(scope, &id, "decision", outcome)
            .await
            .unwrap();
        id
    }
}

pub(in crate::runtime::runner) struct Fixture {
    _tmp: tempfile::TempDir,
    source: Arc<Source>,
    pub(in crate::runtime::runner) config: AgentLoopConfig,
    pub(in crate::runtime::runner) store: MemoryStore,
    pub(in crate::runtime::runner) project: ProjectId,
}

impl Fixture {
    pub(in crate::runtime::runner) fn new(section: Option<&'static str>) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let source = Arc::new(Source(
            tmp.path().canonicalize().unwrap(),
            Mutex::new(section),
        ));
        let home = std::env::var_os("BAMBOO_B3_SIGNED_HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| tmp.path().join("host"));
        let store =
            MemoryStore::new(tmp.path().join("jiandu")).with_plugin_home(home, Default::default());
        let config = AgentLoopConfig {
            storage: Some(Arc::new(Sessions::default())),
            project_context_resolver: Some(Arc::new(ProjectContextResolver::new(source.clone()))),
            project_dream_store: Some(store.clone()),
            ..Default::default()
        };
        Self {
            _tmp: tmp,
            source,
            config,
            store,
            project: ProjectId::parse("amber").unwrap(),
        }
    }
    pub(in crate::runtime::runner) async fn root(&self) -> Session {
        let mut session = Session::new(uuid::Uuid::new_v4().to_string(), "test");
        session.set_project_id_meta(self.project.to_string());
        session.set_workspace_path_meta(self.source.0.to_string_lossy().into_owned());
        session.add_message(Message::user("请运行测试"));
        bamboo_agent_core::workspace_state::publish_resolved_workspace(
            &session.id,
            self.source.0.clone(),
        );
        self.config
            .storage
            .as_ref()
            .unwrap()
            .save_session(&session)
            .await
            .unwrap();
        session
    }
    pub(in crate::runtime::runner) async fn prompt(&self, session: &mut Session) -> String {
        refresh_external_memory_context(
            session,
            Default::default(),
            self.config.project_context_resolver.as_deref(),
            None,
            Some(&self.store),
            self.config.storage.as_deref(),
        )
        .await;
        session.lesson_context.clone().unwrap_or_default()
    }
}

#[tokio::test]
async fn independent_successes_promote_and_nonzero_exit_suspends() {
    let f = Fixture::new(None);
    let mut first = f.root().await;
    let mut second = f.root().await;
    let mut unrelated = procedure(CHECKS[0]);
    unrelated.content = "unverified model claim".into();
    let scoped = f.store.for_project(&f.project);
    scoped
        .reflect(MemoryScope::Project, "seed", unrelated.clone())
        .await
        .unwrap();
    let mut learning = Learning::default();
    let success = reply("exec_command", json!({"cmd":"cargo test"}), exit(0));
    for _ in 0..3 {
        learning
            .simulate(&first, &f.config, &Owner(true), false, &success)
            .await;
    }
    assert!(f.prompt(&mut first).await.is_empty());
    learning
        .simulate(&second, &f.config, &Owner(true), false, &success)
        .await;
    let text = f.prompt(&mut second).await;
    if !scoped.supports_guarded_feedback().await.unwrap() {
        assert!(text.is_empty(), "legacy learning needs guarded feedback");
        assert_eq!(
            scoped
                .reflect(MemoryScope::Project, "seed", procedure(CHECKS[0]))
                .await
                .unwrap()
                .successes,
            0
        );
        return;
    }
    assert!(text.contains("cargo test") && !text.contains("confidential"));
    assert!(!text.contains("unverified model claim"));
    assert_eq!(
        scoped
            .reflect(MemoryScope::Project, "seed", unrelated)
            .await
            .unwrap()
            .successes,
        0
    );
    assert!(!serde_json::to_string(&second)
        .unwrap()
        .contains("cargo test"));
    let failure = reply("exec_command", json!({"cmd":"cargo test"}), exit(101));
    learning
        .simulate(&second, &f.config, &Owner(true), false, &failure)
        .await;
    assert!(f.prompt(&mut first).await.is_empty());
    learning
        .simulate(&second, &f.config, &Owner(true), false, &success)
        .await;
    assert!(f.prompt(&mut first).await.is_empty());
}

#[tokio::test]
async fn explicit_project_root_counts_but_a_subdirectory_cannot_change_guidance() {
    let f = Fixture::new(None);
    // Warm the authenticated connection separately from the bounded observer.
    f.store.supports_guarded_feedback().await.unwrap();
    let mut first = f.root().await;
    let second = f.root().await;
    let mut learning = Learning::default();
    let subdir = f.source.0.join("nested");
    std::fs::create_dir(&subdir).unwrap();
    let check = |path: &std::path::Path, code| {
        reply(
            "exec_command",
            json!({"cmd":"cargo test","workdir":path}),
            exit(code),
        )
    };
    for session in [&first, &second] {
        learning
            .simulate(
                session,
                &f.config,
                &Owner(true),
                false,
                &check(&f.source.0, 0),
            )
            .await;
    }
    let guarded = f.store.supports_guarded_feedback().await.unwrap();
    if !guarded {
        assert!(f.prompt(&mut first).await.is_empty());
        seed(
            &f.store.for_project(&f.project),
            MemoryScope::Project,
            procedure(CHECKS[0]),
            Feedback::Confirmed,
        )
        .await;
    }
    assert!(f.prompt(&mut first).await.contains("cargo test"));
    learning
        .simulate(&second, &f.config, &Owner(true), false, &check(&subdir, 1))
        .await;
    assert!(f.prompt(&mut first).await.contains("cargo test"));
    learning
        .simulate(
            &second,
            &f.config,
            &Owner(true),
            false,
            &check(&f.source.0, 1),
        )
        .await;
    assert_eq!(f.prompt(&mut first).await.is_empty(), guarded);
}

#[tokio::test]
async fn only_native_terminal_receipts_in_the_authorized_workspace_count() {
    let f = Fixture::new(None);
    // Test both a missing workdir (no native invocation) and a real but
    // different workdir (the start observer must reject the binding).
    std::fs::create_dir(f.source.0.join("other")).unwrap();
    let first = f.root().await;
    let mut second = f.root().await;
    let mut learning = Learning::default();
    let success = reply("exec_command", json!({"cmd":"cargo test"}), exit(0));
    learning
        .simulate(&first, &f.config, &Owner(true), false, &success)
        .await;
    learning
        .simulate(&second, &f.config, &Owner(false), false, &success)
        .await;
    learning
        .simulate(&second, &f.config, &Owner(true), true, &success)
        .await;
    for input in [
        json!({"cmd":"cargo test && echo secret"}),
        json!({"cmd":"cargo test","interactive":true}),
        json!({"cmd":"cargo test","workdir":"missing"}),
        json!({"cmd":"cargo test","workdir":"other"}),
    ] {
        learning
            .simulate(
                &second,
                &f.config,
                &Owner(true),
                false,
                &reply("exec_command", input, exit(0)),
            )
            .await;
    }
    for result in [
        json!({"status":"running","exit_code":0}),
        json!({"status":"completed","exit_code":0,"error":"timeout"}),
        json!({"output":"passed"}),
    ] {
        learning
            .simulate(
                &second,
                &f.config,
                &Owner(true),
                false,
                &reply("exec_command", json!({"cmd":"cargo test"}), result),
            )
            .await;
    }
    bamboo_agent_core::workspace_state::publish_resolved_workspace(
        &second.id,
        f.source.0.join("other"),
    );
    learning
        .simulate(&second, &f.config, &Owner(true), false, &success)
        .await;
    assert!(f.prompt(&mut second).await.is_empty());
}

#[tokio::test]
async fn polls_and_child_recall_follow_live_section_and_root_lifetime() {
    let f = Fixture::new(Some("docs"));
    // Warm the authenticated connection separately from the bounded observer.
    f.store.supports_guarded_feedback().await.unwrap();
    let mut first = f.root().await;
    let mut second = f.root().await;
    let mut learning = Learning::default();
    let start = reply(
        "exec_command",
        json!({"cmd":"cargo test"}),
        json!({"status":"running","session_id":"abc"}),
    );
    let poll = reply(
        "write_stdin",
        json!({"session_id":"abc","chars":""}),
        exit(0),
    );
    let direct = reply("exec_command", json!({"cmd":"cargo test"}), exit(0));
    learning
        .simulate(&first, &f.config, &Owner(true), false, &direct)
        .await;
    learning
        .simulate(&second, &f.config, &Owner(true), false, &start)
        .await;
    *f.source.1.lock().unwrap() = Some("other");
    learning
        .simulate(&second, &f.config, &Owner(true), false, &poll)
        .await;
    *f.source.1.lock().unwrap() = Some("docs");
    learning
        .simulate(&second, &f.config, &Owner(true), false, &poll)
        .await;
    assert!(f.prompt(&mut first).await.is_empty());
    learning
        .simulate(&second, &f.config, &Owner(true), false, &start)
        .await;
    assert!(f.prompt(&mut first).await.is_empty());
    learning
        .simulate(&second, &f.config, &Owner(true), false, &poll)
        .await;
    if !f.store.supports_guarded_feedback().await.unwrap() {
        assert!(f.prompt(&mut first).await.is_empty());
        seed(
            &f.store
                .for_section(&f.project, &SectionId::parse("docs").unwrap()),
            MemoryScope::Section,
            procedure(CHECKS[0]),
            Feedback::Confirmed,
        )
        .await;
    }
    assert!(f.prompt(&mut first).await.contains("cargo test"));
    let mut child = Session::new_child_of("child", &first, "test", "task");
    child.set_project_id_meta(f.project.to_string());
    child.add_message(Message::user("运行测试"));
    let storage = f.config.storage.as_ref().unwrap();
    storage.save_session(&child).await.unwrap();
    assert!(f.prompt(&mut child).await.contains("cargo test"));
    *f.source.1.lock().unwrap() = Some("other");
    second.metadata.insert("section_id".into(), "docs".into());
    assert!(f.prompt(&mut second).await.is_empty());
    assert!(f.prompt(&mut child).await.is_empty());
    *f.source.1.lock().unwrap() = Some("docs");
    first.created_at += chrono::Duration::seconds(1);
    storage.save_session(&first).await.unwrap();
    assert!(f.prompt(&mut child).await.is_empty());
    assert!(f.prompt(&mut second).await.contains("cargo test"));
}

#[tokio::test]
async fn narrower_matches_win_and_removed_grants_never_reuse_previous_context() {
    let f = Fixture::new(Some("docs"));
    let mut root = f.root().await;
    let section = SectionId::parse("docs").unwrap();
    for (store, scope, cmd) in [
        (f.store.clone(), MemoryScope::Global, "pytest"),
        (
            f.store.for_project(&f.project),
            MemoryScope::Project,
            "npm test",
        ),
        (
            f.store.for_section(&f.project, &section),
            MemoryScope::Section,
            "cargo test",
        ),
    ] {
        let check = CHECKS.iter().copied().find(|check| check.0 == cmd).unwrap();
        seed(&store, scope, procedure(check), Feedback::Confirmed).await;
    }
    let text = f.prompt(&mut root).await;
    assert!(text.contains("cargo test") && !text.contains("npm test") && !text.contains("pytest"));
    *f.source.1.lock().unwrap() = None;
    let text = f.prompt(&mut root).await;
    assert!(text.contains("npm test") && !text.contains("cargo test") && !text.contains("pytest"));
    root.set_project_id_meta("unrelated");
    let text = f.prompt(&mut root).await;
    assert!(text.contains("pytest") && !text.contains("npm test") && !text.contains("cargo test"));
}

impl Fixture {
    async fn learn_check(&self, command: &str) {
        if !self.store.supports_guarded_feedback().await.unwrap() {
            let check = CHECKS
                .iter()
                .copied()
                .find(|check| check.0 == command)
                .unwrap();
            seed(
                &self.store.for_project(&self.project),
                MemoryScope::Project,
                procedure(check),
                Feedback::Confirmed,
            )
            .await;
            return;
        }
        let success = reply("exec_command", json!({"cmd":command}), exit(0));
        for _ in 0..2 {
            let session = self.root().await;
            Learning::default()
                .simulate(&session, &self.config, &Owner(true), false, &success)
                .await;
        }
    }

    async fn prompt_for(&self, query: &str) -> String {
        let mut session = self.root().await;
        session.add_message(Message::user(query));
        self.prompt(&mut session).await
    }
}

#[tokio::test]
async fn project_check_lessons_follow_the_requested_task_in_a_new_session() {
    let f = Fixture::new(None);
    for cmd in ["cargo test", "cargo fmt --check"] {
        f.learn_check(cmd).await;
    }
    let mut missed = Vec::new();
    for (query, expected) in [
        ("帮我跑一下测试", "cargo test"),
        ("run the Rust tests", "cargo test"),
        ("看看改完有没有回归", "cargo test"),
        ("verify rustfmt compliance", "cargo fmt --check"),
        ("检查一下代码排版", "cargo fmt --check"),
        ("给我生成测试数据", ""),
        ("design an A/B test for pricing", ""),
        ("What is the date format?", ""),
        ("不要跑测试", ""),
        ("do not run cargo test", ""),
    ] {
        let prompt = f.prompt_for(query).await;
        if (expected.is_empty() && !prompt.is_empty())
            || (!expected.is_empty() && (!prompt.contains(expected) || prompt.lines().count() != 1))
        {
            missed.push(query);
        }
    }
    assert!(missed.is_empty(), "mismatches: {missed:?}");
}

#[tokio::test]
async fn paraphrased_checks_respect_corrections_and_never_import_other_search_hits() {
    let f = Fixture::new(None);
    f.learn_check("cargo test").await;
    let store = f.store.for_project(&f.project);
    seed(
        &store,
        MemoryScope::Project,
        Experience {
            kind: LearningKind::Procedure,
            title: "Test planning".into(),
            content: "Record the experiment design".into(),
            triggers: vec!["cargo test".into()],
        },
        Feedback::Confirmed,
    )
    .await;
    let query = "看看改完有没有回归";
    let mut session = f.root().await;
    session.add_message(Message::user(query));
    let prompt = f.prompt(&mut session).await;
    assert!(prompt.contains("cargo test"));
    assert!(!prompt.contains("experiment design"));
    session.set_project_id_meta("other");
    assert!(f.prompt(&mut session).await.is_empty());

    if store.supports_guarded_feedback().await.unwrap() {
        let prior = store
            .reflect_guarded(MemoryScope::Project, "seed", procedure(CHECKS[0]))
            .await
            .unwrap();
        store
            .record_feedback_guarded(
                MemoryScope::Project,
                &prior.reflection.id,
                &prior.generation,
                "correction",
                Feedback::Corrected,
            )
            .await
            .unwrap();
    } else {
        let prior = store
            .reflect(MemoryScope::Project, "seed", procedure(CHECKS[0]))
            .await
            .unwrap();
        store
            .record_feedback(
                MemoryScope::Project,
                &prior.id,
                "correction",
                Feedback::Corrected,
            )
            .await
            .unwrap();
    }
    assert!(f.prompt_for(query).await.is_empty());
    let discussion = f.prompt_for("explain cargo test").await;
    assert!(discussion.contains("experiment design"));
    assert!(!discussion.contains("Validation command"));
}

#[tokio::test]
async fn held_out_project_checks_keep_commands_and_discussion_separate() {
    let f = Fixture::new(None);
    for cmd in [
        "cargo test",
        "npm test",
        "pnpm test",
        "cargo fmt --check",
        "cargo check",
    ] {
        f.learn_check(cmd).await;
    }
    for (query, expected) in [
        ("Please run the pnpm test suite", "pnpm test"),
        ("用 npm 跑一下单元测试", "npm test"),
        ("Check for regressions in Rust", "cargo test"),
        ("确认一下代码格式是否符合规范", "cargo fmt --check"),
        ("cargo check", "cargo check"),
        ("What does cargo test do?", ""),
        ("Create a test dataset for the new importer", ""),
        ("Skip tests this time", ""),
        ("解释一下测试的含义", ""),
        ("Run the Python tests", ""),
        ("format this timestamp", ""),
    ] {
        let prompt = f.prompt_for(query).await;
        if expected.is_empty() {
            assert!(prompt.is_empty(), "{query}");
        } else {
            assert_eq!(prompt.lines().count(), 1, "{query}");
            assert!(prompt.contains(&format!("`{expected}`")), "{query}");
        }
    }
}

#[tokio::test]
async fn partial_hits_recall_only_the_remaining_project_checks() {
    let f = Fixture::new(None);
    f.learn_check("cargo test").await;
    f.learn_check("cargo fmt --check").await;
    let both = f
        .prompt_for("run cargo test and verify rustfmt compliance")
        .await;
    assert_eq!(both.matches("cargo test").count(), 1);
    assert_eq!(both.matches("cargo fmt --check").count(), 1);
    let tests = f.prompt_for("Run Rust tests without modifying files").await;
    assert!(tests.contains("cargo test"));
    let format = f
        .prompt_for("Don't run tests, but verify rustfmt compliance")
        .await;
    assert!(format.contains("cargo fmt --check"));
    assert!(!format.contains("cargo test"));
    assert!(f.prompt_for("run yarn test").await.is_empty());
}

#[tokio::test]
async fn native_pending_check_never_borrows_a_reconfirmed_generation() {
    let f = Fixture::new(None);
    let session = f.root().await;
    let store = f.store.for_project(&f.project);
    let scope = MemoryScope::Project;
    let id = seed(&store, scope, procedure(CHECKS[0]), Feedback::Confirmed).await;
    let mut learning = Learning::default();
    let pending = reply(
        "exec_command",
        json!({"cmd":"cargo test"}),
        json!({"status":"running","session_id":"slow"}),
    );
    // Even a plausible terminal result from the exact tool owner cannot
    // replace the missing authorization-time observation.
    learning
        .observe(&session, &f.config, &Owner(true), false, &pending)
        .await;
    assert!(learning.pending.is_empty());
    learning
        .simulate(&session, &f.config, &Owner(true), false, &pending)
        .await;
    if !store.supports_guarded_feedback().await.unwrap() {
        assert!(learning.pending.is_empty());
        return;
    }
    let started = learning.pending.get("slow").unwrap();
    let withdrawn = store
        .record_feedback_guarded(
            scope,
            &id,
            &started.generation,
            "withdraw",
            Feedback::Corrected,
        )
        .await
        .unwrap();
    let current = store.read_lesson(scope, &id).await.unwrap();
    assert_eq!(withdrawn.generation, current.generation);
    let restored = store
        .record_feedback_guarded(
            scope,
            &id,
            &current.generation,
            "restore",
            Feedback::Confirmed,
        )
        .await
        .unwrap();
    assert_ne!(restored.generation, started.generation);
    let failed = reply(
        "write_stdin",
        json!({"session_id":"slow","chars":""}),
        exit(101),
    );
    learning
        .observe(&session, &f.config, &Owner(true), false, &failed)
        .await;
    assert!(learning.pending.is_empty());
    let after = store.read_lesson(scope, &id).await.unwrap();
    assert_eq!(after.generation, restored.generation);
    assert_eq!(after.reflection.failures, restored.reflection.failures);
    assert_eq!(
        store
            .recall_lessons(scope, "cargo test")
            .await
            .unwrap()
            .len(),
        1
    );
}
#[cfg(test)]
mod repair_flow;

//! Observe bounded native red/green runs. A case is a lead for
//! later analysis, never a vote for a lesson. No command is run by this code.
use super::*;
use bamboo_domain::storage::{DerivedSessionScope, RepairCase, RepairRunner, TestAttempt};
use bamboo_tools::tools::exec_command::StartObserver;
use sha2::{Digest, Sha256};
use std::sync::{Arc, OnceLock};
use std::{collections::BTreeMap, io::Read, path::Path};

mod native;
type Hash = [u8; 32];

mod writer;
pub(in crate::runtime::runner) use writer::with_repair_writer;

fn hash(bytes: impl AsRef<[u8]>) -> Hash {
    Sha256::digest(bytes).into()
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Snapshot {
    tests: Hash,
    source: BTreeMap<Hash, Hash>,
}

fn fingerprint(files: &BTreeMap<Hash, Hash>) -> Hash {
    let mut digest = Sha256::new();
    for (key, value) in files {
        digest.update(key);
        digest.update(value);
    }
    digest.finalize().into()
}

impl Snapshot {
    fn changes_to(&self, next: &Self) -> Option<u16> {
        let removed_or_modified = self
            .source
            .iter()
            .filter(|(key, value)| next.source.get(*key) != Some(*value))
            .count();
        let added = next
            .source
            .keys()
            .filter(|key| !self.source.contains_key(*key))
            .count();
        u16::try_from(removed_or_modified + added).ok()
    }
}

fn source_name(name: &str, suffix: &str) -> bool {
    name.strip_suffix(suffix).is_some_and(|stem| {
        !stem.is_empty()
            && !stem.starts_with('_')
            && stem
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            && !stem.split(['_', '-']).any(|part| {
                matches!(
                    part,
                    "test" | "tests" | "spec" | "fixture" | "fixtures" | "expected" | "golden"
                )
            })
    })
}

// Keep mixed source/test modules out of these deliberately narrow adapters.
// Only an integration target or a separate Node test file may define tests.
fn plain_source(bytes: &[u8], runner: RepairRunner) -> bool {
    if runner == RepairRunner::Go {
        return true;
    }
    std::str::from_utf8(bytes).is_ok_and(|text| {
        !text
            .split(|c: char| !c.is_alphanumeric() && c != '_')
            .any(|word| {
                matches!(
                    word,
                    "test" | "tests" | "describe" | "it" | "assert" | "assert_eq" | "assert_ne"
                )
            })
    })
}

// Refuse large trees, links, special files and incomplete reads. Frame
// file names and contents independently to avoid ambiguity.
async fn snapshot(root: &Path, runner: RepairRunner) -> Option<Snapshot> {
    let root = root.to_owned();
    tokio::task::spawn_blocking(move || {
        let dir = cap_std::fs::Dir::open_ambient_dir(root, cap_std::ambient_authority()).ok()?;
        let mut tests = BTreeMap::new();
        let mut source = BTreeMap::new();
        let mut has_test = false;
        let mut remaining = 2 * 1024 * 1024u64;
        let mut files = Vec::new();
        for (index, entry) in dir.entries().ok()?.enumerate() {
            if index >= 512 {
                return None;
            }
            let name = entry.ok()?.file_name().into_string().ok()?;
            let meta = dir.symlink_metadata(&name).ok()?;
            if meta.is_dir() {
                match (runner, name.as_str()) {
                    (_, ".git") | (RepairRunner::Rust, "target") => continue,
                    (RepairRunner::Rust, "src" | "tests") => {
                        for child in dir.open_dir(&name).ok()?.entries().ok()? {
                            if files.len() >= usize::from(RepairCase::SNAPSHOT_FILE_LIMIT) {
                                return None;
                            }
                            files.push(format!(
                                "{name}/{}",
                                child.ok()?.file_name().into_string().ok()?
                            ));
                        }
                        continue;
                    }
                    _ => return None,
                }
            }
            files.push(name);
        }
        if runner == RepairRunner::Rust
            && !["Cargo.toml", "Cargo.lock", "src/lib.rs"]
                .iter()
                .all(|required| files.iter().any(|f| f == required))
        {
            return None;
        }
        for name in files {
            // A single integration target or Node test file keeps test helpers,
            // fixtures, and manifests out of the set of editable sources.
            let (test, manifest) = match (runner, name.as_str()) {
                (RepairRunner::Go, "go.mod" | "go.sum")
                | (RepairRunner::Rust, "Cargo.toml" | "Cargo.lock")
                | (RepairRunner::Typescript, "package.json" | "tsconfig.json") => (false, true),
                (RepairRunner::Go, n) if n.ends_with(".go") && !n.starts_with(['.', '_']) => {
                    (n.ends_with("_test.go"), false)
                }
                (RepairRunner::Rust, "tests/regression.rs")
                | (RepairRunner::Typescript, "regression.test.ts") => (true, false),
                (RepairRunner::Rust, "src/lib.rs") => (false, false),
                (RepairRunner::Typescript, n) if source_name(n, ".ts") => (false, false),
                _ => return None,
            };
            if tests.len() + source.len() >= usize::from(RepairCase::SNAPSHOT_FILE_LIMIT)
                || !dir.symlink_metadata(&name).ok()?.is_file()
            {
                return None;
            }
            let mut bytes = Vec::new();
            dir.open(&name)
                .ok()?
                .take(remaining + 1)
                .read_to_end(&mut bytes)
                .ok()?;
            remaining = remaining.checked_sub(bytes.len() as u64)?;
            if !test && !manifest && !plain_source(&bytes, runner) {
                return None;
            }
            if name == "Cargo.toml" && std::str::from_utf8(&bytes).ok()?.contains("[[") {
                // No custom test targets pointing at mutable sources.
                return None;
            }
            has_test |= test;
            let group = if test || manifest {
                &mut tests
            } else {
                &mut source
            };
            group.insert(hash(name), hash(bytes));
        }
        // A second source could be a mutable oracle imported by the test.
        if runner != RepairRunner::Go && source.len() != 1 {
            return None;
        }
        (has_test && !source.is_empty()).then(|| Snapshot {
            tests: fingerprint(&tests),
            source,
        })
    })
    .await
    .ok()?
}

#[derive(Debug, Clone)]
struct Suite {
    package: Hash,
    results: BTreeMap<Hash, bool>,
    failure: Option<Hash>,
}

impl Suite {
    fn identity(&self) -> Hash {
        let mut digest = Sha256::new();
        digest.update(self.package);
        for name in self.results.keys() {
            digest.update(name);
        }
        digest.finalize().into()
    }

    fn repaired_by(&self, next: &Self, before: &Snapshot, after: &Snapshot) -> bool {
        self.failure.is_some()
            && next.failure.is_none()
            && self.package == next.package
            && self.results.keys().eq(next.results.keys())
            && before.tests == after.tests
            && before.source != after.source
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Event {
    package: String,
    action: String,
    test: Option<String>,
}

fn suite(output: &str, exit_code: i32, runner: RepairRunner) -> Option<Suite> {
    if output.len() > 128 * 1024 {
        return None;
    }
    if runner != RepairRunner::Go {
        return native::parse(output, exit_code, runner);
    }
    let mut package = None;
    let mut results = BTreeMap::new();
    let mut failure = None;
    let mut running = None;
    let mut complete = false;
    for (i, line) in output.lines().enumerate() {
        let event: Event = serde_json::from_str(line).ok()?;
        let identity = hash(&event.package);
        if complete || event.package.is_empty() || *package.get_or_insert(identity) != identity {
            return None;
        }
        let test = event.test.as_deref();
        match (event.action.as_str(), test) {
            ("start", None) if i == 0 => {}
            ("output", _) => {}
            ("run", Some(name))
                if running.is_none() && name.starts_with("Test") && !name.contains('/') =>
            {
                running = Some(hash(name))
            }
            (status @ ("pass" | "fail"), Some(name)) if running.take() == Some(hash(name)) => {
                let id = hash(name);
                if results.insert(id, status == "pass").is_some() {
                    return None;
                }
                if status == "fail" && failure.replace(id).is_some() {
                    return None;
                }
            }
            (status @ ("pass" | "fail"), None)
                if running.is_none() && (status == "fail") == failure.is_some() =>
            {
                complete = true
            }
            _ => return None,
        }
    }
    if !complete || results.len() < 2 || exit_code != i32::from(failure.is_some()) {
        return None;
    }
    Some(Suite {
        package: package?,
        results,
        failure,
    })
}

#[derive(Clone, Debug)]
pub(super) struct Failure {
    attempt: Arc<Attempt>,
    suite: Suite,
}

#[derive(Clone, Debug)]
pub(in crate::runtime::runner::tool_execution) struct Attempt {
    runner: RepairRunner,
    binding: Binding,
    task: Hash,
    authorized: OnceLock<Snapshot>,
    caller: SessionCallerReference,
    call: Hash,
}

#[async_trait::async_trait]
impl StartObserver for Attempt {
    async fn before_spawn(
        &self,
        ctx: &bamboo_agent_core::ToolCtx,
        command: &str,
        directory: &Path,
    ) {
        if command == self.runner.command()
            && !ctx.plan_read_only
            && ctx.session_id() == Some(self.caller.session_id.as_str())
            && ctx.executing_caller.as_deref() == Some(&self.caller)
            && hash(ctx.tool_call_id.as_bytes()) == self.call
            && directory == self.binding.workspace
        {
            if let Ok(Some(snapshot)) = tokio::time::timeout(
                std::time::Duration::from_millis(150),
                snapshot(directory, self.runner),
            )
            .await
            {
                let _ = self.authorized.set(snapshot);
            }
        }
    }
}

fn task(session: &Session) -> Option<Hash> {
    let input = session
        .messages
        .iter()
        .rev()
        .find(|m| bamboo_domain::is_new_user_request(m))?;
    Some(hash(&input.id))
}

impl Learning {
    pub(in crate::runtime::runner::tool_execution) async fn begin_repair(
        session: &Session,
        config: &AgentLoopConfig,
        tools: &dyn ToolExecutor,
        call: &bamboo_agent_core::tools::ToolCall,
    ) -> Option<Arc<Attempt>> {
        if call.function.name != "exec_command"
            || config.project_dream_store.is_none()
            || !session.allows_model_tool_execution("memory")
            || tools.exact_tool_owner("memory").is_none()
        {
            return None;
        }
        let runner =
            RepairRunner::from_input(&serde_json::from_str(&call.function.arguments).ok()?)?;
        let binding = Binding::current(session, config).await?;
        let task = task(session)?;
        Some(Arc::new(Attempt {
            runner,
            binding,
            task,
            authorized: OnceLock::new(),
            caller: SessionCallerReference::from(session),
            call: hash(&call.id),
        }))
    }

    pub(in crate::runtime::runner::tool_execution) async fn finish_repair(
        &mut self,
        session: &Session,
        config: &AgentLoopConfig,
        tools: &dyn ToolExecutor,
        attempt: Arc<Attempt>,
        outcome: &ToolExecutionOutcome,
    ) -> Option<()> {
        let prior = self.repair.take();
        let captured = attempt.authorized.get()?;
        let tool = outcome.portable_tool.as_ref()?;
        if tool.execution_name() != "exec_command"
            || RepairRunner::from_input(tool.input()) != Some(attempt.runner)
            || !outcome.post_tool_hook_eligible
            || outcome.rejected_before_dispatch
            || outcome.managed_running_violation
            || outcome.needs_human.is_some()
        {
            return None;
        }
        let result = outcome.result.as_ref().ok()?;
        let receipt = capture_native_shell(
            &session.id,
            "exec_command",
            tool.input(),
            tools,
            Some(result),
        )?;
        let ShellInvocation::Start {
            directory: Some(path),
        } = receipt.invocation
        else {
            return None;
        };
        let TestCommandStopOutcome::Exited { exit_code } = receipt.outcome else {
            return None;
        };
        let binding = &attempt.binding;
        if bamboo_config::paths::path_to_display_string(&binding.workspace) != path
            || task(session)? != attempt.task
            || &Binding::current(session, config).await? != binding
        {
            return None;
        }
        let response: serde_json::Value = serde_json::from_str(&result.result).ok()?;
        if !response["session_id"].is_null()
            || response.get("output_omitted_bytes").is_some_and(|n| n != 0)
        {
            return None;
        }
        let current = suite(response["output"].as_str()?, exit_code, attempt.runner)?;
        if &tokio::time::timeout(
            std::time::Duration::from_millis(150),
            snapshot(&binding.workspace, attempt.runner),
        )
        .await
        .ok()??
            != captured
        {
            return None;
        }
        let scope = DerivedSessionScope::for_session(session)?;
        let storage = config.storage.clone()?;
        let project = binding.project.clone();
        let record = TestAttempt {
            runner: attempt.runner,
            section: binding.section.as_ref().map(|s| hash(s.as_str())),
            workspace: hash(path),
            task: attempt.task,
            call: attempt.call,
            tests: captured.tests,
            suite: current.identity(),
            failure: current.failure,
        };
        let case = if current.failure.is_some() {
            self.repair = Some(Box::new(Failure {
                attempt,
                suite: current,
            }));
            None
        } else {
            prior.and_then(|red| Self::repair_case(*red, &attempt, &current, captured))
        };
        let admitted = self.repair.is_some() || case.is_some();
        // One queue slot per invocation. A missing or corrupt attempts file
        // must never prevent publication of a verified repair.
        writer::submit(async move {
            if let Some(case) = case {
                if let Err(error) = storage
                    .save_repair_case(&scope, project.as_str(), case)
                    .await
                {
                    tracing::warn!(kind=?error.kind(),"could not persist repair case");
                }
            }
            if let Err(error) = storage
                .save_test_attempt(&scope, project.as_str(), record)
                .await
            {
                tracing::warn!(kind=?error.kind(),"could not persist test attempt");
            }
        })
        .await;
        admitted.then_some(())
    }

    fn repair_case(
        red: Failure,
        attempt: &Attempt,
        current: &Suite,
        captured: &Snapshot,
    ) -> Option<RepairCase> {
        let binding = &attempt.binding;
        let before = red.attempt;
        let failed = before.authorized.get()?;
        if before.runner != attempt.runner
            || (attempt.runner != RepairRunner::Go
                && !failed.source.keys().eq(captured.source.keys()))
            || before.binding != *binding
            || before.task != attempt.task
            || before.call == attempt.call
            || !red.suite.repaired_by(current, failed, captured)
        {
            return None;
        }
        let regression = red.suite.failure?;
        let mut controls = Sha256::new();
        for (id, passed) in red.suite.results {
            if passed {
                controls.update(id);
            }
        }
        let controls: Hash = controls.finalize().into();
        let section = binding.section.as_ref().map(|s| hash(s.as_str()));
        let tests = captured.tests;
        let before_source = fingerprint(&failed.source);
        let after = fingerprint(&captured.source);
        let evidence = hash(
            [
                hash(binding.project.as_str()),
                section.unwrap_or_default(),
                current.package,
                tests,
                before_source,
                after,
                regression,
                controls,
            ]
            .concat(),
        );
        Some(RepairCase {
            runner: attempt.runner,
            evidence,
            task: attempt.task,
            section,
            tests,
            before: before_source,
            after,
            changed_files: Some(failed.changes_to(captured)?),
            regression,
            controls,
            failed_call: before.call,
            passed_call: attempt.call,
        })
    }
}

#[cfg(test)]
mod tests;

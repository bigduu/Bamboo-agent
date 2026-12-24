//! Observe one deliberately narrow red/green pattern. A case is a lead for
//! later analysis, never a vote for a lesson. No command is run by this code.
use super::*;
use bamboo_domain::storage::{DerivedSessionScope, RepairCase};
use bamboo_tools::tools::exec_command::StartObserver;
use sha2::{Digest, Sha256};
use std::sync::{Arc, OnceLock};
use std::{collections::BTreeMap, io::Read, path::Path};

const COMMAND: &str = "go test -json -count=1 .";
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

// Flat packages only. Refuse large trees, links, special files and incomplete
// reads. Frame the file names and contents independently to avoid ambiguity.
async fn snapshot(root: &Path) -> Option<Snapshot> {
    let root = root.to_owned();
    tokio::task::spawn_blocking(move || {
        let dir = cap_std::fs::Dir::open_ambient_dir(root, cap_std::ambient_authority()).ok()?;
        let mut tests = BTreeMap::new();
        let mut source = BTreeMap::new();
        let mut has_test = false;
        let mut remaining = 2 * 1024 * 1024u64;
        for (index, entry) in dir.entries().ok()?.enumerate() {
            if index >= 512 {
                return None;
            }
            let name = entry.ok()?.file_name().into_string().ok()?;
            let manifest = matches!(name.as_str(), "go.mod" | "go.sum");
            // Golden files and nested testdata can change the oracle without
            // changing a test function. Do not read arbitrary workspace files.
            if name == ".git" && dir.symlink_metadata(&name).ok()?.is_dir() {
                continue;
            }
            if !manifest && (!name.ends_with(".go") || name.starts_with(['.', '_'])) {
                return None;
            }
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
            let test = name.ends_with("_test.go");
            has_test |= test;
            let group = if test || manifest {
                &mut tests
            } else {
                &mut source
            };
            group.insert(hash(name), hash(bytes));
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

fn suite(output: &str, exit_code: i32) -> Option<Suite> {
    if output.len() > 128 * 1024 {
        return None;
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
        if command == COMMAND
            && !ctx.plan_read_only
            && ctx.session_id() == Some(self.caller.session_id.as_str())
            && ctx.executing_caller.as_deref() == Some(&self.caller)
            && hash(ctx.tool_call_id.as_bytes()) == self.call
            && directory == self.binding.workspace
        {
            if let Ok(Some(snapshot)) =
                tokio::time::timeout(std::time::Duration::from_millis(150), snapshot(directory))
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

fn supported(args: &serde_json::Value) -> bool {
    args["cmd"] == COMMAND
        && (args["workdir"].is_null() || args["workdir"] == ".")
        && (args["interactive"].is_null() || args["interactive"] == false)
}

impl Learning {
    pub(in crate::runtime::runner::tool_execution) async fn begin_repair(
        session: &Session,
        config: &AgentLoopConfig,
        tools: &dyn ToolExecutor,
        call: &bamboo_agent_core::tools::ToolCall,
    ) -> Option<Arc<Attempt>> {
        if !call.function.arguments.contains(COMMAND)
            || config.project_dream_store.is_none()
            || !session.allows_model_tool_execution("memory")
            || tools.exact_tool_owner("memory").is_none()
            || !supported(&serde_json::from_str(&call.function.arguments).ok()?)
        {
            return None;
        }
        let binding = Binding::current(session, config).await?;
        let task = task(session)?;
        Some(Arc::new(Attempt {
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
            || !supported(tool.input())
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
        let current = suite(response["output"].as_str()?, exit_code)?;
        if &tokio::time::timeout(
            std::time::Duration::from_millis(150),
            snapshot(&binding.workspace),
        )
        .await
        .ok()??
            != captured
        {
            return None;
        }
        if current.failure.is_some() {
            self.repair = Some(Box::new(Failure {
                attempt,
                suite: current,
            }));
            return Some(());
        }
        let red = prior?;
        let before = red.attempt;
        let failed = before.authorized.get()?;
        if before.binding != *binding
            || before.task != attempt.task
            || before.call == attempt.call
            || !red.suite.repaired_by(&current, failed, captured)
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
        let case = RepairCase {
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
        };
        let scope = DerivedSessionScope::for_session(session)?;
        let storage = config.storage.clone()?;
        let project = binding.project.clone();
        writer::submit(async move {
            if let Err(error) = storage
                .save_repair_case(&scope, project.as_str(), case)
                .await
            {
                tracing::warn!(kind=?error.kind(),"could not persist repair case");
            }
        })
        .await;
        Some(())
    }
}

#[cfg(test)]
mod tests;

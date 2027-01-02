//! File execution uses the native permission gate and Ticket authority.
//! Remote Workers use HostBridge; local tasks call the same Host endpoint in an
//! owned blocking task. Neither route invokes ambient filesystem tools.
use super::*;
use bamboo_agent_core::tools::{
    ToolCall, ToolError, ToolExecutionContext, ToolExecutor, ToolOutcome, ToolResult, ToolSchema,
};
use bamboo_domain::JsonFields;
use bamboo_subagent::executor::HostBridge;
use bamboo_tickets::{FileOperation, FileReply};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::Mutex,
};

pub const TICKET_FILE_ACTION: &str = "_ticket_workspace_file_v1";

/// Read-only preflight for an explicitly prepared Git worktree. This never
/// creates branches or workspaces, and runs outside the Ticket transaction lock.
pub async fn verify_workspace(workspace: bamboo_tickets::ExecutionWorkspace) -> Result<()> {
    verify_git_workspace(workspace, false).await
}

/// An explicitly stopped Work may have committed progress on its own branch.
/// The selected worktree must still belong to the recorded repository and
/// branch, and HEAD must descend from the prepared base.
pub async fn verify_continuation_workspace(
    workspace: bamboo_tickets::ExecutionWorkspace,
) -> Result<()> {
    verify_git_workspace(workspace, true).await
}

// Only classify lookups of the granted checkout and its marker here. A
// failure to launch Git or read another resource has a different remedy.
fn worktree_lookup_error(error: std::io::Error, missing: &str) -> Error {
    use std::io::ErrorKind;
    let cause = match error.kind() {
        ErrorKind::NotFound => missing,
        ErrorKind::NotADirectory => "worktree path is not a directory",
        ErrorKind::PermissionDenied => {
            return Error::denied(
                "worktree access denied, check the Host's access to the linked worktree",
            )
        }
        _ => return Error::Io(error),
    };
    Error::invalid(format!(
        "{cause}, restore the original linked worktree and request Host review"
    ))
}

async fn verify_git_workspace(
    workspace: bamboo_tickets::ExecutionWorkspace,
    allow_committed_progress: bool,
) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        use std::{path::Path, process::Command};
        fn git(path: &str, args: &[&str]) -> Result<String> {
            let output = Command::new("git")
                .env("GIT_OPTIONAL_LOCKS", "0")
                .args(["-C", path])
                .args(args)
                .output()?;
            if !output.status.success() {
                return Err(Error::denied("Git workspace identity cannot be verified"));
            }
            String::from_utf8(output.stdout)
                .map(|s| s.trim().to_owned())
                .map_err(|_| Error::denied("Git workspace identity is not UTF-8"))
        }
        fn common_dir(path: &str) -> Result<std::path::PathBuf> {
            Ok(Path::new(&git(
                path,
                &["rev-parse", "--path-format=absolute", "--git-common-dir"],
            )?)
            .canonicalize()?)
        }
        let root_error = |error| worktree_lookup_error(error, "worktree is missing");
        let root = Path::new(&workspace.worktree)
            .canonicalize()
            .map_err(root_error)?;
        if !std::fs::metadata(&root).map_err(root_error)?.is_dir() {
            return Err(root_error(std::io::ErrorKind::NotADirectory.into()));
        }
        let marker = std::fs::symlink_metadata(root.join(".git"))
            .map_err(|error| worktree_lookup_error(error, "worktree is missing .git"))?;
        if !marker.is_file()
            || marker.file_type().is_symlink()
            || Path::new(&git(
                &workspace.worktree,
                &["rev-parse", "--show-toplevel"],
            )?)
            .canonicalize()?
                != root
            || git(&workspace.worktree, &["symbolic-ref", "--short", "HEAD"])? != workspace.branch
        {
            return Err(Error::denied(
                "Assignment must use its exact isolated repo/base/branch/worktree",
            ));
        }
        let common = common_dir(&workspace.worktree)?;
        let git_dir = Path::new(&git(
            &workspace.worktree,
            &["rev-parse", "--absolute-git-dir"],
        )?)
        .canonicalize()?;
        // A primary checkout can also use a .git file (for example, a
        // submodule). Require the private Git directory of a linked checkout.
        if git_dir.parent() != Some(common.join("worktrees").as_path())
            || common != common_dir(&workspace.repo)?
        {
            return Err(Error::denied(
                "Assignment must use its exact isolated repo/base/branch/worktree",
            ));
        }
        let base = workspace.base_commit.as_str();
        let base_matches = if allow_committed_progress {
            matches!(base.len(), 40 | 64)
                && base.bytes().all(|byte| byte.is_ascii_hexdigit())
                && git(
                    &workspace.worktree,
                    &["merge-base", "--is-ancestor", base, "HEAD"],
                )
                .is_ok()
        } else {
            git(&workspace.worktree, &["rev-parse", "HEAD"])? == base
        };
        if !base_matches {
            return Err(Error::denied(
                "Assignment must use its exact isolated repo/base/branch/worktree",
            ));
        }
        Ok(())
    })
    .await
    .map_err(|_| Error::unavailable("workspace preflight stopped"))?
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileRequest {
    tool: String,
    arguments: Value,
    expected_sha256: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadArgs {
    file_path: String,
    #[serde(default)]
    offset_bytes: u64,
    #[serde(default = "default_read_page_bytes")]
    max_bytes: usize,
    #[serde(default)]
    expected_sha256: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WholeReadArgs {
    file_path: String,
}
#[derive(Clone, Copy)]
enum ReadMode {
    Whole,
    Paged,
}
fn default_read_page_bytes() -> usize {
    12000
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WriteArgs {
    file_path: String,
    content: String,
    proposal: Option<bamboo_tickets::PatchSource>,
}

fn operation(request: &FileRequest, read_mode: ReadMode) -> Result<FileOperation> {
    match request.tool.as_str() {
        "Read" if request.expected_sha256.is_none() => match read_mode {
            ReadMode::Whole => {
                let args: WholeReadArgs = serde_json::from_value(request.arguments.clone())?;
                Ok(FileOperation::Read {
                    file_path: args.file_path,
                })
            }
            ReadMode::Paged => {
                let args: ReadArgs = serde_json::from_value(request.arguments.clone())?;
                Ok(FileOperation::ReadPage {
                    file_path: args.file_path,
                    offset_bytes: args.offset_bytes,
                    max_bytes: args.max_bytes,
                    expected_sha256: args.expected_sha256,
                })
            }
        },
        "Write" => {
            let args: WriteArgs = serde_json::from_value(request.arguments.clone())?;
            Ok(FileOperation::Write {
                file_path: args.file_path,
                content: args.content,
                expected_sha256: request.expected_sha256.clone(),
            })
        }
        _ => Err(Error::denied("unsupported Ticket file operation")),
    }
}

pub fn apply_host_file_request(
    service: &TicketService,
    caller: &Session,
    run_id: &str,
    args: &Value,
    call_id: &str,
    ceiling: &[String],
) -> Result<FileReply> {
    if caller.kind != SessionKind::Child {
        return Err(Error::denied("remote Work files require a Child"));
    }
    apply_file_request(
        service,
        caller,
        run_id,
        args,
        call_id,
        ceiling,
        ReadMode::Whole,
    )
}

fn apply_file_request(
    service: &TicketService,
    caller: &Session,
    run_id: &str,
    args: &Value,
    call_id: &str,
    ceiling: &[String],
    read_mode: ReadMode,
) -> Result<FileReply> {
    let body = args
        .as_object()
        .filter(|o| o.len() == 1)
        .and_then(|o| o.get(TICKET_FILE_ACTION))
        .ok_or_else(|| Error::denied("invalid file callback"))?;
    let request: FileRequest = serde_json::from_value(body.clone())?;
    if !ceiling.contains(&request.tool) {
        return Err(Error::denied("file tool outside immutable native ceiling"));
    }
    let assignment = caller
        .metadata
        .get(TICKET_LOCAL_PLAN_KEY)
        .ok_or_else(|| Error::denied("Child has no Ticket capability"))?;
    let plan = TicketWorkerPlan::from_receipt_identity(Arc::new(service.clone()), assignment)?;
    if !plan.matches_dispatch_session(caller) || run_id != plan.run_id {
        return Err(Error::denied("file callback Run changed"));
    }
    let op = operation(&request, read_mode)?;
    if request.tool == "Write" {
        let args: WriteArgs = serde_json::from_value(request.arguments)?;
        if let Some(source) = args.proposal {
            if !ceiling.iter().any(|tool| tool == "Read") {
                return Err(Error::denied("Patch source requires Read"));
            }
            return service.workspace_patch(&plan.authority, call_id, &op, &source);
        }
    }
    service.workspace_file(&plan.authority, call_id, &op)
}

enum FileEndpoint {
    Remote(HostBridge),
    Local {
        service: Arc<TicketService>,
        child: Box<Session>,
        run_id: String,
        ceiling: Vec<String>,
    },
}

impl FileEndpoint {
    fn read_mode(&self) -> ReadMode {
        match self {
            Self::Local { .. } => ReadMode::Paged,
            Self::Remote(_) => ReadMode::Whole,
        }
    }

    fn local_resources(
        &self,
    ) -> std::result::Result<Option<bamboo_tools::LocalTaskResources>, ToolError> {
        let Self::Local { child, run_id, .. } = self else {
            return Ok(None);
        };
        let resources = bamboo_tools::LocalTaskResources::current().ok_or_else(|| {
            ToolError::execution("local Ticket files require an owned execution scope")
        })?;
        let identity = resources.identity();
        ToolError::fail_if(
            identity.session_id != child.id
                || identity.run_id != *run_id
                || identity.child_birth != child.created_at,
            "local Ticket resource identity changed",
        )?;
        Ok(Some(resources))
    }

    async fn execute(
        &self,
        arguments: Value,
        call_id: &str,
    ) -> std::result::Result<FileReply, ToolError> {
        match self {
            Self::Remote(host) => {
                let result = host
                    .subagent_call(arguments, call_id)
                    .await
                    .map_err(ToolError::Execution)?;
                serde_json::from_value(result).map_err(ToolError::execution)
            }
            Self::Local {
                service,
                child,
                run_id,
                ceiling,
            } => {
                let resources = self.local_resources()?.expect("checked local endpoint");
                let service = service.clone();
                let child = child.as_ref().clone();
                let run_id = run_id.clone();
                let ceiling = ceiling.clone();
                let call_id = call_id.to_string();
                run_owned_file_request(resources, move || {
                    apply_file_request(
                        &service,
                        &child,
                        &run_id,
                        &arguments,
                        &call_id,
                        &ceiling,
                        ReadMode::Paged,
                    )
                })
                .await
            }
        }
    }
}

async fn run_owned_file_request(
    resources: bamboo_tools::LocalTaskResources,
    operation: impl FnOnce() -> Result<FileReply> + Send + 'static,
) -> std::result::Result<FileReply, ToolError> {
    // The permission gate has already run in the caller's phase scope. The
    // registry owns this task and its actual blocking JoinHandle until the
    // authority-backed operation returns, even if its awaiting caller drops.
    let receiver = resources
        .spawn_owned(async move {
            tokio::task::spawn_blocking(operation)
                .await
                .map_err(|error| ToolError::Execution(format!("Ticket file task failed: {error}")))?
                .map_err(ToolError::execution)
        })
        .map_err(ToolError::execution)?;
    receiver.await.map_err(ToolError::execution)?
}

const FILE_RETRY_WINDOW: usize = 32;

struct RecentEntries<T>(VecDeque<(String, T)>);
impl<T> Default for RecentEntries<T> {
    fn default() -> Self {
        Self(VecDeque::new())
    }
}
impl<T> RecentEntries<T> {
    fn get(&self, key: &str) -> Option<&T> {
        self.0
            .iter()
            .find(|(id, _)| id == key)
            .map(|(_, value)| value)
    }
    fn insert(&mut self, key: String, value: T) {
        if let Some(index) = self.0.iter().position(|(id, _)| id == &key) {
            self.0.remove(index);
        }
        if self.0.len() == FILE_RETRY_WINDOW {
            self.0.pop_front();
        }
        self.0.push_back((key, value));
    }
}

#[derive(Default)]
struct FileCallState {
    retained: BTreeMap<String, FileRequest>,
    read_requests: RecentEntries<FileRequest>,
    hashes: RecentEntries<String>,
}
impl FileCallState {
    fn freeze(
        &mut self,
        id: &str,
        mut request: FileRequest,
        read_mode: ReadMode,
    ) -> std::result::Result<FileRequest, ToolError> {
        if let Some(original) = self.retained.get(id).or_else(|| self.read_requests.get(id)) {
            if original.tool != request.tool || original.arguments != request.arguments {
                return Err(ToolError::execution("idempotency_conflict"));
            }
            request = original.clone();
        } else if request.tool == "Write" {
            let args: WriteArgs = serde_json::from_value(request.arguments.clone())
                .map_err(ToolError::invalid_arguments)?;
            // Only a new proposal needs a cached Read. A retained Write
            // retries its exact callback, even after the Read cache rotates.
            if let Some(source) = args.proposal {
                ToolError::invalid_if(
                    self.hashes.get(&source.file_path) != Some(&source.sha256),
                    "Read the exact patch source and use its current SHA-256 first",
                )?;
            }
        }
        if matches!(read_mode, ReadMode::Paged) && request.tool == "Read" {
            // Reads have no external effect and still recheck current authority
            // at the Host. Only their recent raw identities need retry tracking.
            self.read_requests.insert(id.into(), request.clone());
        } else if !self.retained.contains_key(id) {
            // Never evict immutable Write inputs or reinterpret their retries
            // after another Read changes the remembered source hash.
            if self.retained.len() >= FILE_RETRY_WINDOW {
                return Err(ToolError::execution("file call budget exceeded"));
            }
            self.retained.insert(id.into(), request.clone());
        }
        Ok(request)
    }
}

pub struct RemoteFileExecutor {
    inner: Arc<dyn ToolExecutor>,
    endpoint: FileEndpoint,
    session_id: String,
    tools: BTreeSet<String>,
    state: Mutex<FileCallState>,
}
impl RemoteFileExecutor {
    // Route Session operations through the same checked port even when the
    // Assignment has an additional permit for native coding operations.
    fn is_session_operation(call: &ToolCall) -> bool {
        matches!(call.function.name.as_str(), "Task" | "session_message")
    }

    pub fn new(
        inner: Arc<dyn ToolExecutor>,
        host: HostBridge,
        session_id: String,
        tools: &[String],
    ) -> Result<Self> {
        bamboo_tickets::validate_native_tool_ceiling(tools.iter().map(String::as_str))?;
        Ok(Self {
            inner,
            endpoint: FileEndpoint::Remote(host),
            session_id,
            tools: tools.iter().cloned().collect(),
            state: Mutex::new(FileCallState::default()),
        })
    }
    // Messaging is a separate capability of the live local Child, never part
    // of the Ticket file ceiling and never forwarded over the remote bridge.
    fn permits(&self, name: &str) -> bool {
        self.tools.contains(name)
            || (name == "session_message"
                && matches!(self.endpoint, FileEndpoint::Local { .. })
                && self
                    .inner
                    .framework_session_tool_for_exact(name)
                    .is_some_and(|proof| {
                        proof.kind() == bamboo_agent_core::tools::FrameworkSessionToolKind::Message
                            && proof.is_current()
                    }))
    }
    fn permitted(&self, call: &ToolCall) -> std::result::Result<(), ToolError> {
        if self.permits(&call.function.name) {
            Ok(())
        } else {
            Err(ToolError::NotFound(call.function.name.clone()))
        }
    }
}
#[async_trait::async_trait]
impl ToolExecutor for RemoteFileExecutor {
    async fn execute(&self, _: &ToolCall) -> std::result::Result<ToolResult, ToolError> {
        Err(ToolError::execution(
            "Ticket file execution needs a bound Run context",
        ))
    }
    async fn execute_with_context_outcome(
        &self,
        call: &ToolCall,
        ctx: ToolExecutionContext<'_>,
    ) -> std::result::Result<ToolOutcome, ToolError> {
        self.permitted(call)?;
        if ctx.session_id != Some(self.session_id.as_str()) || ctx.tool_call_id != call.id {
            return Err(ToolError::execution("Ticket file context changed"));
        }
        self.endpoint.local_resources()?;
        if Self::is_session_operation(call) {
            return self.inner.execute_with_context_outcome(call, ctx).await;
        }
        let args: Value =
            serde_json::from_str(&call.function.arguments).map_err(ToolError::invalid_arguments)?;
        if let Some(outcome) = self
            .inner
            .check_permissions_for_resolved(call, &call.function.name, &args, &ctx)
            .await?
        {
            return Ok(outcome);
        }
        let path = args
            .str_field("file_path")
            .ok_or_else(|| ToolError::invalid_arguments("file_path missing"))?;
        let hash = if call.function.name == "Write" {
            self.state
                .lock()
                .expect("file retry state")
                .hashes
                .get(path)
                .cloned()
        } else {
            None
        };
        let request = FileRequest {
            tool: call.function.name.clone(),
            arguments: args.clone(),
            expected_sha256: hash.clone(),
        };
        let read_mode = self.endpoint.read_mode();
        operation(&request, read_mode).map_err(ToolError::invalid_arguments)?;
        let request = self
            .state
            .lock()
            .expect("file retry state")
            .freeze(&call.id, request, read_mode)?;
        let reply = self
            .endpoint
            .execute(
                json!({(TICKET_FILE_ACTION): {
                    "tool": request.tool,
                    "arguments": request.arguments,
                    "expected_sha256": request.expected_sha256,
                }}),
                &call.id,
            )
            .await?;
        self.state
            .lock()
            .expect("file retry state")
            .hashes
            .insert(path.into(), reply.sha256.clone());
        Ok(ToolOutcome::text(
            true,
            serde_json::to_string(&reply).map_err(ToolError::execution)?,
        ))
    }
    async fn execute_with_context(
        &self,
        call: &ToolCall,
        ctx: ToolExecutionContext<'_>,
    ) -> std::result::Result<ToolResult, ToolError> {
        self.execute_with_context_outcome(call, ctx)
            .await
            .map(ToolOutcome::into_tool_result)
    }
    async fn check_permissions_for(
        &self,
        call: &ToolCall,
        ctx: &ToolExecutionContext<'_>,
    ) -> std::result::Result<Option<ToolOutcome>, ToolError> {
        self.permitted(call)?;
        self.inner.check_permissions_for(call, ctx).await
    }
    fn list_tools(&self) -> Vec<ToolSchema> {
        let mut schemas = self.inner.list_tools();
        schemas.retain(|s| self.permits(&s.function.name));
        for schema in &mut schemas {
            match schema.function.name.as_str() {
                "Read" => {
                    if matches!(self.endpoint.read_mode(), ReadMode::Whole) {
                        schema.function.description="Read one complete small UTF-8 file inside this Assignment's write roots. Both the source and encoded reply must fit 16 KiB. Remote Actor Work paging and large-source reads are unsupported: only file_path is accepted; no offsets, partial preview or directory listing. No symlinks, hardlinks, .git or workspace .bamboo controls.".into();
                        schema.function.parameters = json!({"type":"object","additionalProperties":false,"required":["file_path"],"properties":{"file_path":{"type":"string"}}});
                        continue;
                    }
                    schema.function.description="Read a bounded UTF-8 source page inside this Assignment's write roots (source at most 1 MiB, encoded reply at most 16 KiB). First call needs only file_path; default max_bytes=12000. The reply's page gives exact byte offsets, source line numbers and EOF. For continuation pass page.next_offset_bytes as offset_bytes and the previous full-file sha256 as expected_sha256; changed source is rejected. A page is not the whole file unless page.eof=true and page.offset_bytes=0. No symlinks, hardlinks, .git, workspace .bamboo controls, traversal or directory listing.".into();
                    schema.function.parameters = json!({"type":"object","additionalProperties":false,"required":["file_path"],"properties":{
                        "file_path":{"type":"string"},
                        "offset_bytes":{"type":"integer","minimum":0,"maximum":bamboo_tickets::READ_SOURCE_BYTES_LIMIT,"description":"Use the previous page.next_offset_bytes; defaults to zero."},
                        "max_bytes":{"type":"integer","minimum":1,"maximum":bamboo_tickets::FILE_BYTES_LIMIT,"description":"Maximum raw UTF-8 bytes this page; defaults to 12000. JSON escaping can shorten the page."},
                        "expected_sha256":{"type":["string","null"],"pattern":"^[0-9a-f]{64}$","description":"Full-file sha256 from the prior reply, required for every nonzero offset."}
                    }});
                }
                "Write" => {
                    schema.function.description="Create one absent UTF-8 file, 1–16384 bytes, in an existing directory inside this Assignment's write roots, excluding .git and .bamboo control directories. Existing-file replacement is unsupported even after Read; use a new path. For a declared .patch, Read the source, pass proposal={file_path,sha256} and put the complete proposed text in content. The Host creates a unified diff for review (16 KiB total). It does not apply it. Installation cannot overwrite an externally created file. Unknown effects cannot be automatically retried.".into();
                    schema.function.parameters = json!({"type":"object","additionalProperties":false,"required":["file_path","content"],"properties":{"file_path":{"type":"string"},"content":{"type":"string","minLength":1,"maxLength":16384},
                        "proposal":{"type":"object","additionalProperties":false,"required":["file_path","sha256"],"properties":{"file_path":{"type":"string"},"sha256":{"type":"string","pattern":"^[0-9a-f]{64}$"}}}}});
                }
                _ => {}
            }
        }
        schemas
    }
}

/// Same-process Ticket file executor. The immutable snapshot is supplied by
/// the Host's exact canonical Child activation, never by tool arguments.
/// Parsing, policy checks, schemas and idempotent raw-call identity are shared
/// with the remote route; only its authority transport differs.
pub struct LocalFileExecutor {
    executor: RemoteFileExecutor,
    coding: Option<(Arc<TicketWorkerPlan>, bamboo_tickets::ExecutionWorkspace)>,
}

impl LocalFileExecutor {
    /// Only a Host-owned managed Run may attach its live Assignment permit.
    /// The shared native contract decoder remains closed to these tools.
    pub(crate) fn enable_coding(
        &mut self,
        plan: Arc<TicketWorkerPlan>,
        workspace: bamboo_tickets::ExecutionWorkspace,
    ) -> Result<()> {
        for name in bamboo_tickets::MANAGED_CODING_TOOLS
            .into_iter()
            .chain(["Read"])
        {
            plan.service.authorize_tool(&plan.authority, name)?;
            if !self.is_builtin(name) {
                return Err(Error::ScopeDenied(format!(
                    "Missing native coding tool {name}"
                )));
            }
        }
        self.executor
            .tools
            .extend(bamboo_tickets::MANAGED_CODING_TOOLS.map(str::to_owned));
        self.coding = Some((plan, workspace));
        Ok(())
    }

    fn is_builtin(&self, name: &str) -> bool {
        self.executor
            .inner
            .exact_tool_owner(name)
            .is_some_and(|owner| owner.local_tool_is_native_builtin(name))
    }

    async fn execute_coding(
        &self,
        call: &ToolCall,
        ctx: ToolExecutionContext<'_>,
    ) -> std::result::Result<ToolOutcome, ToolError> {
        let name = call.function.name.as_str();
        self.executor.permitted(call)?;
        let Some((plan, workspace)) = &self.coding else {
            return Err(ToolError::NotFound(name.into()));
        };
        if ctx.session_id != Some(self.executor.session_id.as_str())
            || ctx.tool_call_id != call.id
            || ctx.plan_read_only
            || !self.is_builtin(name)
        {
            return Err(ToolError::Execution(
                "Coding tool owner or Run changed".into(),
            ));
        }
        self.executor.endpoint.local_resources()?;
        let denied = |e: Error| ToolError::Execution(e.to_string());
        plan.service
            .authorize_tool(&plan.authority, name)
            .map_err(denied)?;
        verify_continuation_workspace(workspace.clone())
            .await
            .map_err(denied)?;
        let mut args: Value = serde_json::from_str(&call.function.arguments)
            .map_err(|e| ToolError::InvalidArguments(e.to_string()))?;
        let mut bound = call.clone();
        if matches!(name, "Edit" | "Read") {
            let relative = args
                .str_field("file_path")
                .and_then(|path| {
                    std::path::Path::new(path)
                        .strip_prefix(&workspace.worktree)
                        .ok()
                })
                .and_then(|p| p.to_str())
                .ok_or_else(|| {
                    ToolError::InvalidArguments(
                        "Use an existing file in the assigned checkout".into(),
                    )
                })?;
            plan.service
                .verify_work_input(workspace, relative)
                .map_err(denied)?;
        } else if name == "exec_command" {
            let object = args
                .as_object_mut()
                .ok_or_else(|| ToolError::InvalidArguments("Expected command arguments".into()))?;
            if object
                .get("workdir")
                .is_some_and(|v| !v.is_null() && v.as_str() != Some(&workspace.worktree))
                || object.get("service") == Some(&Value::Bool(true))
            {
                return Err(ToolError::InvalidArguments(
                    "Use the assigned working directory and a Run-owned command".into(),
                ));
            }
            object.insert("workdir".into(), json!(workspace.worktree));
            bound.function.arguments = args.to_string();
        }
        // Delegate through the normal permission/approval path. Only the
        // command's initial working directory is pinned; a shell is not a sandbox.
        plan.service
            .authorize_tool(&plan.authority, name)
            .map_err(denied)?;
        self.executor
            .inner
            .execute_with_context_outcome(
                &bound,
                ToolExecutionContext {
                    pre_parsed_args: None,
                    ..ctx
                },
            )
            .await
    }

    pub fn new(
        inner: Arc<dyn ToolExecutor>,
        service: Arc<TicketService>,
        canonical_child_snapshot: Session,
        run_id: String,
        ceiling: &[String],
    ) -> Result<Self> {
        bamboo_tickets::validate_native_tool_ceiling(ceiling.iter().map(String::as_str))?;
        let assignment = canonical_child_snapshot
            .metadata
            .get(TICKET_LOCAL_PLAN_KEY)
            .ok_or_else(|| Error::denied("local Work file plan missing"))?;
        let plan = TicketWorkerPlan::from_receipt_identity(service.clone(), assignment)?;
        plan.require_session_identity(&canonical_child_snapshot)?;
        if plan.run_id != run_id {
            return Err(Error::denied(
                "local file executor requires its exact Work Run",
            ));
        }
        Ok(Self {
            coding: None,
            executor: RemoteFileExecutor {
                session_id: canonical_child_snapshot.id.clone(),
                inner,
                endpoint: FileEndpoint::Local {
                    service,
                    child: Box::new(canonical_child_snapshot),
                    run_id,
                    ceiling: ceiling.to_vec(),
                },
                tools: ceiling.iter().cloned().collect(),
                state: Mutex::new(FileCallState::default()),
            },
        })
    }
}

#[async_trait::async_trait]
impl ToolExecutor for LocalFileExecutor {
    async fn execute(&self, call: &ToolCall) -> std::result::Result<ToolResult, ToolError> {
        self.executor.execute(call).await
    }
    async fn execute_with_context_outcome(
        &self,
        call: &ToolCall,
        ctx: ToolExecutionContext<'_>,
    ) -> std::result::Result<ToolOutcome, ToolError> {
        if self.coding.is_some() && !RemoteFileExecutor::is_session_operation(call) {
            return self.execute_coding(call, ctx).await;
        }
        self.executor.execute_with_context_outcome(call, ctx).await
    }
    async fn execute_with_context(
        &self,
        call: &ToolCall,
        ctx: ToolExecutionContext<'_>,
    ) -> std::result::Result<ToolResult, ToolError> {
        self.execute_with_context_outcome(call, ctx)
            .await
            .map(ToolOutcome::into_tool_result)
    }
    async fn check_permissions_for(
        &self,
        call: &ToolCall,
        ctx: &ToolExecutionContext<'_>,
    ) -> std::result::Result<Option<ToolOutcome>, ToolError> {
        self.executor.check_permissions_for(call, ctx).await
    }
    fn list_tools(&self) -> Vec<ToolSchema> {
        if self.coding.is_some() {
            // Edit consumes the native Read snapshot. Expose that matching Read
            // schema on coding Runs, leaving the paged Ticket protocol unchanged.
            return self
                .executor
                .inner
                .list_tools()
                .into_iter()
                .filter(|s| self.owns_exact_tool(&s.function.name))
                .collect();
        }
        self.executor.list_tools()
    }
    fn owns_exact_tool(&self, name: &str) -> bool {
        self.executor.permits(name) && self.executor.inner.owns_exact_tool(name)
    }
    fn exact_tool_owner(&self, name: &str) -> Option<&dyn ToolExecutor> {
        if !self.owns_exact_tool(name) {
            None
        } else if matches!(name, "Read" | "Write") {
            Some(self)
        } else {
            self.executor.inner.exact_tool_owner(name)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worktree_access_denial_and_transient_io_remain_distinct() {
        use std::io::ErrorKind;
        let classify = |kind: ErrorKind| worktree_lookup_error(kind.into(), "worktree is missing");
        assert!(matches!(classify(ErrorKind::PermissionDenied),
            Error::ScopeDenied(reason) if reason.contains("check the Host's access")));
        assert!(matches!(classify(ErrorKind::Interrupted),
            Error::Io(error) if error.kind() == ErrorKind::Interrupted));
        assert!(matches!(classify(ErrorKind::NotADirectory),
            Error::InvalidTransition(reason) if reason.contains("not a directory")));
    }

    #[test]
    fn retained_proposal_retries_after_read_eviction_without_admitting_changed_writes() {
        let mut state = FileCallState::default();
        let request = FileRequest {
            tool: "Write".to_owned(),
            arguments: serde_json::json!({"file_path":"/a.patch", "content":"replacement",
                "proposal":{"file_path":"/a", "sha256":"a".repeat(64)}}),
            expected_sha256: None,
        };
        assert!(state
            .freeze("id", request.clone(), ReadMode::Paged)
            .is_err());
        state.hashes.insert("/a".into(), "a".repeat(64));
        state
            .freeze("id", request.clone(), ReadMode::Paged)
            .unwrap();
        state.hashes.insert("/a".into(), "b".repeat(64));
        state
            .freeze("id", request.clone(), ReadMode::Paged)
            .unwrap();
        state.hashes = RecentEntries::default();
        state
            .freeze("id", request.clone(), ReadMode::Paged)
            .unwrap();
        assert!(state
            .freeze("other", request.clone(), ReadMode::Paged)
            .is_err());
        let mut changed = request;
        changed.arguments["content"] = serde_json::json!("changed");
        assert!(state.freeze("id", changed, ReadMode::Paged).is_err());
    }

    struct Gate(std::sync::atomic::AtomicBool);
    #[async_trait::async_trait]
    impl ToolExecutor for Gate {
        async fn execute(&self, _: &ToolCall) -> std::result::Result<ToolResult, ToolError> {
            panic!("ambient file execution must never occur")
        }
        async fn check_permissions_for(
            &self,
            _: &ToolCall,
            _: &ToolExecutionContext<'_>,
        ) -> std::result::Result<Option<ToolOutcome>, ToolError> {
            if self.0.load(std::sync::atomic::Ordering::SeqCst) {
                Err(ToolError::Execution("policy denied".into()))
            } else {
                Ok(None)
            }
        }
        fn list_tools(&self) -> Vec<ToolSchema> {
            ["Task", "Read", "Write", "Bash"]
                .into_iter()
                .map(|name| {
                    serde_json::from_value(json!({
                        "type": "function",
                        "function": {"name": name, "description": "fixture", "parameters": {}}
                    }))
                    .unwrap()
                })
                .collect()
        }
    }
    #[tokio::test]
    async fn permission_gate_and_frozen_raw_call_precede_host_file_execution() {
        let (bridge, mut requests) = HostBridge::channel();
        let gate = Arc::new(Gate(std::sync::atomic::AtomicBool::new(true)));
        let executor = RemoteFileExecutor::new(
            gate.clone(),
            bridge,
            "child".into(),
            &["Task".into(), "Read".into(), "Write".into()],
        )
        .unwrap();
        let call = ToolCall::function(
            "write",
            "Write",
            json!({"file_path":"/fixture/code","content":"new"}).to_string(),
        );
        let mut ctx = ToolExecutionContext::none(&call.id);
        ctx.session_id = Some("child");
        assert!(executor
            .execute_with_context_outcome(&call, ctx)
            .await
            .is_err());
        assert!(requests.try_recv().is_err());
        let mut shell = call.clone();
        shell.function.name = "Bash".into();
        assert!(executor
            .execute_with_context_outcome(&shell, ctx)
            .await
            .is_err());
        assert!(requests.try_recv().is_err());
        gate.0.store(false, std::sync::atomic::Ordering::SeqCst);
        let pump = tokio::spawn(async move {
            let mut original = None;
            for _ in 0..2 {
                let request = requests.recv().await.unwrap();
                let body = request.body["args"][TICKET_FILE_ACTION].clone();
                if let Some(prior) = &original {
                    assert_eq!(
                        &body, prior,
                        "same raw Write must retain its original hash after success"
                    );
                } else {
                    assert!(body["expected_sha256"].is_null());
                    original = Some(body);
                }
                request
                    .reply
                    .send(
                        json!({"result":{"content":null,"sha256":"a".repeat(64),"artifact":null}}),
                    )
                    .unwrap();
            }
        });
        assert!(
            executor
                .execute_with_context_outcome(&call, ctx)
                .await
                .unwrap()
                .into_tool_result()
                .success
        );
        assert!(
            executor
                .execute_with_context_outcome(&call, ctx)
                .await
                .unwrap()
                .into_tool_result()
                .success
        );
        let mut changed = call.clone();
        changed.function.arguments =
            json!({"file_path":"/fixture/code","content":"different"}).to_string();
        assert!(executor
            .execute_with_context_outcome(&changed, ctx)
            .await
            .is_err());
        pump.await.unwrap();
    }

    fn local_file_fixture() -> (
        tempfile::TempDir,
        Arc<TicketService>,
        Session,
        std::path::PathBuf,
    ) {
        use bamboo_tickets::{
            Contract, ExecutionWorkspace, RuntimeReceipt, ScopeBinding, TicketKind,
        };
        let dir = tempfile::tempdir().unwrap();
        // Match the default Host-managed worktree location. Native permission,
        // resource ownership and scoped file I/O must work through this ancestor.
        let workspace = dir.path().join(".bamboo/worktrees/worker");
        std::fs::create_dir_all(&workspace).unwrap();
        let workspace = workspace.canonicalize().unwrap();
        let path = workspace.to_string_lossy().into_owned();
        let binding = ScopeBinding {
            scope_id: "local-files".into(),
            supervisor_session_id: "root".into(),
            binding_revision: 1,
        };
        let service =
            Arc::new(TicketService::open(dir.path().join("authority"), binding.clone()).unwrap());
        let host = Authority::from_verified_host(
            binding.clone(),
            Principal::Supervisor {
                session_id: "root".into(),
            },
        );
        let command = service
            .prepare_command(
                &host,
                "start",
                vec![
                    Operation::Create {
                        temp_id: "w".into(),
                        kind: TicketKind::Work,
                        parent: None,
                        depends_on: BTreeSet::new(),
                        contract: Contract {
                            title: "bounded local files".into(),
                            objective: "create one artifact".into(),
                            constraints: vec![],
                            acceptance: vec!["artifact".into()],
                            user_acceptance_required: true,
                            allowed_tools: BTreeSet::from([
                                "Task".into(),
                                "Read".into(),
                                "Write".into(),
                            ]),
                        },
                    },
                    Operation::Ready {
                        work_id: "w".into(),
                    },
                    Operation::Start {
                        work_id: "w".into(),
                        temp_id: "a".into(),
                        workspace: Some(ExecutionWorkspace {
                            repo: "fixture-repo".into(),
                            base_commit: "a".repeat(40),
                            branch: "worker".into(),
                            worktree: path.clone(),
                            write_roots: vec![path.clone()],
                            claims: BTreeSet::from([format!("worktree:{path}")]),
                        }),
                    },
                ],
            )
            .unwrap();
        let receipt = service.execute(&host, &command).unwrap();
        let assignment_id = receipt.ids["a"].clone();
        let (_, snapshot) = service.published().unwrap();
        let assignment = &snapshot.assignments[&assignment_id];
        let receipt = RuntimeReceipt {
            dispatch_key: assignment.dispatch_key.clone(),
            spec_hash: snapshot.intents[&assignment.dispatch_key].spec_hash.clone(),
            run_id: "run".into(),
            session_id: "child".into(),
        };
        let runtime = Authority::from_verified_host(binding, Principal::Runtime);
        let command = service
            .prepare_command(
                &runtime,
                "admit",
                vec![
                    Operation::Admitted {
                        assignment_id: assignment_id.clone(),
                        receipt,
                    },
                    Operation::Running {
                        assignment_id: assignment_id.clone(),
                    },
                ],
            )
            .unwrap();
        service.execute(&runtime, &command).unwrap();
        let mut child = Session::new_child("child", "root", "fixture-model", "fixture");
        child.agent_runtime_state = Some(bamboo_domain::AgentRuntimeState::new("run"));
        TicketWorkerPlan::from_runtime_receipt(service.clone(), &assignment_id)
            .unwrap()
            .bind_session(&mut child)
            .unwrap();
        (dir, service, child, workspace)
    }

    fn file_call(id: &str, tool: &str, args: Value) -> ToolCall {
        ToolCall::function(id, tool, args.to_string())
    }

    #[cfg(unix)]
    async fn assert_complete_local_read(source_len: usize) {
        use sha2::Digest;
        let (_dir, service, child, workspace) = local_file_fixture();
        let source = vec![b'x'; source_len];
        let expected_sha256: String = sha2::Sha256::digest(&source)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let expected_pages = source_len.div_ceil(12000);
        let path = workspace.join("large-source.txt");
        std::fs::write(&path, &source).unwrap();
        let executor = LocalFileExecutor::new(
            Arc::new(Gate(std::sync::atomic::AtomicBool::new(false))),
            service,
            child.clone(),
            "run".into(),
            &["Task".into(), "Read".into()],
        )
        .unwrap();
        let resources = bamboo_tools::LocalTaskResources::new(&child.id, "run", child.created_at);
        let mut offset = 0;
        let mut sha256: Option<String> = None;
        let mut observed = Vec::new();
        let mut eof = false;
        for page_number in 1..=expected_pages {
            let call = file_call(
                &format!("large-source-page-{page_number}"),
                "Read",
                json!({"file_path":path,"offset_bytes":offset,"expected_sha256":sha256}),
            );
            let mut ctx = ToolExecutionContext::none(&call.id);
            ctx.session_id = Some(&child.id);
            let result = resources
                .scope(executor.execute_with_context_outcome(&call, ctx))
                .await
                .unwrap_or_else(|error| {
                    panic!("page {page_number} at byte {offset} must continue to EOF: {error}")
                });
            let reply: FileReply = serde_json::from_str(&result.into_tool_result().result).unwrap();
            assert_eq!(reply.sha256, expected_sha256);
            if let Some(prior) = &sha256 {
                assert_eq!(&reply.sha256, prior);
            }
            sha256 = Some(reply.sha256);
            let page = reply.page.unwrap();
            assert_eq!(page.offset_bytes, offset);
            observed.extend_from_slice(reply.content.unwrap().as_bytes());
            eof = page.eof;
            if eof {
                assert_eq!(page_number, expected_pages);
                break;
            }
            offset = page.next_offset_bytes.unwrap();
        }
        assert!(eof);
        assert_eq!(observed, source);
        {
            let state = executor.executor.state.lock().unwrap();
            assert_eq!(state.read_requests.0.len(), FILE_RETRY_WINDOW);
            assert_eq!(state.hashes.0.len(), 1);
            assert!(state.retained.is_empty());
        }
        resources.close_and_drain().await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_read_continuations_reach_eof_beyond_the_retry_window() {
        assert_complete_local_read(600_000).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_maximum_source_reaches_eof_without_a_lifetime_call_quota() {
        assert_complete_local_read(bamboo_tickets::READ_SOURCE_BYTES_LIMIT).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_files_use_ticket_authority_and_preserve_raw_call_idempotency() {
        let (_dir, service, child, workspace) = local_file_fixture();
        let gate = Arc::new(Gate(std::sync::atomic::AtomicBool::new(true)));
        let executor = LocalFileExecutor::new(
            gate.clone(),
            service,
            child.clone(),
            "run".into(),
            &["Task".into(), "Read".into(), "Write".into()],
        )
        .unwrap();
        let resources = bamboo_tools::LocalTaskResources::new(&child.id, "run", child.created_at);
        let path = workspace.join("artifact.txt");
        let call = file_call(
            "write",
            "Write",
            json!({"file_path":path,"content":"artifact"}),
        );
        let mut ctx = ToolExecutionContext::none(&call.id);
        ctx.session_id = Some(&child.id);
        assert!(resources
            .scope(executor.execute_with_context_outcome(&call, ctx))
            .await
            .unwrap_err()
            .to_string()
            .contains("policy denied"));
        assert!(!path.exists());
        gate.0.store(false, std::sync::atomic::Ordering::SeqCst);
        let first = resources
            .scope(executor.execute_with_context_outcome(&call, ctx))
            .await
            .unwrap();
        let first: FileReply = serde_json::from_str(&first.into_tool_result().result).unwrap();
        let second = resources
            .scope(executor.execute_with_context_outcome(&call, ctx))
            .await
            .unwrap();
        let second: FileReply = serde_json::from_str(&second.into_tool_result().result).unwrap();
        assert_eq!(first, second);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "artifact");
        for index in 0..96 {
            let source_path = workspace.join(format!("read-source-{index}.txt"));
            std::fs::write(&source_path, "source").unwrap();
            let read = file_call(
                &format!("rotating-read-{index}"),
                "Read",
                json!({"file_path":source_path}),
            );
            let mut read_ctx = ToolExecutionContext::none(&read.id);
            read_ctx.session_id = Some(&child.id);
            resources
                .scope(executor.execute_with_context_outcome(&read, read_ctx))
                .await
                .unwrap();
        }
        {
            let state = executor.executor.state.lock().unwrap();
            assert_eq!(
                state.retained.len(),
                1,
                "Read rotation cannot evict Write identity"
            );
            assert_eq!(state.read_requests.0.len(), FILE_RETRY_WINDOW);
            assert_eq!(state.hashes.0.len(), FILE_RETRY_WINDOW);
        }
        let recent_conflict = file_call("rotating-read-95", "Read", json!({"file_path":path}));
        let mut recent_ctx = ToolExecutionContext::none(&recent_conflict.id);
        recent_ctx.session_id = Some(&child.id);
        assert!(resources
            .scope(executor.execute_with_context_outcome(&recent_conflict, recent_ctx))
            .await
            .unwrap_err()
            .to_string()
            .contains("idempotency_conflict"));
        let changed = file_call(
            "write",
            "Write",
            json!({"file_path":path,"content":"changed"}),
        );
        assert!(resources
            .scope(executor.execute_with_context_outcome(&changed, ctx))
            .await
            .unwrap_err()
            .to_string()
            .contains("idempotency_conflict"));
        let read = file_call("read", "Read", json!({"file_path":path}));
        let mut read_ctx = ToolExecutionContext::none(&read.id);
        read_ctx.session_id = Some(&child.id);
        let result = resources
            .scope(executor.execute_with_context_outcome(&read, read_ctx))
            .await
            .unwrap();
        let reply: FileReply = serde_json::from_str(&result.into_tool_result().result).unwrap();
        assert_eq!(reply.content.as_deref(), Some("artifact"));
        assert_eq!(reply.sha256, first.sha256);
        let replay = resources
            .scope(executor.execute_with_context_outcome(&call, ctx))
            .await
            .unwrap();
        let replay: FileReply = serde_json::from_str(&replay.into_tool_result().result).unwrap();
        assert_eq!(
            replay, first,
            "Write retry retains its original hash despite many Reads and a fresh source hash"
        );
        gate.0.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(resources
            .scope(executor.execute_with_context_outcome(&read, read_ctx))
            .await
            .unwrap_err()
            .to_string()
            .contains("policy denied"));
        gate.0.store(false, std::sync::atomic::Ordering::SeqCst);
        let outside = workspace.parent().unwrap().join("outside.txt");
        let denied = file_call(
            "outside",
            "Write",
            json!({"file_path":outside,"content":"escape"}),
        );
        let mut denied_ctx = ToolExecutionContext::none(&denied.id);
        denied_ctx.session_id = Some(&child.id);
        assert!(resources
            .scope(executor.execute_with_context_outcome(&denied, denied_ctx))
            .await
            .is_err());
        assert!(!outside.exists());
        resources.close_and_drain().await.unwrap();
    }

    #[tokio::test]
    async fn local_files_require_exact_resource_birth_run_and_ceiling() {
        let (_dir, service, child, workspace) = local_file_fixture();
        let executor = LocalFileExecutor::new(
            Arc::new(Gate(std::sync::atomic::AtomicBool::new(false))),
            service,
            child.clone(),
            "run".into(),
            &["Task".into(), "Read".into()],
        )
        .unwrap();
        let call = file_call(
            "write",
            "Write",
            json!({"file_path":workspace.join("denied"),"content":"denied"}),
        );
        let mut ctx = ToolExecutionContext::none(&call.id);
        ctx.session_id = Some(&child.id);
        let resources = bamboo_tools::LocalTaskResources::new(&child.id, "run", child.created_at);
        assert!(matches!(
            resources
                .scope(executor.execute_with_context_outcome(&call, ctx))
                .await,
            Err(ToolError::NotFound(_))
        ));
        let read = file_call(
            "read",
            "Read",
            json!({"file_path":workspace.join("denied")}),
        );
        let mut ctx = ToolExecutionContext::none(&read.id);
        ctx.session_id = Some(&child.id);
        assert!(executor
            .execute_with_context_outcome(&read, ctx)
            .await
            .unwrap_err()
            .to_string()
            .contains("owned execution scope"));
        for wrong in [
            bamboo_tools::LocalTaskResources::new(&child.id, "wrong-run", child.created_at),
            bamboo_tools::LocalTaskResources::new(
                &child.id,
                "run",
                child.created_at + chrono::Duration::seconds(1),
            ),
            bamboo_tools::LocalTaskResources::new("another-child", "run", child.created_at),
        ] {
            assert!(wrong
                .scope(executor.execute_with_context_outcome(&read, ctx))
                .await
                .unwrap_err()
                .to_string()
                .contains("resource identity changed"));
            wrong.close_and_drain().await.unwrap();
        }
        resources.close_and_drain().await.unwrap();
        assert!(!workspace.join("denied").exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_read_pages_consume_large_source_with_full_hash_and_owned_scope() {
        let (_dir, service, child, workspace) = local_file_fixture();
        let source = "const sectionId = \"分组🌿\";\n".repeat(5000);
        let path = workspace.join("large-source.tsx");
        std::fs::write(&path, &source).unwrap();
        let before = service.published().unwrap().1.seq;
        let executor = LocalFileExecutor::new(
            Arc::new(Gate(std::sync::atomic::AtomicBool::new(false))),
            service.clone(),
            child.clone(),
            "run".into(),
            &["Task".into(), "Read".into()],
        )
        .unwrap();
        let resources = bamboo_tools::LocalTaskResources::new(&child.id, "run", child.created_at);
        let mut arguments = json!({"file_path":path});
        let mut content = String::new();
        let mut calls = 0;
        loop {
            let call = file_call(&format!("page-{calls}"), "Read", arguments);
            let mut ctx = ToolExecutionContext::none(&call.id);
            ctx.session_id = Some(&child.id);
            let result = resources
                .scope(executor.execute_with_context_outcome(&call, ctx))
                .await
                .unwrap()
                .into_tool_result();
            let reply: FileReply = serde_json::from_str(&result.result).unwrap();
            assert_eq!(
                reply.sha256,
                bamboo_tickets::content_hash(source.as_bytes())
            );
            let page = reply.page.unwrap();
            content.push_str(reply.content.as_deref().unwrap());
            calls += 1;
            if let Some(next) = page.next_offset_bytes {
                arguments =
                    json!({"file_path":path,"offset_bytes":next,"expected_sha256":reply.sha256});
            } else {
                assert!(page.eof);
                break;
            }
        }
        assert!(calls > 1);
        assert_eq!(content, source);
        assert_eq!(service.published().unwrap().1.seq, before);
        resources.close_and_drain().await.unwrap();
    }

    #[test]
    fn read_page_request_codec_keeps_strict_types_and_legacy_file_path_only_input() {
        let request = |arguments| FileRequest {
            tool: "Read".into(),
            arguments,
            expected_sha256: None,
        };
        assert!(matches!(
            operation(&request(json!({"file_path":"/source"})), ReadMode::Paged).unwrap(),
            FileOperation::ReadPage {
                offset_bytes: 0,
                max_bytes: 12000,
                expected_sha256: None,
                ..
            }
        ));
        for args in [
            json!({"file_path":"/source","offset_bytes":-1}),
            json!({"file_path":"/source","max_bytes":1.5}),
            json!({"file_path":"/source","offset":1}),
            json!({"file_path":"/source","expected_sha256":true}),
        ] {
            assert!(operation(&request(args), ReadMode::Paged).is_err());
        }
        assert!(matches!(
            operation(&request(json!({"file_path":"/source"})), ReadMode::Whole).unwrap(),
            FileOperation::Read { .. }
        ));
        for args in [
            json!({"file_path":"/source","offset_bytes":0}),
            json!({"file_path":"/source","max_bytes":12000}),
            json!({"file_path":"/source","expected_sha256":null}),
            json!({"file_path":"/source","local":true}),
            json!({"file_path":"/source","paged":true}),
        ] {
            assert!(operation(&request(args), ReadMode::Whole).is_err());
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn remote_read_rejects_paging_before_bridge_and_at_the_host() {
        let (_dir, service, child, workspace) = local_file_fixture();
        let tools = ["Task".into(), "Read".into()];
        let (bridge, mut requests) = HostBridge::channel();
        let remote = RemoteFileExecutor::new(
            Arc::new(Gate(std::sync::atomic::AtomicBool::new(false))),
            bridge,
            child.id.clone(),
            &tools,
        )
        .unwrap();
        let path = workspace.join("small.txt");
        std::fs::write(&path, "complete source").unwrap();
        let request = |arguments| json!({(TICKET_FILE_ACTION):{"tool":"Read","arguments":arguments,"expected_sha256":null}});
        let before = service.published().unwrap().1.seq;
        let reply = apply_host_file_request(
            &service,
            &child,
            "run",
            &request(json!({"file_path":path})),
            "whole",
            &tools,
        )
        .unwrap();
        assert_eq!(reply.content.as_deref(), Some("complete source"));
        assert!(reply.page.is_none());
        for (index, fields) in [
            json!({"offset_bytes":0}),
            json!({"max_bytes":12000}),
            json!({"expected_sha256":null}),
            json!({"local":true}),
            json!({"paged":true}),
            json!({"read_only":true}),
        ]
        .into_iter()
        .enumerate()
        {
            let mut arguments = fields;
            arguments["file_path"] = json!(path);
            let id = format!("unsupported-page-{index}");
            let call = file_call(&id, "Read", arguments.clone());
            let mut ctx = ToolExecutionContext::none(&call.id);
            ctx.session_id = Some(&child.id);
            assert!(remote
                .execute_with_context_outcome(&call, ctx)
                .await
                .is_err());
            assert!(
                requests.try_recv().is_err(),
                "unsupported paging must not consume a Host callback"
            );
            assert!(apply_host_file_request(
                &service,
                &child,
                "run",
                &request(arguments),
                &id,
                &tools
            )
            .is_err());
        }
        let large = workspace.join("large.txt");
        std::fs::write(&large, vec![b'x'; 600_000]).unwrap();
        assert!(
            apply_host_file_request(
                &service,
                &child,
                "run",
                &request(json!({"file_path":large})),
                "oversized-whole",
                &tools
            )
            .is_err(),
            "remote must reject an unsupported whole source without a partial result"
        );
        assert_eq!(service.published().unwrap().1.seq, before);
    }

    #[tokio::test]
    async fn dropped_local_file_awaiter_cannot_detach_blocking_mutation() {
        let resources = bamboo_tools::LocalTaskResources::new("child", "run", chrono::Utc::now());
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (finish_tx, finish_rx) = std::sync::mpsc::channel();
        let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let completion = completed.clone();
        let owned = resources.clone();
        let waiter = tokio::spawn(async move {
            run_owned_file_request(owned, move || {
                started_tx.send(()).unwrap();
                finish_rx.recv().unwrap();
                completion.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(FileReply {
                    content: None,
                    sha256: "a".repeat(64),
                    artifact: None,
                    page: None,
                })
            })
            .await
        });
        started_rx.await.unwrap();
        waiter.abort();
        let _ = waiter.await;
        let draining = resources.clone();
        let drain = tokio::spawn(async move { draining.close_and_drain().await });
        tokio::task::yield_now().await;
        assert!(!drain.is_finished());
        assert!(!completed.load(std::sync::atomic::Ordering::SeqCst));
        finish_tx.send(()).unwrap();
        drain.await.unwrap().unwrap();
        assert!(completed.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn only_local_ticket_workers_retain_the_proven_child_message_port() {
        use crate::session_app::approval_replay::framework_fixture::FixtureTools;
        let (_dir, service, child, _workspace) = local_file_fixture();
        let tools = ["Task".into(), "Read".into(), "Write".into()];
        let inner = FixtureTools::new(&["session_message", "session_history", "spawn_session"]);
        let local =
            LocalFileExecutor::new(inner.clone(), service, child.clone(), "run".into(), &tools)
                .unwrap();
        let (bridge, _requests) = HostBridge::channel();
        let remote =
            RemoteFileExecutor::new(inner.clone(), bridge, child.id.clone(), &tools).unwrap();
        assert_eq!(local.list_tools().len(), 1);
        assert_eq!(local.list_tools()[0].function.name, "session_message");
        assert!(local
            .framework_session_tool_for_exact("session_message")
            .is_some());
        assert!(!local.owns_exact_tool("session_history"));
        assert!(!local.owns_exact_tool("spawn_session"));
        assert!(remote.list_tools().is_empty());

        let resources = bamboo_tools::LocalTaskResources::new(&child.id, "run", child.created_at);
        let call = file_call("peers", "session_message", json!({"action":"list_targets"}));
        let mut ctx = ToolExecutionContext::none(&call.id);
        ctx.session_id = Some(&child.id);
        assert!(remote
            .execute_with_context_outcome(&call, ctx)
            .await
            .is_err());
        assert!(local
            .execute_with_context_outcome(&call, ctx)
            .await
            .is_err());
        resources
            .scope(local.execute_with_context_outcome(&call, ctx))
            .await
            .unwrap();
        inner
            .proofs_enabled
            .store(false, std::sync::atomic::Ordering::SeqCst);
        assert!(local.list_tools().is_empty());
        assert!(resources
            .scope(local.execute_with_context_outcome(&call, ctx))
            .await
            .is_err());
        assert_eq!(inner.invocations(), ["session_message"]);
        resources.close_and_drain().await.unwrap();
    }

    #[test]
    fn local_paging_and_remote_whole_reads_keep_the_same_tool_ceiling() {
        let (_dir, service, child, _workspace) = local_file_fixture();
        let tools = ["Task".into(), "Read".into(), "Write".into()];
        let inner: Arc<dyn ToolExecutor> =
            Arc::new(Gate(std::sync::atomic::AtomicBool::new(false)));
        let local =
            LocalFileExecutor::new(inner.clone(), service, child.clone(), "run".into(), &tools)
                .unwrap();
        let (bridge, _requests) = HostBridge::channel();
        let remote = RemoteFileExecutor::new(inner, bridge, child.id, &tools).unwrap();
        for name in ["Write", "Task"] {
            let find = |schemas: Vec<ToolSchema>| {
                schemas
                    .into_iter()
                    .find(|s| s.function.name == name)
                    .unwrap()
            };
            assert_eq!(
                serde_json::to_value(find(local.list_tools())).unwrap(),
                serde_json::to_value(find(remote.list_tools())).unwrap()
            );
        }
        assert_eq!(local.list_tools().len(), 3);
        assert_eq!(remote.list_tools().len(), 3);
        assert!(!local.owns_exact_tool("Bash"));
        assert!(!remote.owns_exact_tool("Bash"));
        assert!(local.exact_tool_owner("Read").is_some());
        assert!(local.exact_tool_owner("Write").is_some());
        let read = local
            .list_tools()
            .into_iter()
            .find(|schema| schema.function.name == "Read")
            .unwrap();
        assert_eq!(read.function.parameters["additionalProperties"], false);
        assert_eq!(read.function.parameters["required"], json!(["file_path"]));
        assert!(read.function.parameters["properties"]
            .get("offset_bytes")
            .is_some());
        let read = remote
            .list_tools()
            .into_iter()
            .find(|s| s.function.name == "Read")
            .unwrap();
        assert_eq!(
            read.function.parameters["properties"],
            json!({"file_path":{"type":"string"}})
        );
        assert_eq!(read.function.parameters["additionalProperties"], false);
    }
}

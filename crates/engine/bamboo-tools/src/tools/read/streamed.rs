//! Private first pass of a native file Read. The ordinary executor owns
//! dispatch, the second byte comparison, publication and the write baseline.
use super::{read_tracker, render_read, ReadArgs, ReadTool};
use bamboo_agent_core::{ToolCall, ToolExecutionContext, ToolOutcome, ToolResult};
use bamboo_domain::SessionCallerReference;
use std::{future::Future, io::Read, path::Path, sync::Arc};

const MAX_BYTES: u64 = 256 * 1024;

/// Bound to a single request. Never stored on Session or cloned into a retry.
pub struct PreparedRead {
    caller: SessionCallerReference,
    call: ToolCall,
    args: serde_json::Value,
    path: String,
    file: read_tracker::StableFileRead,
    result: ToolResult,
}

tokio::task_local! {
    static READS: Vec<Arc<PreparedRead>>;
}

impl PreparedRead {
    /// Runs only after the private permission pass. Reject noncanonical paths,
    /// special files, oversized files and paths outside the admitted workspace.
    pub async fn prepare(
        caller: SessionCallerReference,
        workspace: String,
        call: ToolCall,
        args: serde_json::Value,
    ) -> Option<Arc<Self>> {
        // Deserializing the original bytes rejects duplicate file_path fields.
        if call.function.name != "Read"
            || !args
                .as_object()?
                .keys()
                .all(|k| matches!(k.as_str(), "file_path" | "limit" | "offset"))
        {
            return None;
        }
        let parsed: ReadArgs = serde_json::from_str(&call.function.arguments).ok()?;
        let path = parsed.file_path.trim().to_owned();
        let target = Path::new(&path);
        if !target.is_absolute()
            || ReadTool::is_blocked_device_path(target)
            || !target.starts_with(&workspace)
            || Path::new(&workspace).parent().is_none()
            || target.starts_with("/proc")
            || target.starts_with("/sys")
            || target.starts_with("/dev")
        {
            return None;
        }
        tokio::task::spawn_blocking(move || {
            let root = Path::new(&workspace);
            let target = Path::new(&path);
            if std::fs::canonicalize(target).ok()? != target || !std::fs::symlink_metadata(target).ok()?.is_file() {
                return None;
            }
            let dir = cap_std::fs::Dir::open_ambient_dir(root, cap_std::ambient_authority()).ok()?;
            let mut options = cap_std::fs::OpenOptions::new();
            options.read(true);
            #[cfg(unix)]
            {
                use cap_std::fs::OpenOptionsExt;
                options.custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW);
            }
            let handle = dir.open_with(target.strip_prefix(root).ok()?, &options).ok()?.into_std();
            let before = handle.metadata().ok()?;
            if !before.is_file() || before.len() > MAX_BYTES { return None; }
            tracing::debug!(target:"bamboo.session_persistence", phase="stream_read_started", call_id=%call.id, "Reading private tool input");
            let mut bytes = Vec::with_capacity(before.len() as usize);
            handle.take(MAX_BYTES+1).read_to_end(&mut bytes).ok()?;
            if bytes.len() as u64 != before.len() { return None; }
            let result = render_read(&parsed, &bytes);
            let file = read_tracker::StableFileRead::from_bytes(&before, bytes);
            Some(Arc::new(Self { caller, call, args, path, file, result }))
        }).await.ok()?
    }

    /// Install only exact, unique calls from the accepted read-only response.
    pub async fn scope<F: Future>(
        reads: &[Arc<Self>],
        caller: &SessionCallerReference,
        calls: &[ToolCall],
        future: F,
    ) -> F::Output {
        if reads.is_empty() || !calls.iter().all(|c| c.function.name == "Read") {
            return future.await;
        }
        let matching = reads
            .iter()
            .filter(|r| {
                &r.caller == caller
                    && calls.iter().filter(|c| c.id == r.call.id).count() == 1
                    && calls.contains(&r.call)
            })
            .cloned()
            .collect();
        READS.scope(matching, future).await
    }

    pub(crate) fn matching(
        call: &ToolCall,
        args: &serde_json::Value,
        ctx: &ToolExecutionContext<'_>,
    ) -> Option<Arc<Self>> {
        if ctx.plan_read_only || !(ctx.auto_approve_permissions || ctx.bypass_permissions) {
            return None;
        }
        READS
            .try_with(|reads| {
                reads
                    .iter()
                    .find(|r| {
                        &r.call == call
                            && &r.args == args
                            && Some(r.caller.session_id.as_str()) == ctx.session_id
                            && ctx.tool_call_id == call.id
                    })
                    .cloned()
            })
            .ok()
            .flatten()
    }

    pub(crate) async fn finish(self: Arc<Self>) -> Option<ToolOutcome> {
        let read = self.clone();
        // Same two-pass contract as stable_read, even if the mtime was restored.
        tokio::task::spawn_blocking(move || {
            let current =
                || std::fs::metadata(&read.path).is_ok_and(|m| read.file.matches_metadata(&m));
            (current()
                && read_tracker::matches_bounded(&read.path, read.file.bytes(), MAX_BYTES).ok()?
                && current())
            .then_some(())
        })
        .await
        .ok()??;
        read_tracker::mark_stable_read(&self.caller.session_id, &self.path, &self.file).await;
        tracing::debug!(target:"bamboo.session_persistence",phase="stream_read_adopted",call_id=%self.call.id, "Validated private Read at dispatch");
        Some(ToolOutcome::Completed(self.result.clone()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_agent_core::{Session, ToolExecutor};

    fn call(path: &Path) -> ToolCall {
        ToolCall {
            id: "private".into(),
            tool_type: "function".into(),
            function: bamboo_domain::FunctionCall {
                name: "Read".into(),
                arguments: serde_json::json!({"file_path":path}).to_string(),
            },
        }
    }

    async fn stage(
        root: &Path,
        call: &ToolCall,
        caller: &SessionCallerReference,
    ) -> Option<Arc<PreparedRead>> {
        PreparedRead::prepare(
            caller.clone(),
            root.to_str()?.to_owned(),
            call.clone(),
            serde_json::from_str(&call.function.arguments).ok()?,
        )
        .await
    }

    #[tokio::test]
    async fn streamed_read_requires_exact_admission_and_rechecks_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let file = root.join("private");
        let path = file.to_str().unwrap();
        std::fs::write(path, b"old").unwrap();
        let session = Session::new("private-stale", "model");
        let caller = SessionCallerReference::from(&session);
        let original = call(&file);
        let read = stage(&root, &original, &caller).await.unwrap();
        assert!(!read_tracker::has_read(&session.id, path).await);
        let reads = [read.clone()];
        let mut changed = original.clone();
        changed.function.arguments.push(' ');
        let mut effect = original.clone();
        effect.function.name = "Write".into();
        let mut stale = caller.clone();
        stale.root_tool_authority_revision += 1;
        let ctx = ToolExecutionContext {
            session_id: Some(&session.id),
            bypass_permissions: true,
            ..ToolExecutionContext::none(&original.id)
        };
        for (owner, calls) in [
            (&caller, vec![changed]),
            (&caller, vec![original.clone(), effect]),
            (&caller, vec![original.clone(), original.clone()]),
            (&stale, vec![original.clone()]),
        ] {
            PreparedRead::scope(&reads, owner, &calls, async {
                assert!(PreparedRead::matching(&original, &read.args, &ctx).is_none());
            })
            .await;
        }
        let mtime = std::fs::metadata(path).unwrap().modified().unwrap();
        std::fs::write(path, b"new").unwrap();
        std::fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(mtime)
            .unwrap();
        assert!(read.clone().finish().await.is_none());
        assert!(!read_tracker::has_read(&session.id, path).await);
        let native = crate::BuiltinToolExecutor::new();
        let result = PreparedRead::scope(
            &reads,
            &caller,
            std::slice::from_ref(&original),
            native.execute_exact_with_context_outcome(&original, "Read", ctx),
        )
        .await
        .unwrap();
        let ToolOutcome::Completed(result) = result else {
            panic!("expected Read")
        };
        assert_eq!(result.result.trim(), "1\tnew");
        assert!(read_tracker::has_read(&session.id, path).await);
    }

    #[tokio::test]
    async fn streamed_read_is_bounded_private_and_cannot_escape_the_workspace() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let workspace = root.join("work");
        std::fs::create_dir(&workspace).unwrap();
        let caller = SessionCallerReference::from(&Session::new("private-bound", "model"));
        let outside = root.join("outside");
        std::fs::write(&outside, "secret").unwrap();
        let big = workspace.join("big");
        std::fs::File::create(&big)
            .unwrap()
            .set_len(MAX_BYTES + 1)
            .unwrap();
        for path in [&workspace, &outside, &big, &workspace.join("../outside")] {
            assert!(stage(&workspace, &call(path), &caller).await.is_none());
        }
        #[cfg(unix)]
        {
            let link = workspace.join("link");
            std::os::unix::fs::symlink(&outside, &link).unwrap();
            assert!(stage(&workspace, &call(&link), &caller).await.is_none());
        }
        let file = workspace.join("inside");
        std::fs::write(&file, "ok").unwrap();
        let original = call(&file);
        let prepared = stage(&workspace, &original, &caller).await.unwrap();
        let path = file.to_str().unwrap();
        assert!(!read_tracker::has_read(&caller.session_id, path).await);
        assert!(prepared.finish().await.is_some());
        assert!(read_tracker::has_read(&caller.session_id, path).await);
    }
}

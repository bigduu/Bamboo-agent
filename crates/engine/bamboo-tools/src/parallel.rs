//! Calls reserve their resources in request order. Only the execution future
//! owns the sender, so completion, cancellation and timeout all release it.
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use futures::stream::{FuturesOrdered, StreamExt};
use tokio::sync::watch;

use crate::orchestrator::ToolMutability;
use bamboo_agent_core::{ToolCall, ToolError, ToolExecutionContext, ToolExecutor, ToolResult};

#[derive(Debug, PartialEq)]
pub enum Access {
    Read(PathBuf),
    Write(PathBuf),
    WorkspaceRead,
    Independent,
    Exclusive,
}

impl Access {
    /// A name alone never grants a custom executor parallel write access.
    pub async fn native_file(executor: &dyn ToolExecutor, call: &ToolCall) -> Option<Self> {
        let name = call.function.name.as_str();
        if !matches!(name, "Read" | "Edit" | "Write")
            || !executor
                .exact_tool_owner(name)?
                .local_tool_is_native_builtin(name)
        {
            return None;
        }
        let args = serde_json::from_str::<serde_json::Value>(&call.function.arguments).ok()?;
        let path = args.get("file_path")?.as_str()?.trim();
        if !Path::new(path).is_absolute()
            || Path::new(path)
                .components()
                .any(|c| c == std::path::Component::ParentDir)
        {
            return None;
        }
        let key = file_key(path).await;
        Some(if name == "Read" {
            Self::Read(key)
        } else {
            Self::Write(key)
        })
    }

    fn conflicts(&self, other: &Self) -> bool {
        use Access::*;
        match (self, other) {
            (Exclusive, _) | (_, Exclusive) => true,
            (Write(a), Read(b) | Write(b)) | (Read(b), Write(a)) => {
                a.starts_with(b) || b.starts_with(a)
            }
            (WorkspaceRead, Write(_)) | (Write(_), WorkspaceRead) => true,
            _ => false,
        }
    }
}

async fn file_key(path: &str) -> PathBuf {
    let path = crate::tools::read_tracker::normalize_path(path).await;
    #[cfg(any(windows, target_os = "macos"))]
    let path = path.to_lowercase();
    path.into()
}

/// Independent sessions do not share a dispatch queue. Protect only the
/// compare-and-replace interval across callers in the same process.
pub(crate) async fn reserve_replacement(path: &Path) -> impl Drop + use<> {
    static WRITERS: std::sync::LazyLock<Mutex<Reservations>> =
        std::sync::LazyLock::new(Default::default);
    let access = Access::Write(file_key(&path.to_string_lossy()).await);
    let reservation = WRITERS.lock().unwrap().reserve(access);
    reservation.await
}

#[derive(Default)]
pub struct Reservations(Vec<(Access, watch::Receiver<()>)>);

impl Reservations {
    /// Register synchronously, before polling any executor. A queued writer
    /// also blocks later conflicting readers, without holding a worker slot.
    pub fn reserve(
        &mut self,
        access: Access,
    ) -> impl std::future::Future<Output = impl Drop> + use<> {
        self.0.retain(|(_, done)| done.has_changed().is_ok());
        let predecessors: Vec<_> = self
            .0
            .iter()
            .filter(|(prior, _)| access.conflicts(prior))
            .map(|(_, done)| done.clone())
            .collect();
        let (release, done) = watch::channel(());
        self.0.push((access, done));
        async move {
            for mut done in predecessors {
                let _ = done.changed().await;
            }
            release
        }
    }
}

#[derive(Clone)]
pub struct ToolCallRuntime {
    executor: Arc<dyn ToolExecutor>,
    reservations: Arc<Mutex<Reservations>>,
}

/// Result of a tool call execution with timing metadata.
#[derive(Debug)]
pub struct ToolCallResult {
    pub call_id: String,
    pub tool_name: String,
    pub result: Result<ToolResult, ToolError>,
    pub elapsed_ms: u64,
    pub was_parallel: bool,
}

impl ToolCallRuntime {
    /// Create a new runtime wrapping the given executor.
    pub fn new(executor: Arc<dyn ToolExecutor>) -> Self {
        Self {
            executor,
            reservations: Default::default(),
        }
    }

    /// Determine if a tool supports parallel execution.
    pub fn supports_parallel(executor: &Arc<dyn ToolExecutor>, call: &ToolCall) -> bool {
        // Compute mutability + concurrency-safety together so the executor parses
        // the call's arguments once instead of once per classification (issue #17).
        let (mutability, concurrency_safe) = executor.call_parallel_classification(call);
        mutability == ToolMutability::ReadOnly && concurrency_safe
    }

    async fn schedule<'a>(
        &'a self,
        call: ToolCall,
        ctx: ToolExecutionContext<'a>,
    ) -> impl std::future::Future<Output = ToolCallResult> + 'a {
        let parallel = Self::supports_parallel(&self.executor, &call);
        let interactive =
            ctx.plan_read_only || !(ctx.auto_approve_permissions || ctx.bypass_permissions);
        let access = if !parallel && interactive {
            Access::Exclusive
        } else {
            Access::native_file(self.executor.as_ref(), &call)
                .await
                .unwrap_or(if parallel {
                    Access::WorkspaceRead
                } else {
                    Access::Exclusive
                })
        };
        let parallel = access != Access::Exclusive;
        let reservation = self.reservations.lock().unwrap().reserve(access);
        async move {
            let started = Instant::now();
            let _guard = reservation.await;
            let result = self.executor.execute_with_context(&call, ctx).await;
            ToolCallResult {
                call_id: call.id,
                tool_name: call.function.name.trim().to_string(),
                result,
                elapsed_ms: started.elapsed().as_millis() as u64,
                was_parallel: parallel,
            }
        }
    }

    pub async fn execute(&self, call: &ToolCall, ctx: ToolExecutionContext<'_>) -> ToolCallResult {
        self.schedule(call.clone(), ctx).await.await
    }

    /// Preserve request order at the API boundary only.
    pub async fn execute_batch(
        &self,
        calls: Vec<(ToolCall, ToolExecutionContext<'_>)>,
    ) -> Vec<ToolCallResult> {
        let mut pending = FuturesOrdered::new();
        for (call, ctx) in calls {
            pending.push_back(self.schedule(call, ctx).await);
        }
        pending.collect().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use bamboo_agent_core::{FunctionCall, ToolSchema};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    fn make_call(name: &str) -> ToolCall {
        ToolCall {
            id: format!("call_{}", name),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: name.to_string(),
                arguments: "{}".to_string(),
            },
        }
    }

    struct CountingExecutor {
        call_count: AtomicUsize,
        max_concurrent: Arc<std::sync::Mutex<usize>>,
        current_concurrent: Arc<AtomicUsize>,
        delay: Duration,
    }

    impl CountingExecutor {
        fn new(delay: Duration) -> Self {
            Self {
                call_count: AtomicUsize::new(0),
                max_concurrent: Arc::new(std::sync::Mutex::new(0)),
                current_concurrent: Arc::new(AtomicUsize::new(0)),
                delay,
            }
        }
    }

    #[async_trait]
    impl ToolExecutor for CountingExecutor {
        async fn execute(&self, _call: &ToolCall) -> Result<ToolResult, ToolError> {
            self.execute_with_context(_call, ToolExecutionContext::none("test"))
                .await
        }

        async fn execute_with_context(
            &self,
            _call: &ToolCall,
            _ctx: ToolExecutionContext<'_>,
        ) -> Result<ToolResult, ToolError> {
            self.call_count.fetch_add(1, Ordering::SeqCst);

            // Track concurrency
            let current = self.current_concurrent.fetch_add(1, Ordering::SeqCst) + 1;
            {
                let mut max = self.max_concurrent.lock().unwrap();
                if current > *max {
                    *max = current;
                }
            }

            if self.delay > Duration::ZERO {
                tokio::time::sleep(self.delay).await;
            }

            self.current_concurrent.fetch_sub(1, Ordering::SeqCst);

            Ok(ToolResult {
                success: true,
                result: "ok".to_string(),
                display_preference: None,
                images: Vec::new(),
            })
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            vec![]
        }
    }

    #[tokio::test]
    async fn conflicts_wait_in_order_but_unrelated_files_can_finish_first() {
        let mut queue = Reservations::default();
        let read = |p: &str| Access::Read(p.into());
        let write = |p: &str| Access::Write(p.into());
        let first = queue.reserve(read("/a")).await;
        let second = queue.reserve(read("/a")).await;
        let writer = queue.reserve(write("/a"));
        let later = queue.reserve(read("/a"));
        let sibling = queue.reserve(write("/b"));
        tokio::pin!(writer, later, sibling);
        assert!(futures::poll!(&mut writer).is_pending());
        assert!(futures::poll!(&mut later).is_pending());
        assert!(futures::poll!(&mut sibling).is_ready());
        drop(first);
        assert!(futures::poll!(&mut writer).is_pending());
        drop(second);
        let active = writer.await;
        assert!(futures::poll!(&mut later).is_pending());
        drop(active);
        assert!(futures::poll!(&mut later).is_ready());
    }

    #[tokio::test]
    async fn cancelled_waiter_does_not_strand_or_unblock_the_wrong_successor() {
        let mut queue = Reservations::default();
        let active = queue.reserve(Access::Read("/dir".into())).await;
        let cancelled = queue.reserve(Access::Write("/dir/file".into()));
        let next = queue.reserve(Access::Write("/dir/file".into()));
        let scan = queue.reserve(Access::WorkspaceRead);
        tokio::pin!(next, scan);
        drop(cancelled);
        assert!(futures::poll!(&mut next).is_pending());
        drop(active);
        let active = next.await;
        assert!(futures::poll!(&mut scan).is_pending());
        drop(active);
        assert!(futures::poll!(&mut scan).is_ready());
    }

    #[test]
    fn test_supports_parallel() {
        let executor: Arc<dyn ToolExecutor> = Arc::new(CountingExecutor::new(Duration::ZERO));
        assert!(ToolCallRuntime::supports_parallel(
            &executor,
            &make_call("Read")
        ));
        assert!(ToolCallRuntime::supports_parallel(
            &executor,
            &make_call("Grep")
        ));
        assert!(ToolCallRuntime::supports_parallel(
            &executor,
            &make_call("Glob")
        ));
        assert!(!ToolCallRuntime::supports_parallel(
            &executor,
            &make_call("Bash")
        ));
        assert!(!ToolCallRuntime::supports_parallel(
            &executor,
            &make_call("Write")
        ));
        assert!(!ToolCallRuntime::supports_parallel(
            &executor,
            &make_call("Edit")
        ));
    }

    #[tokio::test]
    async fn test_single_call_works() {
        let executor = Arc::new(CountingExecutor::new(Duration::ZERO));
        let runtime = ToolCallRuntime::new(executor.clone());
        let call = make_call("Read");
        let ctx = ToolExecutionContext::none("test");

        let result = runtime.execute(&call, ctx).await;
        assert!(result.result.is_ok());
        assert!(result.was_parallel);
        assert_eq!(result.tool_name, "Read");
        assert_eq!(executor.call_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_mutating_call_is_sequential() {
        let executor = Arc::new(CountingExecutor::new(Duration::ZERO));
        let runtime = ToolCallRuntime::new(executor.clone());
        let call = make_call("Bash");
        let ctx = ToolExecutionContext::none("test");

        let result = runtime.execute(&call, ctx).await;
        assert!(result.result.is_ok());
        assert!(!result.was_parallel);
    }

    #[tokio::test]
    async fn test_parallel_reads_are_concurrent() {
        let executor = Arc::new(CountingExecutor::new(Duration::from_millis(50)));
        let runtime = ToolCallRuntime::new(executor.clone());

        // Execute 3 reads concurrently
        let handles: Vec<_> = (0..3)
            .map(|_| {
                let rt = runtime.clone();
                let call = make_call("Read");
                tokio::spawn(
                    async move { rt.execute(&call, ToolExecutionContext::none("test")).await },
                )
            })
            .collect();

        let results: Vec<_> = futures::future::join_all(handles)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();

        // All should succeed
        assert!(results.iter().all(|r| r.result.is_ok()));
        assert!(results.iter().all(|r| r.was_parallel));

        // Max concurrency should be > 1 (parallel execution)
        let max_conc = *executor.max_concurrent.lock().unwrap();
        assert!(
            max_conc >= 2,
            "Expected parallel execution, got max_concurrent={}",
            max_conc
        );
    }

    #[tokio::test]
    async fn test_batch_empty() {
        let executor: Arc<dyn ToolExecutor> = Arc::new(CountingExecutor::new(Duration::ZERO));
        let runtime = ToolCallRuntime::new(executor);
        let results = runtime.execute_batch(vec![]).await;
        assert!(results.is_empty());
    }

    #[tokio::test]
    async fn test_batch_mixed() {
        let executor: Arc<dyn ToolExecutor> = Arc::new(CountingExecutor::new(Duration::ZERO));
        let runtime = ToolCallRuntime::new(executor);

        let calls: Vec<_> = vec![
            (make_call("Read"), ToolExecutionContext::none("test")),
            (make_call("Grep"), ToolExecutionContext::none("test")),
            (make_call("Bash"), ToolExecutionContext::none("test")), // barrier
            (make_call("Glob"), ToolExecutionContext::none("test")),
        ];

        let results = runtime.execute_batch(calls).await;
        assert_eq!(results.len(), 4);
        assert!(results.iter().all(|r| r.result.is_ok()));
    }
}

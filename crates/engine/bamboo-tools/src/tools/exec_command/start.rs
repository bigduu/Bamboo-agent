//! Host observation after permissions, validation and workdir resolution.
//! Neither tool arguments nor the returned shell text carry the observer.
use async_trait::async_trait;
use bamboo_agent_core::ToolCtx;
use std::{future::Future, path::Path, pin::Pin, sync::Arc};

#[async_trait]
pub trait StartObserver: Send + Sync {
    async fn before_spawn(&self, ctx: &ToolCtx, command: &str, directory: &Path);
}

tokio::task_local! {
    static OBSERVER: Arc<dyn StartObserver>;
}

/// Each observer must check the execution identity and bound its own latency.
/// A call with no applicable observer preserves any outer observation.
/// Erase the nested task-local type at the dispatch boundary. Keeping it
/// inside the runner future exceeds the normal Send solver recursion limit.
pub fn with_start_observer<'a, F: Future + Send + 'a>(
    observer: Option<Arc<dyn StartObserver>>,
    dispatch: F,
) -> Pin<Box<dyn Future<Output = F::Output> + Send + 'a>> {
    match observer {
        Some(observer) => Box::pin(OBSERVER.scope(observer, dispatch)),
        None => Box::pin(dispatch),
    }
}

pub(crate) fn current_start_observer() -> Option<Arc<dyn StartObserver>> {
    OBSERVER.try_with(Arc::clone).ok()
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::tools::exec_command::ExecCommandTool;
    use bamboo_agent_core::Tool;

    struct Probe;

    #[async_trait]
    impl StartObserver for Probe {
        async fn before_spawn(&self, ctx: &ToolCtx, command: &str, directory: &Path) {
            assert_eq!(ctx.tool_call_id.as_ref(), "call");
            assert_eq!(command, "test -f observed");
            std::fs::write(directory.join("observed"), b"ok").unwrap();
        }
    }

    #[tokio::test]
    async fn observer_sees_only_validated_native_start_before_execution() {
        let tmp = tempfile::tempdir().unwrap();
        let mut ctx = ToolCtx::none("call");
        ctx.session_id = Some(Arc::from("native-start-observation"));
        bamboo_agent_core::workspace_state::publish_resolved_workspace(
            ctx.session_id().unwrap(),
            tmp.path().canonicalize().unwrap(),
        );
        let observer: Arc<dyn StartObserver> = Arc::new(Probe);
        with_start_observer(Some(observer), async {
            let invalid = serde_json::json!({"cmd":""});
            assert!(ExecCommandTool.invoke(invalid, ctx.clone()).await.is_err());
            assert!(!tmp.path().join("observed").exists());
            let valid = serde_json::json!({"cmd":"test -f observed"});
            let result = with_start_observer(None, ExecCommandTool.invoke(valid, ctx))
                .await
                .unwrap()
                .into_tool_result();
            let data: serde_json::Value = serde_json::from_str(&result.result).unwrap();
            assert_eq!(data["exit_code"], 0);
        })
        .await;
        assert!(current_start_observer().is_none());
    }
}

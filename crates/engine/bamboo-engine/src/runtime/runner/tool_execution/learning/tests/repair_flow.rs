use super::*;
use bamboo_agent_core::{tools::FunctionCall, ToolExecutionContext};
use bamboo_storage::SessionStoreV2;
use bamboo_tools::tools::exec_command::{with_start_observer, StartObserver};

const CMD: &str = "go test -json -count=1 .";

fn call() -> ToolCall {
    ToolCall {
        id: uuid::Uuid::new_v4().to_string(),
        tool_type: "function".into(),
        function: FunctionCall {
            name: "exec_command".into(),
            arguments: json!({"cmd":CMD,"yield_time_ms":30000}).to_string(),
        },
    }
}

async fn package() -> Fixture {
    let mut f = Fixture::new(Some("first"));
    let package = f.source.0.join("pkg");
    std::fs::create_dir(&package).unwrap();
    f.source = Arc::new(Source(package, Mutex::new(Some("first"))));
    f.config.project_context_resolver =
        Some(Arc::new(ProjectContextResolver::new(f.source.clone())));
    let home = f._tmp.path().join("home");
    f.config.storage = Some(Arc::new(SessionStoreV2::new(home.clone()).await.unwrap()));
    std::fs::write(
        f.source.0.join("go.mod"),
        "module example.test/repair\n\ngo 1.18\n",
    )
    .unwrap();
    std::fs::write(
        f.source.0.join("app_test.go"),
        r#"package repair
import "testing"
func TestWhitespace(t *testing.T){if !accept(" ok "){t.Fatal("valid whitespace")}}
func TestInvalid(t *testing.T){if accept("other"){t.Fatal("invalid value")}}"#,
    )
    .unwrap();
    f
}

async fn new_case(f: &Fixture) -> (Session, PathBuf) {
    let s = f.root().await;
    let file = f
        ._tmp
        .path()
        .join("home/sessions")
        .join(&s.id)
        .join("repair-cases-v1.json");
    (s, file)
}

async fn fixture() -> (Fixture, Session, PathBuf) {
    let f = package().await;
    let (s, file) = new_case(&f).await;
    (f, s, file)
}

fn source(f: &Fixture, correct: bool) {
    let expr = if correct {
        r#"value=="ok" || value==" ok ""#
    } else {
        r#"value=="ok""#
    };
    std::fs::write(
        f.source.0.join("app.go"),
        format!("package repair\nfunc accept(value string)bool{{return {expr}}}"),
    )
    .unwrap();
}

#[tokio::test]
async fn repair_rejects_impostors_missing_receipts_and_scope_changes() {
    let (f, s, file) = fixture().await;
    source(&f, false);
    let mut learning = Learning::default();

    for i in 0..4 {
        let mut result = reply(
            "exec_command",
            json!({"cmd":CMD}),
            json!({"exit_code":1,"status":"completed","output":
        r#"{"Action":"run","Package":"app","Test":"TestWhitespace"}
{"Action":"fail","Package":"app","Test":"TestWhitespace"}
{"Action":"run","Package":"app","Test":"TestInvalid"}
{"Action":"pass","Package":"app","Test":"TestInvalid"}
{"Action":"fail","Package":"app"}"#}),
        );
        let call = call();
        let attempt = Learning::begin_repair(&s, &f.config, &Owner(true), &call)
            .await
            .unwrap();
        if i < 3 {
            let mut ctx = bamboo_agent_core::ToolCtx::none(call.id.as_str());
            ctx.session_id = Some(Arc::from(s.id.as_str()));
            ctx.executing_caller = Some(Arc::new(SessionCallerReference::from(&s)));
            attempt.before_spawn(&ctx, CMD, &f.source.0).await;
        }
        match i {
            0 => {}
            1 => result.post_tool_hook_eligible = false,
            2 => *f.source.1.lock().unwrap() = Some("second"),
            _ => {} // no native spawn, even though the result looks complete
        }
        assert!(learning
            .finish_repair(&s, &f.config, &Owner(i != 0), attempt, &result)
            .await
            .is_none());
        assert!(learning.repair.is_none());
    }
    assert!(!file.exists());
}

#[tokio::test]
#[ignore = "requires local Go and the native shell"]
async fn repair_native_shell_retries_and_restart() {
    let (f, s, file) = fixture().await;
    let tools = bamboo_tools::BuiltinToolExecutor::new();
    let mut learning = Learning::default();
    with_repair_writer(async {
        for (n, correct) in [true, false, true, false, true].into_iter().enumerate() {
            source(&f, correct);
            let call = call();
            let attempt = Learning::begin_repair(&s, &f.config, &Owner(true), &call)
                .await
                .unwrap();
            let ctx = ToolExecutionContext {
                session_id: Some(&s.id),
                bypass_permissions: true,
                ..ToolExecutionContext::none(&call.id)
            };
            let result = with_start_observer(
                Some(attempt.clone()),
                bamboo_agent_core::tools::with_executing_session_caller(
                    Some(Arc::new(SessionCallerReference::from(&s))),
                    tools.execute_with_context(&call, ctx),
                ),
            )
            .await
            .unwrap();
            let raw: Value = serde_json::from_str(&result.result).unwrap();
            assert_eq!(raw["exit_code"], i32::from(!correct), "{raw}");
            let mut outcome = reply(
                "exec_command",
                serde_json::from_str(&call.function.arguments).unwrap(),
                Value::Null,
            );
            outcome.result = Ok(result);
            let saved = learning
                .finish_repair(&s, &f.config, &Owner(true), attempt, &outcome)
                .await;
            assert_eq!(saved.is_some(), n != 0, "{raw}");
            if n < 2 {
                assert!(!file.exists());
            }
        }
    })
    .await;
    assert!(file.exists());
    let home = f._tmp.path().join("home");
    assert_after_reopen(f, s, file, home).await;
}

async fn assert_after_reopen(mut f: Fixture, s: Session, file: PathBuf, home: PathBuf) {
    f.config.storage.take();
    let store = SessionStoreV2::new(home).await.unwrap();
    assert!(store.load_session(&s.id).await.unwrap().is_some());
    let text = std::fs::read_to_string(&file).unwrap();
    let records: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(records["records"].as_array().unwrap().len(), 1);
    for excluded in [
        "TestWhitespace",
        "accept",
        "请运行测试",
        "ok",
        "app.go",
        "first",
    ] {
        assert!(!text.contains(excluded));
    }
    assert!(store.delete_session(&s.id).await.unwrap());
    assert!(!file.exists());
}

/// Keep filesystem and live-session checks in the measurement. Only the shell
/// itself is replayed, so scheduling and compiling Go do not hide host cost.
#[tokio::test]
#[ignore = "local filesystem timing"]
async fn repair_capture_latency() {
    capture_samples(false).await;
}

#[tokio::test]
#[ignore = "local filesystem timing with an existing session store"]
async fn repair_warm_store_latency() {
    capture_samples(true).await;
}

async fn capture_samples(reuse_store: bool) {
    let mut times = vec![];
    let mut committed = vec![];
    let mut f = package().await;
    for i in 0..20 {
        if !reuse_store && i > 0 {
            f = package().await;
        }
        let (s, file) = new_case(&f).await;
        let mut learning = Learning::default();
        let (elapsed, submitted) = with_repair_writer(async {
            let mut elapsed = std::time::Duration::ZERO;
            for correct in [false, true] {
                source(&f, correct);
                let terminal = if correct { "pass" } else { "fail" };
                let events = [
                    json!({"Action":"run","Package":"app","Test":"TestWhitespace"}),
                    json!({"Action":terminal,"Package":"app","Test":"TestWhitespace"}),
                    json!({"Action":"run","Package":"app","Test":"TestInvalid"}),
                    json!({"Action":"pass","Package":"app","Test":"TestInvalid"}),
                    json!({"Action":terminal,"Package":"app"}),
                ]
                .map(|event| event.to_string())
                .join("\n");
                let result = reply(
                    "exec_command",
                    json!({"cmd":CMD}),
                    json!({"exit_code":i32::from(!correct),"status":"completed","output":events}),
                );
                let call = call();
                let start = std::time::Instant::now();
                let attempt = Learning::begin_repair(&s, &f.config, &Owner(true), &call)
                    .await
                    .unwrap();
                let mut ctx = bamboo_agent_core::ToolCtx::none(call.id.as_str());
                ctx.session_id = Some(Arc::from(s.id.as_str()));
                ctx.executing_caller = Some(Arc::new(SessionCallerReference::from(&s)));
                attempt.before_spawn(&ctx, CMD, &f.source.0).await;
                learning
                    .finish_repair(&s, &f.config, &Owner(true), attempt, &result)
                    .await
                    .unwrap();
                elapsed += start.elapsed();
            }
            (elapsed, std::time::Instant::now())
        })
        .await;
        committed.push((elapsed + submitted.elapsed()).as_micros());
        assert!(file.exists());
        times.push(elapsed.as_micros());
    }
    // No simulated next-round delay. Report the full cost when the run
    // ends immediately, including the actual storage barrier.
    committed.sort_unstable();
    eprintln!(
        "repair durable p95={} us, samples={committed:?}",
        committed[18]
    );
    times.sort_unstable();
    eprintln!("repair capture p95={} us, samples={times:?}", times[18]);
}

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

    for i in 0..5 {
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
        if i != 3 {
            let mut ctx = bamboo_agent_core::ToolCtx::none(call.id.as_str());
            ctx.session_id = Some(Arc::from(s.id.as_str()));
            ctx.executing_caller = Some(Arc::new(SessionCallerReference::from(&s)));
            attempt.before_spawn(&ctx, CMD, &f.source.0).await;
        }
        match i {
            0 => {}
            1 => result.post_tool_hook_eligible = false,
            2 => *f.source.1.lock().unwrap() = Some("second"),
            4 => std::fs::write(f.source.0.join("app_test.go"), "package repair").unwrap(),
            _ => {} // no native spawn, even though the result looks complete
        }
        assert!(learning
            .finish_repair(&s, &f.config, &Owner(i != 0), attempt, &result)
            .await
            .is_none());
        assert!(learning.repair.is_none());
    }
    assert!(!file.exists());
    assert!(!file.with_file_name("test-attempts-v1.json").exists());
}

async fn attempts(f: &Fixture, s: &Session) -> Vec<bamboo_domain::storage::TestAttempt> {
    let scope = bamboo_domain::storage::DerivedSessionScope::for_session(s).unwrap();
    f.config
        .storage
        .as_ref()
        .unwrap()
        .load_test_attempts(&scope, f.project.as_str())
        .await
        .unwrap()
}

async fn native_run(
    f: &Fixture,
    s: &Session,
    learning: &mut Learning,
    correct: bool,
) -> (String, bool) {
    source(f, correct);
    run_command(f, s, learning, CMD, i32::from(!correct)).await
}

async fn run_command(
    f: &Fixture,
    s: &Session,
    learning: &mut Learning,
    cmd: &str,
    expected: i32,
) -> (String, bool) {
    let tools = bamboo_tools::BuiltinToolExecutor::new();
    let mut call = call();
    call.function.arguments = json!({"cmd":cmd,"yield_time_ms":30000}).to_string();
    let attempt = Learning::begin_repair(s, &f.config, &Owner(true), &call)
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
            Some(Arc::new(SessionCallerReference::from(s))),
            tools.execute_with_context(&call, ctx),
        ),
    )
    .await
    .unwrap();
    let raw: Value = serde_json::from_str(&result.result).unwrap();
    assert_eq!(raw["exit_code"], expected, "{raw}");
    let mut outcome = reply(
        "exec_command",
        serde_json::from_str(&call.function.arguments).unwrap(),
        Value::Null,
    );
    outcome.result = Ok(result);
    let saved = learning
        .finish_repair(s, &f.config, &Owner(true), attempt, &outcome)
        .await;
    if expected != 0 {
        assert!(saved.is_some(), "native failure was not admitted: {raw}");
    }
    (call.id, saved.is_some())
}

#[tokio::test]
#[ignore = "requires local Go and the native shell"]
async fn repair_native_shell_rejects_changed_test_even_after_real_fix() {
    let (f, s, file) = fixture().await;
    let mut learning = Learning::default();
    assert!(native_run(&f, &s, &mut learning, false).await.1);
    let rows = attempts(&f, &s).await;
    assert_eq!(rows.len(), 1);
    assert!(rows[0].failure.is_some());
    let test = f.source.0.join("app_test.go");
    let contents = std::fs::read_to_string(&test).unwrap();
    std::fs::write(test, format!("{contents}\n// edited after the failure")).unwrap();
    assert!(!native_run(&f, &s, &mut learning, true).await.1);
    let rows = attempts(&f, &s).await;
    assert_eq!(rows.len(), 2);
    assert_ne!(rows[0].tests, rows[1].tests);
    assert_eq!(rows[0].suite, rows[1].suite);
    assert!(rows[1].failure.is_none());
    assert!(!file.exists());
}

#[tokio::test]
#[ignore = "requires local Go and the native shell"]
async fn repair_native_shell_retries_and_restart() {
    use bamboo_domain::storage::DerivedSessionScope;
    use sha2::{Digest, Sha256};
    let digest = |id: &str| <[u8; 32]>::from(Sha256::digest(id.as_bytes()));
    let (mut f, s, file) = fixture().await;
    let mut learning = Learning::default();
    let calls = with_repair_writer(async {
        let mut calls = Vec::new();
        for (n, correct) in [true, false, true, false, true].into_iter().enumerate() {
            let (id, saved) = native_run(&f, &s, &mut learning, correct).await;
            assert_eq!(saved, n != 0);
            calls.push(id);
            if n < 2 {
                assert!(!file.exists());
            }
        }
        calls
    })
    .await;
    assert!(file.exists());
    f.config.storage.take();
    let store = SessionStoreV2::new(f._tmp.path().join("home"))
        .await
        .unwrap();
    let current = store.load_session(&s.id).await.unwrap().unwrap();
    let scope = DerivedSessionScope::for_session(&current).unwrap();
    let cases = store
        .load_repair_cases(&scope, f.project.as_str())
        .await
        .unwrap();
    assert_eq!(cases.len(), 1);
    let case = &cases[0];
    assert_eq!(case.changed_files, Some(1));
    assert_ne!(case.before, case.after);
    assert_eq!(case.task, digest(&s.messages.last().unwrap().id));
    assert_eq!(case.section, Some(digest("first")));
    assert_eq!(case.failed_call, digest(&calls[1]));
    assert_eq!(case.passed_call, digest(&calls[2]));
    assert_eq!(case.regression, digest("TestWhitespace"));
    let rows = store
        .load_test_attempts(&scope, f.project.as_str())
        .await
        .unwrap();
    assert_eq!(rows.len(), calls.len());
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row.runner, case.runner);
        assert_eq!(
            row.workspace,
            digest(&bamboo_config::paths::path_to_display_string(&f.source.0))
        );
        assert_eq!(row.task, case.task);
        assert_eq!(row.section, case.section);
        assert_eq!(row.call, digest(&calls[i]));
        assert_eq!(row.tests, case.tests);
        assert_eq!(row.suite, rows[0].suite);
        assert_eq!(row.failure, (i % 2 == 1).then_some(case.regression));
    }
    assert_eq!(
        case.controls,
        <[u8; 32]>::from(Sha256::digest(digest("TestInvalid")))
    );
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

#[tokio::test]
#[ignore = "requires local Cargo, Node with native TypeScript and the native shell"]
async fn repair_native_rust_and_typescript_freeze_tests() {
    use bamboo_domain::storage::RepairRunner;
    for runner in [RepairRunner::Rust, RepairRunner::Typescript] {
        let (f, s, file) = fixture().await;
        let root = &f.source.0;
        std::fs::remove_file(root.join("go.mod")).unwrap();
        std::fs::remove_file(root.join("app_test.go")).unwrap();
        let (source, test, tests, code, failed) = match runner {
            RepairRunner::Rust => {
                std::fs::create_dir(root.join("src")).unwrap();
                std::fs::create_dir(root.join("tests")).unwrap();
                std::fs::write(
                    root.join("Cargo.toml"),
                    "[package]\nname=\"example\"\nversion=\"0.1.0\"\nedition=\"2021\"\n",
                )
                .unwrap();
                std::fs::write(
                    root.join("Cargo.lock"),
                    "version = 4\n\n[[package]]\nname = \"example\"\nversion = \"0.1.0\"\n",
                )
                .unwrap();
                (
                    "src/lib.rs",
                    "tests/regression.rs",
                    r#"#[test] fn regression(){assert_eq!(example::answer(2),4);}
#[test] fn control(){assert_eq!(example::answer(0),0);}"#,
                    "pub fn answer(n:i32)->i32{n}",
                    101,
                )
            }
            RepairRunner::Typescript => {
                std::fs::write(root.join("package.json"), r#"{"type":"module"}"#).unwrap();
                (
                    "app.ts",
                    "regression.test.ts",
                    r#"import test from 'node:test';
import assert from 'node:assert/strict';
import {answer} from './app.ts';
test('regression',()=>assert.equal(answer(2),4));
test('control',()=>assert.equal(answer(0),0));"#,
                    "export function answer(n:number){return n}",
                    1,
                )
            }
            _ => unreachable!(),
        };
        let mut learning = Learning::default();
        std::fs::write(root.join(test), tests).unwrap();
        for changed in [true, false] {
            std::fs::write(root.join(source), code).unwrap();
            assert!(
                run_command(&f, &s, &mut learning, runner.command(), failed)
                    .await
                    .1
            );
            if changed {
                std::fs::write(root.join(test), format!("{tests}\n// changed")).unwrap();
            }
            std::fs::write(root.join(source), code.replace("n}", "n*n}")).unwrap();
            assert_eq!(
                run_command(&f, &s, &mut learning, runner.command(), 0)
                    .await
                    .1,
                !changed
            );
            assert_eq!(file.exists(), !changed);
        }
        let text = std::fs::read_to_string(&file).unwrap();
        for excluded in [
            "answer",
            "regression.test.ts",
            "tests/regression.rs",
            "control()",
            "assert",
            "app.ts",
            "lib.rs",
            "FAILED",
        ] {
            assert!(!text.contains(excluded));
        }
        let data: Value = serde_json::from_str(&text).unwrap();
        let case: bamboo_domain::storage::RepairCase =
            serde_json::from_value(data["records"][0].clone()).unwrap();
        assert_eq!(case.runner, runner);
        let rows = attempts(&f, &s).await;
        assert_eq!(rows.len(), 4);
        assert_ne!(rows[0].tests, rows[1].tests);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(row.runner, runner);
            assert_eq!(row.suite, rows[0].suite);
            assert_eq!(row.failure, (i % 2 == 0).then_some(case.regression));
            if i > 0 {
                assert_eq!(row.tests, case.tests);
            }
        }
        assert_eq!(case.changed_files, Some(1));
        assert_ne!(case.before, case.after);
    }
}

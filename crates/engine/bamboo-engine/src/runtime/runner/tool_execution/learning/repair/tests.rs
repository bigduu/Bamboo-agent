use super::*;

fn suite(output: &str, code: i32) -> Option<Suite> {
    super::suite(output, code, RepairRunner::Go)
}

async fn snapshot(root: &Path) -> Option<Snapshot> {
    super::snapshot(root, RepairRunner::Go).await
}
use serde_json::json;
use std::process::Command;

fn events(regression: &str, control: &str) -> String {
    let package = if regression == "pass" { "pass" } else { "fail" };
    [
        json!({"Package":"app","Action":"run","Test":"TestA"}),
        json!({"Package":"app","Action":regression,"Test":"TestA"}),
        json!({"Package":"app","Action":"run","Test":"TestControl"}),
        json!({"Package":"app","Action":control,"Test":"TestControl"}),
        json!({"Package":"app","Action":package}),
    ]
    .map(|row| row.to_string())
    .join("\n")
}

#[test]
fn suite_identity_tracks_package_and_all_names_but_not_results_or_order() {
    let red = suite(&events("fail", "pass"), 1).unwrap().identity();
    let run = events("pass", "pass");
    let identity = |text: &str| suite(text, 0).unwrap().identity();
    assert_eq!(red, identity(&run));
    assert_eq!(
        red,
        identity(
            &run.replace("TestA", "Temp")
                .replace("TestControl", "TestA")
                .replace("Temp", "TestControl")
        )
    );
    assert_ne!(red, identity(&run.replace("app", "other")));
    assert_ne!(red, identity(&run.replace("Control", "Other")));
    assert_ne!(red, identity(&run.replace("TestA", "TestB")));
}

#[test]
fn require_consistent_complete_native_results() {
    let red = events("fail", "pass");
    assert!(suite(&red, 1).is_some());
    assert!(suite(&red, 0).is_none());
    assert!(suite(&events("fail", "skip"), 1).is_none());
    assert!(suite(&events("fail", "fail"), 1).is_none());
    assert!(suite(&format!("{red}\n{red}"), 1).is_none());
    assert!(suite(&red.replace("Control", "A"), 1).is_none());
    assert!(suite(&red.replacen("app", "foreign", 1), 1).is_none());
    assert!(suite(&red.lines().skip(1).collect::<Vec<_>>().join("\n"), 1).is_none());
}

#[tokio::test]
async fn repair_counts_distinct_modified_added_and_deleted_source_paths() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for file in ["x_test.go", "fixed.go", "removed.go", "unchanged.go"] {
        std::fs::write(root.join(file), "package app").unwrap();
    }
    let before = snapshot(root).await.unwrap();
    assert_eq!(before.changes_to(&before), Some(0));
    std::fs::write(root.join("fixed.go"), "package app\nconst answer = 42").unwrap();
    assert_eq!(before.changes_to(&snapshot(root).await.unwrap()), Some(1));
    std::fs::rename(root.join("removed.go"), root.join("added.go")).unwrap();
    let after = snapshot(root).await.unwrap();
    assert_eq!(before.changes_to(&after), Some(3));
    assert_eq!(after.changes_to(&before), Some(3));
}

#[tokio::test]
async fn require_changed_source_frozen_tests_and_control() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let src = root.join("x.go");
    let test = root.join("x_test.go");
    std::fs::write(&src, "bug").unwrap();
    std::fs::write(&test, "regression").unwrap();
    let before = snapshot(root).await.unwrap();
    let red = suite(&events("fail", "pass"), 1).unwrap();
    let green = suite(&events("pass", "pass"), 0).unwrap();
    assert!(!red.repaired_by(&green, &before, &before));
    std::fs::write(&src, "fix").unwrap();
    let after = snapshot(root).await.unwrap();
    assert!(red.repaired_by(&green, &before, &after));
    let other = suite(&events("pass", "pass").replace("Control", "Other"), 0).unwrap();
    assert!(!red.repaired_by(&other, &before, &after));
    let golden = root.join("expected.txt");
    std::fs::write(&golden, "different answer").unwrap();
    assert!(snapshot(root).await.is_none());
    std::fs::remove_file(golden).unwrap();
    let nested = root.join("testdata");
    std::fs::create_dir(&nested).unwrap();
    assert!(snapshot(root).await.is_none());
    std::fs::remove_dir(nested).unwrap();
    std::fs::write(&test, "weakened").unwrap();
    assert!(!red.repaired_by(&green, &before, &snapshot(root).await.unwrap()));
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&src, root.join("link.go")).unwrap();
        assert!(snapshot(root).await.is_none());
    }
}

#[tokio::test]
#[ignore = "requires local Go"]
async fn go_package_red_green() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::write(
        root.join("go.mod"),
        "module example.test/repair\n\ngo 1.18\n",
    )
    .unwrap();
    std::fs::write(
        root.join("x_test.go"),
        r#"package repair
import "testing"
func TestRegression(t *testing.T){if Answer(2)!=4{t.Fatal("incorrect")}}
func TestControl(t *testing.T){if Answer(0)!=0{t.Fatal("bad control")}}"#,
    )
    .unwrap();
    let run = |source: &str| {
        std::fs::write(
            root.join("x.go"),
            format!("package repair\nfunc Answer(n int) int {{return {source}}}"),
        )
        .unwrap();
        let out = Command::new("go")
            .args(["test", "-json", "-count=1", "."])
            .current_dir(root)
            .env("GOWORK", "off")
            .env("GOPROXY", "off")
            .output()
            .unwrap();
        suite(
            std::str::from_utf8(&out.stdout).unwrap(),
            out.status.code().unwrap(),
        )
        .unwrap()
    };
    let red = run("n");
    let before = snapshot(root).await.unwrap();
    let green = run("n*n");
    assert!(red.repaired_by(&green, &before, &snapshot(root).await.unwrap()));
}

#[test]
fn reject_ambiguous_native_results() {
    let rust = "running 2 tests\ntest regression ... ok\ntest control ... ok\ntest result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s";
    let tap = "TAP version 13\n# Subtest: regression\nok 1 - regression\n  ---\n  duration_ms: 1\n  type: 'test'\n  ...\n# Subtest: control\nok 2 - control\n  ---\n  duration_ms: 1\n  type: 'test'\n  ...\n1..2\n# tests 2\n# suites 0\n# pass 2\n# fail 0\n# cancelled 0\n# skipped 0\n# todo 0\n# duration_ms 20";
    for (runner, output, count, skipped) in [
        (RepairRunner::Rust, rust, "2 passed", "0 ignored"),
        (RepairRunner::Typescript, tap, "pass 2", "skipped 0"),
    ] {
        let read = |text: &str| super::suite(text, 0, runner);
        assert!(read(output).is_some());
        assert!(super::suite(output, 1, runner).is_none());
        for invalid in [
            output.replace(count, "1"),
            output.replace(skipped, "skipped 1"),
            output.replace("control", "regression"),
            format!("{output}\n{output}"),
            output.lines().take(3).collect::<Vec<_>>().join("\n"),
        ] {
            assert!(read(&invalid).is_none(), "{invalid}");
        }
        for args in [
            json!({"cmd":format!("{}; true", runner.command())}),
            json!({"cmd":runner.command(),"workdir":"sub"}),
            json!({"cmd":runner.command(),"interactive":true}),
        ] {
            assert_eq!(RepairRunner::from_input(&args), None);
        }
    }
}

#[tokio::test]
async fn reject_embedded_tests_extra_targets_and_mutable_manifests() {
    for runner in [RepairRunner::Rust, RepairRunner::Typescript] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let write = |path: &str, text: &str| std::fs::write(root.join(path), text).unwrap();
        let (source, manifest, other, embedded) = if runner == RepairRunner::Rust {
            std::fs::create_dir(root.join("src")).unwrap();
            std::fs::create_dir(root.join("tests")).unwrap();
            write("Cargo.lock", "version = 4");
            write("tests/regression.rs", "#[test] fn control() {}");
            (
                "src/lib.rs",
                "Cargo.toml",
                "tests/other.rs",
                "#[test] fn changed() {}",
            )
        } else {
            write("regression.test.ts", "import test from 'node:test'");
            (
                "math.ts",
                "package.json",
                "other.test.ts",
                "import {test as check} from 'node:test'",
            )
        };
        write(source, "source");
        write(manifest, "manifest");
        let before = super::snapshot(root, runner).await.unwrap();
        write(manifest, "different");
        assert_ne!(
            before.tests,
            super::snapshot(root, runner).await.unwrap().tests
        );
        write(source, embedded);
        assert!(super::snapshot(root, runner).await.is_none());
        write(source, "source");
        write(other, "extra");
        assert!(super::snapshot(root, runner).await.is_none());
    }
}

#[tokio::test]
async fn repair_rejects_imported_mutable_oracles() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let write = |path: &str, text: &str| std::fs::write(root.join(path), text).unwrap();
    write("app.ts", "export const answer = 2;");
    write(
        "regression.test.ts",
        r#"import test from 'node:test';
import assert from 'node:assert/strict';
import {answer} from './app.ts';
import {expected} from './expected.ts';
test('regression',()=>assert.equal(answer,expected));
test('control',()=>assert.ok(answer>0));"#,
    );
    for value in [4, 2] {
        write("expected.ts", &format!("export const expected = {value};"));
        assert!(super::snapshot(root, RepairRunner::Typescript)
            .await
            .is_none());
    }
    std::fs::rename(root.join("expected.ts"), root.join("values.ts")).unwrap();
    assert!(super::snapshot(root, RepairRunner::Typescript)
        .await
        .is_none());

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let write = |path: &str, text: &str| std::fs::write(root.join(path), text).unwrap();
    std::fs::create_dir(root.join("src")).unwrap();
    std::fs::create_dir(root.join("tests")).unwrap();
    write(
        "Cargo.toml",
        "[package]\nname=\"example\"\nversion=\"0.1.0\"",
    );
    write("Cargo.lock", "version = 4");
    write("src/lib.rs", "pub const ANSWER: u8 = 2;");
    write(
        "tests/regression.rs",
        r#"#[path = "../src/expected.rs"] mod expected;
#[test] fn regression(){assert_eq!(example::ANSWER,expected::VALUE);}
#[test] fn control(){assert!(example::ANSWER>0);}"#,
    );
    for value in [4, 2] {
        write(
            "src/expected.rs",
            &format!("pub const VALUE: u8 = {value};"),
        );
        assert!(super::snapshot(root, RepairRunner::Rust).await.is_none());
    }
}

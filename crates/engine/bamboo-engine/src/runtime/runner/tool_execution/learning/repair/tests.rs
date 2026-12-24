use super::*;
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

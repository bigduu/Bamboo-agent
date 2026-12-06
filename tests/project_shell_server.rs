//! Native Host acceptance uses the exact CLI that Cargo built for this target.
#[cfg(any(target_os = "macos", target_os = "linux"))]
#[tokio::test]
#[ignore = "requires the pinned native Codex policy helper"]
async fn shell_enforces_the_project_in_real_http_sessions() {
    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("scripts/project-shell-sandbox/verify-server.py");
    let helper = std::env::var_os("BAMBOO_TEST_SHELL_POLICY_HELPER")
        .expect("build the pinned helper before native acceptance");
    let output = tokio::process::Command::new("python3")
        .arg(fixture)
        .arg(env!("CARGO_BIN_EXE_bamboo"))
        .arg(helper)
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    println!("{}", String::from_utf8_lossy(&output.stdout));
}

use super::*;
use serde_json::Value;
use std::fs;

struct Host {
    _dir: tempfile::TempDir,
    scratch: PathBuf,
    vault: PathBuf,
    recovery: Arc<OutputRecovery>,
    scope: Arc<ExecCommandScope>,
}

impl Host {
    fn new() -> Self {
        Self::with_inputs(|_| {})
    }

    fn with_inputs(prepare: impl FnOnce(&Path)) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().canonicalize().unwrap();
        let scratch = base.join("scratch");
        let vault = base.join("vault");
        fs::create_dir(&scratch).unwrap();
        fs::create_dir(&vault).unwrap();
        let data = scratch.join("host");
        fs::create_dir(&data).unwrap();
        prepare(&scratch);
        let recovery = OutputRecovery::begin(
            &vault,
            std::slice::from_ref(&scratch),
            &[&data],
            Some(&scratch),
            "session",
        )
        .unwrap();
        let scope = Arc::new(ExecCommandScope::default());
        scope.enable_output_recovery(recovery.clone());
        Self {
            _dir: dir,
            scratch,
            vault,
            recovery,
            scope,
        }
    }

    #[cfg(unix)]
    async fn command(&self, cmd: &str, yield_time_ms: u64) {
        use crate::tools::exec_command::ExecCommandTool;
        use bamboo_agent_core::{Tool, ToolCtx};
        let mut ctx = ToolCtx::none("journal");
        let owner = uuid::Uuid::new_v4().to_string();
        crate::tools::workspace_state::publish_resolved_workspace(&owner, self.scratch.clone());
        ctx.session_id = Some(Arc::from(owner));
        self.scope
            .scope(ExecCommandTool::new().invoke(
                serde_json::json!({"cmd":cmd,"workdir":self.scratch,"yield_time_ms":yield_time_ms}),
                ctx,
            ))
            .await
            .unwrap();
    }

    fn files(&self, status: &str) -> Vec<Vec<u8>> {
        let dir = fs::read_dir(&self.vault)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let manifest: Value =
            serde_json::from_slice(&fs::read(dir.join(MANIFEST)).unwrap()).unwrap();
        assert_eq!(manifest["status"], status);
        assert_eq!(manifest["verified"], false);
        manifest["revisions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| {
                let data = fs::read(dir.join(entry["file"].as_str().unwrap())).unwrap();
                assert_eq!(entry["sha256"], format!("{:x}", Sha256::digest(&data)));
                data
            })
            .collect()
    }
}

#[test]
fn only_literal_output_redirects_including_heredocs() {
    let cwd = Path::new("/working");
    let paths = redirects::outputs(
        "cat > 'one file' <<'END'\ntext > unrelated\nEND\nprintf ok >>two; cat < source 2>/dev/null; echo '$x > no' > \"$out\"",
        cwd);
    assert_eq!(
        paths,
        vec![cwd.join("one file"), cwd.join("two"), cwd.join("/dev/null")]
    );
    assert!(redirects::outputs("cd other && echo ok > relative", cwd).is_empty());
}

#[cfg(unix)]
#[tokio::test]
async fn shell_heredoc_rewrite_and_late_cleanup_keep_unverified_versions() {
    let host = Host::with_inputs(|path| fs::write(path.join("existing"), b"previous").unwrap());
    let name = host.scratch.join("draft copy");
    for cmd in [
        "cat > 'draft copy' <<'END'\none\nEND\nprintf changed >> existing",
        "printf two > 'draft copy'",
        "printf two > 'draft copy'",
    ] {
        host.command(cmd, 5000).await;
    }
    assert_eq!(host.files("running"), [b"one\n".to_vec(), b"two".to_vec()]);
    fs::remove_file(&name).unwrap();
    host.recovery.finish("error").unwrap();
    assert_eq!(host.files("error"), [b"one\n".to_vec(), b"two".to_vec()]);
    assert!(!name.exists());
}

#[tokio::test]
async fn structured_writes_respect_scope_and_purge_on_success() {
    use crate::tools::file_change::{atomic_write_text_with_expectation, AtomicWriteExpectation};
    let host = Host::new();
    let file = host.scratch.join("draft");
    let write =
        |content, expectation| atomic_write_text_with_expectation(&file, content, expectation);
    host.scope
        .scope(write("before", AtomicWriteExpectation::Missing))
        .await
        .unwrap();
    host.scope
        .scope(write("after", AtomicWriteExpectation::Exact(b"before")))
        .await
        .unwrap();
    write("other turn", AtomicWriteExpectation::Exact(b"after"))
        .await
        .unwrap();
    assert_eq!(
        host.files("running"),
        [b"before".to_vec(), b"after".to_vec()]
    );
    host.recovery.finish("finished").unwrap();
    assert!(fs::read_dir(&host.vault).unwrap().next().is_none());
    assert_eq!(fs::read(file).unwrap(), b"other turn");
}

#[test]
fn current_checks_survive_three_expired_contradictions() {
    use crate::tools::exec_command::assumption::ledger::{Ledger, Probe};

    let mut history = history::History::default();
    history.admit(1, None, b"original");
    let previous = history.frame();
    history.admit(2, Some(1), b"revised");
    let current = history.frame();
    let mut ledger = Ledger::default();
    for id in 1..=4 {
        let probe = Probe::new(id, "test -f private", None).unwrap();
        probe.terminal("completed", Some(if id == 4 { 0 } else { 1 }));
        ledger.register(&probe);
        ledger.bind(
            id,
            Some(if id == 4 {
                current.clone()
            } else {
                previous.clone()
            }),
        );
    }

    let mut view = serde_json::json!({});
    ledger.project(Some(&current), &mut view);
    assert_eq!(view["checks_total"], 4);
    assert_eq!(view["expired_contradictions"], 3);
    assert_eq!(view["checks"].as_array().unwrap().len(), 3);
    assert_eq!(view["checks"][0]["command_id"], 4);
    assert_eq!(view["checks"][0]["binding"], "same_snapshot");
    assert_eq!(view["checks"][0]["status"], "matched");
    assert_eq!(view["checks"][1]["command_id"], 3);
    assert_eq!(view["checks"][1]["binding"], "expired");
    assert_eq!(view["checks"][1]["status"], "contradicted");

    let mut busy = serde_json::json!({});
    ledger.project(None, &mut busy);
    assert!(busy.get("expired_contradictions").is_none());
    assert_eq!(busy["checks"][0]["binding"], "unavailable");
    assert_eq!(busy["checks"][0]["status"], "contradicted");
}

#[test]
fn live_verification_is_bound_to_root_and_the_current_inventory() {
    let host = Host::new();
    let scope = ExecCommandScope::headless("session");
    let view = || {
        scope
            .verification_context("session")
            .map(|s| serde_json::from_str::<Value>(&s).unwrap())
    };
    assert!(view().is_none());
    scope.enable_output_recovery(host.recovery.clone());
    assert!(view().is_none());
    let file = host.scratch.join("private_name.js");
    fs::write(&file, "return private_input * 483 + 194;").unwrap();
    host.recovery.capture(&file, "file_write");
    let before = view().unwrap();
    assert_eq!(before["current"][0]["candidate_id"], 1);
    assert_eq!(before["current"][0]["structure"]["plan"], "nonblank");
    assert_eq!(before["current"][0]["unverified"][0]["kind"], "scale");
    for text in ["private_name", "private_input", "483", "194"] {
        assert!(!before.to_string().contains(text));
    }
    assert_eq!(view().unwrap(), before);
    assert!(scope.verification_context("other").is_none());
    assert!(scope.verification_summary().get("state_context").is_none());
    let guard = host.recovery.journal.lock().unwrap();
    let busy = view().unwrap();
    assert_eq!(busy["complete"], false);
    assert!(busy.get("current").is_none());
    drop(guard);
    fs::write(&file, "return input;").unwrap();
    host.recovery.capture(&file, "file_write");
    let after = view().unwrap();
    assert_ne!(before["epoch"], after["epoch"]);
    assert_eq!(after["current"].as_array().unwrap().len(), 1);
    assert_eq!(after["current"][0]["candidate_id"], 2);
    assert!(after["current"][0].get("unverified").is_none());
    assert!(scope.tracks_candidates("session"));
    assert_eq!(view().unwrap(), after);
    assert!(scope.verification_context("other").is_none());
    scope.record_verification_context("other", 321);
    scope.record_verification_context("session", 120);
    scope.record_verification_context("session", 200);
    scope.cancel();
    scope.record_verification_context("session", 900);
    assert!(view().is_none());
    assert_eq!(
        scope.verification_summary()["state_context"],
        serde_json::json!({"presentations":2,"bytes":320,"peak_bytes":200})
    );
}

#[test]
fn interrupted_export_preserves_completed_evidence_while_journal_is_busy_and_after_seal() {
    let host = Host::new();
    let file = host.scratch.join("confidential-report.json");
    let before = br#"{"pear":1,"pear":2}"#;
    fs::write(&file, before).unwrap();
    host.recovery.capture(&file, "file_write");
    let live = &host.scope.verification_summary()["candidates"];
    assert_eq!(live["host_measurements"][0]["binding"], "current");

    // Simulate a later scan still holding the filesystem lock. Export the
    // completed observation without waiting for that scan or trusting it.
    let lock = host.recovery.journal.lock().unwrap();
    let busy = host.scope.verification_summary();
    host.scope.cancel();
    assert_eq!(host.scope.verification_summary(), busy);
    drop(lock);
    let saved = &busy["candidates"];
    assert_eq!(saved["snapshot"]["complete"], false);
    assert_eq!(saved["snapshot"]["current"], serde_json::json!([]));
    assert_eq!(saved["versions"], live["versions"]);
    let measurement = &saved["host_measurements"][0];
    assert_eq!(measurement["binding"], "unavailable");
    assert_eq!(measurement["acceptance"]["verdict"], "fail");
    assert_eq!(measurement["acceptance"]["observed"], "duplicate_key");
    assert!(measurement["acceptance"]["current_verdict"].is_null());
    let text = saved.to_string();
    assert!(!text.contains("pear"));
    assert!(!text.contains("confidential-report"));
    assert!(!text.contains(&format!("{:x}", Sha256::digest(before))));

    // A seal-only write is recoverable in private storage but cannot
    // retroactively change the exported observation.
    let after = br#"{"pear":3}"#;
    fs::write(&file, after).unwrap();
    host.recovery.ordinary_shell.store(true, Ordering::Release);
    host.recovery.finish("error").unwrap();
    assert_eq!(host.files("error"), [before.to_vec(), after.to_vec()]);
    assert_eq!(host.scope.verification_summary(), busy);
}

#[test]
fn cancellation_without_recovery_never_invents_an_inventory() {
    let scope = ExecCommandScope::headless("root");
    scope.cancel();
    assert!(scope.verification_summary()["candidates"].is_null());
}

#[test]
fn skip_preexisting_sensitive_unrelated_host_and_oversized_data() {
    let host = Host::new();
    let unrelated = host.scratch.join("unrelated");
    fs::write(&unrelated, b"not mine").unwrap();
    assert!(!host.recovery.may_create(&unrelated));
    for name in [
        ".config/file",
        ".env",
        "host/content",
        "credentials.json",
        "../other",
        "cert.pem",
    ] {
        assert!(!host.recovery.may_create(&host.scratch.join(name)));
    }
    assert!(!host.recovery.may_create(&host.vault.join("nested")));
    let name = host.scratch.join("output");
    for data in [
        vec![7; FILE_LIMIT + 1],
        b"Authorization: Bearer opaque".to_vec(),
        b"api_key=abc".to_vec(),
    ] {
        fs::write(&name, data).unwrap();
        host.recovery.capture(&name, "test");
    }
    host.recovery.finish("cancelled").unwrap();
    assert!(host.files("cancelled").is_empty());
}

#[cfg(unix)]
#[test]
fn replacement_links_cannot_export_private_data() {
    use std::os::unix::fs::symlink;
    let host = Host::new();
    let private = host.vault.join("private");
    let name = host.scratch.join("redirected");
    fs::write(&private, "private").unwrap();
    assert!(host.recovery.may_create(&name));
    symlink(&private, &name).unwrap();
    host.recovery.capture(&name, "test");
    fs::remove_file(&name).unwrap();
    fs::hard_link(&private, &name).unwrap();
    host.recovery.capture(&name, "test");
    let nested = host.scratch.join("parent");
    symlink(&host.vault, &nested).unwrap();
    assert!(open_root(&nested).is_err());
    host.recovery.capture(&nested.join("private"), "test");
    fs::remove_file(private).unwrap();
    host.recovery.finish("timed_out").unwrap();
    assert!(host.files("timed_out").is_empty());
}

#[test]
fn failed_manifest_publication_stops_admission_without_stale_temporaries() {
    let host = Host::new();
    let entry = fs::read_dir(&host.vault)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    fs::remove_file(entry.join(MANIFEST)).unwrap();
    fs::create_dir(entry.join(MANIFEST)).unwrap();
    let name = host.scratch.join("candidate");
    fs::write(&name, b"kept").unwrap();
    host.recovery.capture(&name, "test");
    fs::write(&name, b"skipped").unwrap();
    host.recovery.capture(&name, "test");
    // The first revision is accounted for. The failed temporary manifest
    // and second revision must not accumulate alongside the blocked target.
    assert_eq!(fs::read_dir(&entry).unwrap().count(), 2);
    fs::remove_dir(entry.join(MANIFEST)).unwrap();
    host.recovery.finish("error").unwrap();
    assert_eq!(host.files("error"), [b"kept".to_vec()]);
}

#[test]
fn recovery_directory_cannot_be_exported_as_host_artifacts() {
    let host = Host::new();
    let paths = std::slice::from_ref(&host.scratch);
    assert!(OutputRecovery::begin(&host.vault, paths, &[&host.vault], None, "session").is_err());
    assert!(OutputRecovery::begin(&host.scratch, paths, &[], None, "session").is_err());
}

#[test]
fn reject_journal_inside_originals_before_creating_any_files() {
    let host = Host::new();
    let workspace = host._dir.path().canonicalize().unwrap().join("workspace");
    let nested = workspace.join("journal");
    fs::create_dir_all(&nested).unwrap();
    let result = OutputRecovery::begin(
        &nested,
        std::slice::from_ref(&host.scratch),
        &[],
        Some(&workspace),
        "session",
    );
    assert!(result.is_err());
    assert_eq!(fs::read_dir(nested).unwrap().count(), 0);
}

#[cfg(unix)]
#[tokio::test]
async fn shell_observes_copies_program_writes_and_atomic_replacements_without_redirection() {
    let host = Host::new();
    for cmd in [
        "mkdir -p nested; printf first | tee nested/draft",
        "cp nested/draft copy; printf next | tee .swap; mv .swap nested/draft",
        "true",
    ] {
        host.command(cmd, 5000).await;
    }
    let mut actual = host.files("running");
    actual.sort();
    assert_eq!(
        actual,
        [b"first".to_vec(), b"first".to_vec(), b"next".to_vec()]
    );
    host.recovery.finish("error").unwrap();
    assert_eq!(host.files("error").len(), 3);
}

#[cfg(unix)]
#[tokio::test]
async fn interrupted_seal_rescues_new_outputs_before_process_completion() {
    let host = Host::new();
    host.command("printf draft | tee work; sleep 6", 250).await;
    for _ in 0..100 {
        if fs::read(host.scratch.join("work")).is_ok_and(|bytes| bytes == b"draft") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(fs::read(host.scratch.join("work")).unwrap(), b"draft");
    host.recovery.finish("timed_out").unwrap();
    host.scope.cancel();
    assert!(host.scope.drain().await);
    assert_eq!(host.files("timed_out"), [b"draft".to_vec()]);
}

#[cfg(unix)]
#[tokio::test]
async fn shell_scan_preserves_input_exclusions_and_skips_unsafe_outputs() {
    let host = Host::with_inputs(|path| {
        fs::write(path.join("existing"), b"previous").unwrap();
        fs::write(path.join(".env"), b"private").unwrap();
        fs::create_dir(path.join(".hidden")).unwrap();
        fs::write(path.join(".hidden/source"), b"hidden").unwrap();
        fs::create_dir(path.join("export")).unwrap();
    });
    let cmd = r#"set -e
mv existing moved
mv .env renamed
mv .hidden visible
printf rewritten > existing
printf secret | tee host/data .env2 credentials.txt
printf 'api_key=private' | tee protected
printf 'skip' | tee linked
ln linked duplicate
ln -s host alias
mkfifo pipe
printf saved | tee export/result"#;
    host.command(cmd, 5000).await;
    host.recovery.finish("cancelled").unwrap();
    assert_eq!(host.files("cancelled"), [b"saved".to_vec()]);
}

#[test]
fn incomplete_baseline_fails_before_creating_a_journal() {
    let root = tempfile::tempdir().unwrap();
    let base = root.path().canonicalize().unwrap();
    let vault = base.join("vault");
    let scratch = base.join("scratch");
    fs::create_dir(&vault).unwrap();
    let deep = scratch.join("nested/".repeat(25));
    fs::create_dir_all(&deep).unwrap();
    fs::write(deep.join("input"), b"old").unwrap();
    assert!(OutputRecovery::begin(&vault, &[scratch], &[], None, "session").is_err());
    assert_eq!(fs::read_dir(vault).unwrap().count(), 0);
}

#[test]
fn deleting_an_input_cannot_admit_a_case_variant_as_a_new_output() {
    let host = Host::with_inputs(|path| fs::write(path.join("Report"), b"input").unwrap());
    fs::remove_file(host.scratch.join("Report")).unwrap();
    let replacement = host.scratch.join("report");
    fs::write(&replacement, b"replacement").unwrap();
    host.recovery.capture(&replacement, "test");
    host.recovery.finish("cancelled").unwrap();
    assert!(host.files("cancelled").is_empty());
}

#[test]
fn comparison_helper_directory_is_excluded_even_under_a_recovery_root() {
    let host = Host::new();
    host.scope.prepare_comparison("root").unwrap();
    let helper = host.scope.comparison("root").unwrap();
    // Reproduce the TMPDIR layout without changing the process environment.
    let directory = host
        .scratch
        .join(helper.parent().unwrap().file_name().unwrap());
    fs::create_dir(&directory).unwrap();
    let copy = directory.join(helper.file_name().unwrap());
    fs::copy(helper, &copy).unwrap();
    assert!(host.recovery.parent(&copy).is_none());
    host.recovery.ordinary_shell.store(true, Ordering::Release);
    host.recovery.finish("error").unwrap();
    assert!(host.files("error").is_empty());
}

#[test]
fn deleted_then_identical_bytes_get_a_fresh_revision_and_observer() {
    let host = Host::new();
    let file = host.scratch.join("saved");
    let mut guard = host.recovery.journal.lock().unwrap();
    let journal = guard.as_mut().unwrap();
    fs::write(&file, b"original").unwrap();
    host.recovery.sweep(journal, &[], Some(1));
    assert!(journal.history.take_notice().is_none());
    let initial = journal.history.frame();
    host.recovery.sweep(journal, &[], Some(2));
    assert_eq!(journal.revisions.len(), 1);
    fs::remove_file(&file).unwrap();
    host.recovery.sweep(journal, &[], Some(3));
    assert!(journal.history.take_notice().is_some());
    fs::write(&file, b"original").unwrap();
    host.recovery.sweep(journal, &[], Some(4));
    let notice = journal.history.take_notice().unwrap();
    let restored = &notice["changes"][0];
    assert_eq!(restored["id"], 2);
    assert_eq!(restored["matches_version"], 1);
    assert_eq!(restored["observed_after"], 4);
    assert_eq!(journal.history.frame().status(&initial), "expired");
    host.recovery.sweep(journal, &[], Some(5));
    assert_eq!(journal.revisions.len(), 2);
    assert!(journal.history.take_notice().is_none());
}

#[test]
fn explains_incomplete_scans_and_rechecks_unchanged_output_at_capacity() {
    let host = Host::new();
    let output = host.scratch.join("note.txt");
    fs::write(&output, b"stable").unwrap();
    let mut lock = host.recovery.journal.lock().unwrap();
    let j = lock.as_mut().unwrap();
    host.recovery.sweep(j, &[], Some(1));
    assert!(j.history.frame().has_output());
    assert_eq!(
        j.history.summary()["host_measurements"][0]["consumer_skip"],
        "no_baseline"
    );
    j.bytes = BYTE_LIMIT;
    host.recovery.sweep(j, &[], Some(2));
    assert!(j.history.frame().has_output());
    assert_eq!(j.revisions.len(), 1);
    fs::write(&output, b"changed").unwrap();
    host.recovery.sweep(j, &[], Some(3));
    let summary = j.history.summary();
    assert_eq!(summary["snapshot"]["incomplete_reason"], "journal_limit");
    assert!(summary["host_measurements"][0]["acceptance"]["current_verdict"].is_null());
    j.bytes = 6;
    fs::write(&output, b"").unwrap();
    host.recovery.sweep(j, &[], Some(4));
    assert_eq!(
        j.history.summary()["snapshot"]["incomplete_reason"],
        "empty_file"
    );
    fs::write(&output, b"new").unwrap();
    host.recovery.sweep(j, &[], Some(5));
    let summary = j.history.summary();
    assert_eq!(summary["snapshot"]["complete"], true);
    assert!(summary["snapshot"].get("incomplete_reason").is_none());
    assert_eq!(
        summary["host_measurements"][1]["consumer"]["verdict"],
        "changed"
    );
}

#[test]
fn target_cannot_enlarge_recovery_authority_or_leak_case_data() {
    let host = Host::new();
    let file = host.scratch.join("report.txt");
    let request = format!(
        "Expected output for `{}`:\n```text\nprivate reference\n```",
        file.display()
    );
    let recovery = OutputRecovery::begin_for_request(
        &host.vault,
        std::slice::from_ref(&host.scratch),
        &[],
        None,
        "examples",
        &request,
    )
    .unwrap();
    let elsewhere = host.vault.join("report.txt");
    fs::write(&elsewhere, b"private reference").unwrap();
    recovery.capture(&elsewhere, "file_write");
    assert!(recovery.snapshot(false).unwrap().1["versions"]
        .as_array()
        .unwrap()
        .is_empty());
    let mut lock = recovery.journal.lock().unwrap();
    let j = lock.as_mut().unwrap();
    for (i, value) in ["private reference\nextra", "private reference\n"]
        .iter()
        .enumerate()
    {
        fs::write(&file, value).unwrap();
        recovery.sweep(j, &[], Some(i as u64 + 1));
    }
    let summary = j.history.summary();
    assert!(!summary.to_string().contains("private reference"));
    let facts = &summary["host_measurements"];
    assert_eq!(facts[0]["consumer"]["verdict"], "fail");
    assert!(facts[0]["consumer"]["current_verdict"].is_null());
    assert_eq!(facts[1]["consumer"]["current_verdict"], "pass");
}

#[cfg(unix)]
#[tokio::test]
async fn declared_input_can_be_compared_without_certifying_the_source_or_later_versions() {
    use crate::tools::exec_command::ExecCommandTool;
    use bamboo_agent_core::{Tool, ToolCtx, ToolOutcome};
    use serde_json::json;

    let host = Host::with_inputs(|p| fs::write(p.join("origin"), "374").unwrap());
    let owner = uuid::Uuid::new_v4().to_string();
    crate::tools::workspace_state::publish_resolved_workspace(&owner, host.scratch.clone());
    let scope = Arc::new(ExecCommandScope::headless(&owner));
    scope.enable_output_recovery(host.recovery.clone());
    let run = |args| async {
        let mut ctx = ToolCtx::none("compare");
        ctx.session_id = Some(Arc::from(owner.as_str()));
        let ToolOutcome::Completed(result) = scope
            .scope(ExecCommandTool::new().invoke(args, ctx))
            .await
            .unwrap()
        else {
            panic!()
        };
        assert!(result.success);
        serde_json::from_str::<Value>(&result.result).unwrap()
    };
    let cmd = r#"printf 'BAMBOO_OBSERVATION private_field=%s\n' "$(cat origin)""#;
    let forecast = json!({"cmd":cmd,"assumption":{"source":"original","claim":"recorded",
        "expected":"private_field=455","alternative":"private_field=374"}});
    let input = run(forecast.clone()).await;
    let id = input["command_id"].as_u64().unwrap();
    assert_eq!(input["assumption_check"]["status"], "alternative");
    assert_eq!(input["host_observation"]["reference"], "declared_input");
    assert!(scope.input_reference(id, "read").is_none());
    run(json!({"cmd":"cp origin answer"})).await;
    let view =
        || serde_json::from_str::<Value>(&scope.verification_context(&owner).unwrap()).unwrap();
    assert_eq!(view()["declared_input"]["command_id"], id);
    assert_eq!(view()["declared_cases"], "unverified");
    assert!(scope.input_reference(id, cmd).is_none());
    let check = json!({"cmd":r#"printf 'BAMBOO_ACCEPTANCE private_field=%s\n' "$(cat answer)""#,
        "acceptance":{"suite":"sample","source":"original","expected":format!("@observation:{id}")}});
    let first = run(check.clone()).await;
    assert_eq!(first["behavior"]["outcome"], "agreed");
    assert_eq!(first["behavior"]["input_observation"], id);
    assert_eq!(first["behavior"]["provenance"], "declared");
    assert!(first["behavior"].get("passed").is_none());
    assert_eq!(view()["declared_cases"], "unverified");
    let update = run(json!({"cmd":"printf 207 > answer"})).await;
    assert_eq!(update["behavior"]["outcome"], "recheck");
    assert_eq!(run(check).await["behavior"]["outcome"], "disagreed");
    assert!(run(forecast).await["host_observation"]
        .get("reference")
        .is_none());
    let summary = scope.verification_summary();
    assert_eq!(summary["behavior"]["checks"][0]["binding"], "expired");
    assert_eq!(summary["behavior"]["checks"][1]["binding"], "same_snapshot");
    assert!(!summary.to_string().contains("private_field"));
    assert!(!view().to_string().contains("private_field"));
    scope.cancel();
}

#[cfg(unix)]
#[tokio::test]
async fn frozen_input_and_host_candidate_use_distinct_channels() {
    use crate::tools::exec_command::ExecCommandTool;
    use bamboo_agent_core::{Tool, ToolCtx, ToolOutcome};
    use serde_json::json;

    let host = Host::with_inputs(|p| fs::write(p.join("origin"), "374").unwrap());
    let owner = uuid::Uuid::new_v4().to_string();
    crate::tools::workspace_state::publish_resolved_workspace(&owner, host.scratch.clone());
    let scope = Arc::new(ExecCommandScope::headless(&owner));
    scope.enable_output_recovery(host.recovery.clone());
    let run = |args| async {
        let mut ctx = ToolCtx::none("compare");
        ctx.session_id = Some(Arc::from(owner.as_str()));
        let ToolOutcome::Completed(result) = scope
            .scope(ExecCommandTool::new().invoke(args, ctx))
            .await
            .unwrap()
        else {
            panic!()
        };
        assert!(result.success);
        serde_json::from_str::<Value>(&result.result).unwrap()
    };
    let input = run(json!({
        "cmd": r#"printf 'BAMBOO_OBSERVATION private_field=%s\n' "$(cat origin)""#,
        "assumption":{"source":"original","claim":"recorded","expected":"private_field=455","alternative":"private_field=374"}
    })).await;
    let id = input["command_id"].as_u64().unwrap();
    let check = |candidate_id: usize, pointer: &str| {
        json!({
            "cmd":"printf 'BAMBOO_ACCEPTANCE private_field=374'",
            "acceptance":{"suite":"reference","source":"original","candidate_id":candidate_id,
                          "expected":format!("@observation:{id}#{pointer}")}
        })
    };
    run(json!({"cmd":r#"printf '{"sensitive":[219]}' > delivery.json"#})).await;
    let mismatch = run(check(1, "/sensitive/0")).await;
    assert_eq!(mismatch["behavior"]["outcome"], "disagreed");
    assert_eq!(mismatch["behavior"]["input_observation"], id);
    assert_eq!(mismatch["behavior"]["measurement"], "host_candidate");
    assert_eq!(
        mismatch["behavior"]["expected_origin"],
        "frozen_observation"
    );
    assert_eq!(mismatch["behavior"]["matched_mask"], 0);
    run(json!({"cmd":r#"printf '{"sensitive":[374,374]}' > delivery.json"#})).await;
    let drift = run(check(2, "/sensitive/1")).await;
    assert_eq!(drift["behavior"]["reason"], "coverage_changed");
    let matched = run(check(2, "/sensitive/0")).await;
    let row = &matched["behavior"];
    assert_eq!(row["outcome"], "agreed");
    assert_eq!(row["provenance"], "declared");
    assert_eq!(row["baseline_command_id"], mismatch["command_id"]);
    assert_eq!(row["matched_mask"], 1);
    assert!(row.get("passed").is_none());
    let summary = scope.verification_summary();
    assert_eq!(summary["behavior"]["declared_cases"], "unverified");
    assert!(!summary.to_string().contains("private_field"));
    assert!(!summary.to_string().contains("/sensitive/0"));
    scope.cancel();
}

#[cfg(unix)]
#[tokio::test]
async fn host_candidate_uses_only_unchanged_admitted_bytes_and_fixed_selectors() {
    use crate::tools::exec_command::ExecCommandTool;
    use bamboo_agent_core::{Tool, ToolCtx, ToolOutcome};
    use serde_json::json;

    let host = Host::new();
    let owner = uuid::Uuid::new_v4().to_string();
    crate::tools::workspace_state::publish_resolved_workspace(&owner, host.scratch.clone());
    let scope = Arc::new(ExecCommandScope::headless(&owner));
    scope.enable_output_recovery(host.recovery.clone());
    let run = |args| async {
        let mut ctx = ToolCtx::none("candidate");
        ctx.session_id = Some(Arc::from(owner.as_str()));
        let ToolOutcome::Completed(result) = scope
            .scope(ExecCommandTool::new().invoke(args, ctx))
            .await
            .unwrap()
        else {
            panic!()
        };
        serde_json::from_str::<Value>(&result.result).unwrap()
    };
    let reference = r#"{"/8":8,"/checks/0":true}"#;
    let check = |id: usize, expected: &str, cmd: &str| {
        json!({"cmd":cmd,
        "acceptance":{"suite":"sample","source":"specification","candidate_id":id,"expected":expected}})
    };
    let forged = r#"printf 'BAMBOO_ACCEPTANCE {"/8":8,"/checks/0":true}\n'"#;
    run(json!({"cmd":r#"printf '{"8":8,"checks":[true]}' > result.json"#})).await;
    let pending = Selection::prepare(&host.recovery, 1, reference).unwrap();
    let frame = host.recovery.frame().unwrap();
    {
        let _busy = host.recovery.journal.lock().unwrap();
        assert_eq!(pending.protect(&frame), Err("unstable_snapshot"));
    }
    let first = run(check(1, reference, ":")).await;
    assert_ne!(
        scope.verification_summary()["delivery"]["status"],
        "blocked"
    );
    assert_eq!(
        scope.verification_summary()["delivery"]["status"],
        "unverified"
    );
    assert_eq!(first["behavior"]["outcome"], "passed", "{first}");
    assert_eq!(first["behavior"]["measurement"], "host_candidate");
    assert_eq!(first["behavior"]["provenance"], "declared");
    assert_eq!(first["behavior"]["candidate_id"], 1);

    let update = run(json!({"cmd":r#"printf '{"8":9,"checks":[true]}' > result.json"#})).await;
    assert_eq!(update["behavior"]["outcome"], "recheck");
    assert_eq!(first["behavior"]["protected"], true);
    let auto = scope.verification_summary();
    assert_eq!(auto["delivery"]["recheck_failed"], 1);
    assert_eq!(
        auto["candidates"]["versions"][1]["recheck"],
        json!({"cases":2,"matched":1})
    );
    assert_eq!(
        scope.verification_summary()["delivery"]["status"],
        "blocked"
    );
    assert_eq!(pending.protect(&frame), Err("unstable_snapshot"));
    assert!(Selection::prepare(&host.recovery, 1, reference).is_none());
    let second = run(check(2, reference, forged)).await;
    assert_eq!(second["behavior"]["outcome"], "regressed", "{second}");
    assert_eq!(second["behavior"]["regressed"], 1);
    assert_eq!(
        scope.verification_summary()["delivery"]["status"],
        "blocked"
    );
    assert_eq!(
        scope.verification_summary()["delivery"]["behavior"]["contradicted"],
        1
    );
    assert_eq!(second["behavior"]["passed"], 1);
    assert_eq!(
        run(check(2, r#"{"/8":9,"/checks/0":true}"#, ":")).await["behavior"]["reason"],
        "reference_changed"
    );
    assert_eq!(
        run(check(2, r#"{"/checks/0":true}"#, ":")).await["behavior"]["reason"],
        "coverage_changed"
    );
    let summary = scope.verification_summary();
    assert_eq!(summary["behavior"]["checks"][0]["binding"], "expired");
    assert_eq!(summary["behavior"]["checks"][1]["binding"], "same_snapshot");
    assert_eq!(summary["behavior"]["declared_cases"], "needs_review");
    assert!(!summary.to_string().contains("/checks/0"));
    run(json!({"cmd":r#"printf '{"8":8,"checks":[true]}' > unrelated.json"#})).await;
    assert_eq!(
        run(check(3, reference, ":")).await["behavior"]["reason"],
        "probe_changed"
    );
    let mut narrowed = check(2, r#"{"/checks/0":true}"#, ":");
    narrowed["acceptance"]["suite"] = json!("renamed");
    assert_eq!(run(narrowed).await["behavior"]["outcome"], "passed");
    assert_eq!(
        scope.verification_summary()["delivery"]["behavior"]["expired"],
        1
    );
    assert_eq!(
        scope.verification_summary()["delivery"]["status"],
        "blocked"
    );
    let mut write = check(2, reference, "cp unrelated.json result.json");
    write["acceptance"]["suite"] = json!("other");
    let mixed = run(write).await;
    assert_eq!(mixed["behavior"]["outcome"], "inconclusive");
    assert_eq!(
        scope.verification_summary()["behavior"]["checks"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()["binding"],
        "unbound"
    );
    let failed = run(check(4, reference, "exit 1")).await;
    assert_eq!(failed["behavior"]["reason"], "unsuccessful");
    assert_eq!(
        scope.verification_summary()["delivery"]["status"],
        "blocked"
    );
    assert_eq!(
        run(check(4, reference, ":")).await["behavior"]["outcome"],
        "passed"
    );
    assert_ne!(
        scope.verification_summary()["delivery"]["status"],
        "blocked"
    );
    run(json!({"cmd":r#"printf '{"checks":[true]}' > result.json"#})).await;
    let missing = run(check(5, reference, ":")).await;
    assert_eq!(missing["behavior"]["reason"], "missing_scalar");
    assert_eq!(
        scope.verification_summary()["delivery"]["behavior"]["inconclusive"],
        1
    );
    assert_eq!(
        scope.verification_summary()["delivery"]["status"],
        "blocked"
    );
    run(json!({"cmd":"echo unrelated > extra.txt"})).await;
    assert_eq!(
        scope.verification_summary()["delivery"]["status"],
        "blocked"
    );
    scope.cancel();
}

#[test]
fn review_budget_matches_dispatched_epoch_and_resets_on_revision() {
    let host = Host::new();
    let scope = ExecCommandScope::headless("session");
    scope.enable_output_recovery(host.recovery.clone());
    let file = host.scratch.join("active.json");
    let write = |n| {
        fs::write(&file, format!("[{n}]")).unwrap();
        host.recovery.capture(&file, "file_write");
        host.recovery.frame().unwrap().epoch()
    };
    let first = write(1);
    for _ in 0..20 {
        scope.record_review_stream("other", first, 65536);
    }
    assert!(!scope.review_pressure("session"));
    let second = write(2);
    for _ in 0..20 {
        scope.record_review_stream("session", first, 65536);
    }
    assert!(!scope.review_pressure("session"));
    for version in 2..=4 {
        let epoch = if version == 2 { second } else { write(version) };
        assert!(!scope.review_pressure("session"));
        for _ in 0..12 {
            scope.record_review_stream("session", epoch, 65536);
        }
        assert!(scope.review_pressure("session"));
        assert_eq!(scope.review_archive_due("session"), version < 4);
        assert_eq!(scope.claim_review_archive("session"), version < 4);
        assert!(!scope.claim_review_archive("session"));
    }
}

#[test]
fn prose_does_not_define_an_executable_user_check() {
    for request in ["Write exactly 3 lines to {}.", "请向 {} 写入恰好三行。"] {
        let host = Host::new();
        let file = host.scratch.join("private_target.txt");
        let request = request.replace("{}", file.to_str().unwrap());
        let recovery = OutputRecovery::begin_for_request(
            &host.vault,
            std::slice::from_ref(&host.scratch),
            &[],
            None,
            "owner",
            &request,
        )
        .unwrap();
        assert!(!recovery.has_user_reference);
        for data in ["one", "one\ntwo\nthree"] {
            fs::write(&file, data).unwrap();
            recovery.capture(&file, "file_write");
            let frame = recovery.frame().unwrap();
            assert!(frame.has_output());
            assert!(frame.user_check.is_none());
        }
    }
}

#[test]
fn delivery_tracks_user_checks_through_repair_removal_and_interruption() {
    let host = Host::new();
    let file = host.scratch.join("private_target.txt");
    let request = format!(
        "Expected output for `{}`:\n```text\nprivate expectation\n```",
        file.display()
    );
    let passing = "private expectation";
    let recovery = OutputRecovery::begin_for_request(
        &host.vault,
        std::slice::from_ref(&host.scratch),
        &[],
        None,
        "owner",
        &request,
    )
    .unwrap();
    let scope = ExecCommandScope::headless("owner");
    scope.enable_output_recovery(recovery.clone());
    assert!(scope.verification_context("peer").is_none());
    let check = |condition: &str, status: &str| {
        let report = scope.verification_summary();
        let card = scope.verification_context("owner").unwrap();
        assert!(!card.contains("private"));
        assert!(!report["delivery"].to_string().contains("private"));
        for view in [report, serde_json::from_str(&card).unwrap()] {
            assert_eq!(view["delivery"]["status"], status);
            assert_eq!(view["delivery"]["user"], condition);
        }
    };
    let write = |target: &Path, content: &str| {
        fs::write(target, content).unwrap();
        recovery.capture(target, "file_write");
    };
    check("pending", "blocked");
    write(&file, "different");
    check("contradicted", "blocked");
    for index in 0..4 {
        write(&host.scratch.join(format!("extra-{index}")), "different");
    }
    check("contradicted", "blocked");
    write(&file, passing);
    check("verified", "clear");
    let lock = recovery.journal.lock().unwrap();
    check("inconclusive", "blocked");
    drop(lock);
    check("verified", "clear");
    fs::remove_file(&file).unwrap();
    recovery.sweep(
        recovery.journal.lock().unwrap().as_mut().unwrap(),
        &[],
        Some(12),
    );
    check("expired", "blocked");
    write(&file, &format!("{passing}\n"));
    check("verified", "clear");
    write(&file, "one");
    check("contradicted", "blocked");
    scope.cancel();
    assert!(scope.verification_context("owner").is_none());
    assert_eq!(
        scope.verification_summary()["delivery"]["user"],
        "inconclusive"
    );
}

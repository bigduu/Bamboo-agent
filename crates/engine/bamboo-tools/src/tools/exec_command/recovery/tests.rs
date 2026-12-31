use super::*;
use serde_json::Value;
use sha2::{Digest, Sha256};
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
fn checkpoint_readback_checks_content_length_and_rewinds() {
    use std::io::Cursor;
    let src = vec![8; 9000];
    let mut handle = Cursor::new(src.clone());
    handle.set_position(9000);
    verify_copy(&mut handle, &src).unwrap();
    handle.get_mut()[8200] = 9;
    assert!(verify_copy(handle, &src).is_err());
    assert!(verify_copy(Cursor::new(b"one"), b"one!").is_err());
    assert!(verify_copy(Cursor::new(b"one!"), b"one").is_err());
}

#[test]
fn unchanged_checkpoint_at_capacity_is_not_a_skipped_write() {
    let host = Host::new();
    let path = host.scratch.join("report");
    fs::write(&path, b"same").unwrap();
    let mut guard = host.recovery.journal.lock().unwrap();
    let journal = guard.as_mut().unwrap();
    host.recovery.sweep(journal, &[]);
    assert_eq!(journal.revisions.len(), 1);
    journal.bytes = BYTE_LIMIT;
    host.recovery.sweep(journal, &[]);
    assert_eq!(journal.skipped, 0);
    fs::write(&path, b"edit").unwrap();
    host.recovery.sweep(journal, &[]);
    assert_eq!(journal.skipped, 1);
    assert_eq!(journal.revisions.len(), 1);
    drop(guard);
    host.recovery.finish("cancelled").unwrap();
    assert_eq!(host.files("cancelled"), [b"same".to_vec()]);
}

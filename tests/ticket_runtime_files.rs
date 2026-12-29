//! Actual Host and Git worktree; physical-PID cases explicitly use legacy Workers.
//! Controlled provider, no live
//! model quality or production #1488 writer-fence claim.
#![cfg(unix)]
#[path = "support/ticket_runtime.rs"]
mod fixture;
use fixture::{
    command, dispatch_response_with_settings_retry, dispatch_with_settings_retry, post, Fixture,
};
use serde_json::{json, Value};
use std::{path::Path, process::Command, sync::atomic::Ordering, time::Duration};
#[path = "ticket_runtime_files/post_reap.rs"]
mod post_reap;
#[path = "ticket_runtime_files/read_pages.rs"]
mod read_pages;

#[test]
fn ticket_fault_marker_requires_a_complete_exact_record_from_this_launch() {
    let expected = "TICKET_FIXTURE_EXIT fixture-intent AfterHeadRename";
    let previous = format!("{expected}\n");
    for current in [
        "",
        "TICKET_FIXTURE_EXIT fixture-intent BeforeHeadRename\n",
        "TICKET_FIXTURE_EXIT runtime-submit/ AfterHeadRename\n",
        "TICKET_FIXTURE_EXIT competing INFO\nfixture-intent AfterHeadRename\n",
        "TICKET_FIXTURE_EXIT fixture-intent AfterHeadRename",
        "TICKET_FIXTURE_EXIT fixture-intent AfterHeadRename extra\n",
        "prefix TICKET_FIXTURE_EXIT fixture-intent AfterHeadRename\n",
    ] {
        let log = format!("{previous}{current}");
        assert!(
            !fixture::has_launch_record(log.as_bytes(), previous.len() as u64, expected),
            "{current:?}"
        );
    }
    assert!(fixture::has_launch_record(
        format!("other\n{expected}\nmore").as_bytes(),
        0,
        expected
    ));
    assert!(!fixture::has_launch_record(
        b"TICKET_FIXTURE_IO worker-file/ BeforeHeadRename errno=13\n",
        0,
        "TICKET_FIXTURE_IO worker-file/ BeforeHeadRename errno=28"
    ));
}

#[actix_web::test]
async fn inspect_uses_fresh_connection_after_idle_peer_close_without_retry() {
    use std::io::{Read, Write};
    use std::net::{Shutdown, TcpListener, TcpStream};
    use std::sync::{atomic::AtomicUsize, mpsc, Arc};

    fn accept(listener: &TcpListener) -> std::io::Result<TcpStream> {
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        loop {
            match listener.accept() {
                Ok((peer, _)) => {
                    peer.set_nonblocking(false)?;
                    return Ok(peer);
                }
                Err(error)
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        && std::time::Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(error) => return Err(error),
            }
        }
    }
    fn reply(peer: &mut TcpStream, expected: &str, body: &str) -> std::io::Result<()> {
        peer.set_read_timeout(Some(Duration::from_secs(3)))?;
        peer.set_write_timeout(Some(Duration::from_secs(3)))?;
        let mut head = Vec::new();
        let mut byte = [0];
        while !head.ends_with(b"\r\n\r\n") {
            peer.read_exact(&mut byte)?;
            head.push(byte[0]);
            assert!(head.len() < 8192, "bounded fixture request head");
        }
        assert!(head.starts_with(expected.as_bytes()), "request line");
        let length = String::from_utf8_lossy(&head)
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
            .map_or(0, |(_, length)| length.trim().parse::<usize>().unwrap());
        assert!(length < 8192, "bounded fixture request body");
        peer.read_exact(&mut vec![0; length])?;
        write!(
            peer,
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{body}",
            body.len()
        )?;
        peer.flush()
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let base = format!("http://{}/api/v1", listener.local_addr().unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    let server_calls = calls.clone();
    let (close, close_requested) = mpsc::channel();
    let (closed, idle_closed) = mpsc::channel();
    let server = std::thread::spawn(move || -> std::io::Result<()> {
        let mut first = accept(&listener)?;
        reply(
            &mut first,
            "GET /api/v1/health HTTP/1.1\r\n",
            r#"{"ready":true}"#,
        )?;
        close_requested
            .recv_timeout(Duration::from_secs(3))
            .unwrap();
        let _ = first.shutdown(Shutdown::Both);
        closed.send(()).unwrap();
        let mut second = accept(&listener)?;
        server_calls.fetch_add(1, Ordering::SeqCst);
        reply(
            &mut second,
            "POST /api/v1/tickets/inspect HTTP/1.1\r\n",
            r#"{"data":[]}"#,
        )
    });
    let client = fixture::fixture_http_client();
    assert_eq!(fixture::get(&client, &base, "/health").await["ready"], true);
    close.send(()).unwrap();
    // As in the existing ordinary-Root transport regression, hold this
    // current-thread reactor until the live service has closed its idle peer.
    idle_closed.recv_timeout(Duration::from_secs(3)).unwrap();
    let response = client
        .post(format!("{base}/tickets/inspect"))
        .json(&json!({"ids": ["fixture-work"]}))
        .send()
        .await;
    let response = match response {
        Ok(response) => response.text().await,
        Err(error) => Err(error),
    };
    let served = server.join().unwrap();
    assert!(response.is_ok(), "inspect after idle close: {response:?}");
    assert_eq!(response.unwrap(), r#"{"data":[]}"#);
    served.expect("the same live service accepted the fresh connection");
    assert_eq!(calls.load(Ordering::SeqCst), 1, "one inspect, no retry");
}

#[cfg(feature = "ticket-runtime-fixtures")]
#[actix_web::test]
async fn actual_stopped_native_unknown_file_is_reconciled_offline_without_rewriting_or_acceptance()
{
    use bamboo_engine::ticket_worker_plan::tickets::{ScopeBinding, TicketService};
    use std::os::unix::fs::MetadataExt;
    let mut f =
        Fixture::legacy_worker_with_fault(Some(("worker-file/", "before_head_enospc"))).await;
    let repo = f.temp.join("repo");
    let tree = f.temp.join("assignment");
    std::fs::create_dir(&repo).unwrap();
    git(&repo, &["init", "-b", "main"]);
    std::fs::write(repo.join("answer.rs"), "pub fn answer() -> u8 { 0 }\n").unwrap();
    git(&repo, &["add", "answer.rs"]);
    git(
        &repo,
        &[
            "-c",
            "user.name=Ticket fixture",
            "-c",
            "user.email=ticket@fixture.invalid",
            "commit",
            "-m",
            "fixture baseline",
        ],
    );
    let base = git(&repo, &["rev-parse", "HEAD"]);
    git(
        &repo,
        &[
            "worktree",
            "add",
            "-b",
            "ticket-code",
            tree.to_str().unwrap(),
        ],
    );
    let tree = tree.canonicalize().unwrap();
    let file = tree.join("answer-created.rs");
    *f.probe.coding_path.lock().unwrap() = Some((
        file.to_string_lossy().into_owned(),
        repo.join("answer.rs").to_string_lossy().into_owned(),
    ));
    f.probe.hold_code.store(true, Ordering::SeqCst);
    let create = command(&f.client, &f.base, "unknown-create", json!([
        {"op":"create","temp_id":"w","kind":"work","parent":null,"depends_on":[],"contract":{"title":"Unknown file fixture","objective":"Create own answer-created.rs; preserve existing answer.rs","constraints":["Own worktree only"],"acceptance":["answer returns 42"],"user_acceptance_required":true,"allowed_tools":["Task","Read","Write"]}},
        {"op":"ready","work_id":"w"}
    ])).await;
    let created = post(&f.client, &f.base, "/tickets/update", &create).await;
    let work = created["ids"]["w"].as_str().unwrap().to_owned();
    let workspace = json!({"repo":repo.canonicalize().unwrap(),"base_commit":base,"branch":"ticket-code","worktree":tree,"write_roots":[tree],"claims":[format!("worktree:{}",tree.display())]});
    let start = command(
        &f.client,
        &f.base,
        "unknown-start",
        json!([
            {"op":"start","work_id":work,"temp_id":"a","workspace":workspace}
        ]),
    )
    .await;
    let started = post(&f.client, &f.base, "/tickets/dispatch", &start).await;
    assert_eq!(started["errors"], json!([]), "{started}");
    let assignment = started["receipt"]["ids"]["a"]
        .as_str()
        .or_else(|| started["ids"]["a"].as_str())
        .unwrap()
        .to_owned();
    eprintln!("unknown-file fixture phase: waiting for held Worker provider");
    tokio::time::timeout(Duration::from_secs(60), async {
        while f.probe.held.load(Ordering::SeqCst) != 1 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let system = sysinfo::System::new_all().expect("initialize the test process table");
    let host_pid = f.host.as_ref().unwrap().0.id();
    let pids: Vec<_> = system
        .processes()
        .iter()
        .filter(|(_, p)| {
            p.parent().is_some_and(|id| id.as_u32() == host_pid)
                && p.cmd().iter().any(|arg| arg == "subagent-worker")
        })
        .map(|(id, _)| id.as_u32())
        .collect();
    assert_eq!(pids.len(), 1, "actual owned native PID");
    let pid = pids[0];
    assert_eq!(unsafe { libc::kill(pid as i32, 0) }, 0);
    f.probe.release.notify_waiters();
    eprintln!("unknown-file fixture phase: waiting for first stopped outcome_unknown");
    let inspect = json!({"ids":[work],"depth":0,"sections":["assignments","submissions"],"budget_bytes":65536,"fixed_commit":null});
    let view = tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            let view = post(&f.client, &f.base, "/tickets/inspect", &inspect).await;
            let a = &view["data"][0]["assignments"][0];
            if a["state"] == "outcome_unknown" && a["process_stopped"] == true {
                break view;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    eprintln!("unknown-file fixture phase: stopped outcome_unknown observed");
    assert!(
        f.host
            .as_ref()
            .unwrap()
            .has_log_record("TICKET_FIXTURE_IO worker-file/ BeforeHeadRename errno=28"),
        "current Host must have injected ENOSPC at the selected boundary"
    );
    assert_ne!(
        unsafe { libc::kill(pid as i32, 0) },
        0,
        "native PID actually reaped"
    );
    assert_eq!(view["data"][0]["ticket"]["state"], "blocked");
    assert_eq!(view["data"][0]["ticket"]["current_submission"], json!(null));
    assert_eq!(
        view["data"][0]["ticket"]["accepted_submission"],
        json!(null)
    );
    // Canonical terminal recovery may already archive the stopped attempt.
    // Such history must never become a current or accepted Submission.
    assert!(view["data"][0]["submissions"]
        .as_array()
        .unwrap()
        .iter()
        .all(|s| s["stale"] == true && s["generation"] == 1 && s["assignment_id"] == assignment));
    let effects = view["data"][0]["assignments"][0]["effects"]
        .as_object()
        .unwrap();
    assert_eq!(effects.len(), 1);
    let (effect, detail) = effects.iter().next().unwrap();
    assert_eq!(detail["state"], "started");
    assert_eq!(
        std::fs::read_to_string(&file).unwrap(),
        "pub fn answer() -> u8 { 42 }\n"
    );
    assert_eq!(
        std::fs::read_to_string(tree.join("answer.rs")).unwrap(),
        "pub fn answer() -> u8 { 0 }\n",
        "existing Assignment file remains unchanged"
    );
    let inode = std::fs::metadata(&file).unwrap().ino();
    let cli = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_bamboo"))
            .arg("tickets")
            .args(args)
            .arg("--data-dir")
            .arg(&f.data)
            .current_dir(&f.temp)
            .env("BAMBOO_JIANDU_DATA_DIR", f.data.join("jiandu"))
            .output()
            .unwrap()
    };
    let plan_args = [
        "file-reconcile-plan",
        "--assignment-id",
        &assignment,
        "--effect-id",
        effect,
        "--operation-id",
        "file-reconcile/native",
        "--evidence",
        "Verified exact intended code after owned native PID reap",
    ];
    let locked = cli(&plan_args);
    assert!(
        !locked.status.success(),
        "live Host writer lock denies offline operation"
    );
    drop(f.host.take());
    let planned = cli(&plan_args);
    assert!(
        planned.status.success(),
        "{}",
        String::from_utf8_lossy(&planned.stderr)
    );
    let plan: serde_json::Value = serde_json::from_slice(&planned.stdout).unwrap();
    assert_eq!(plan["process_stopped"], true);
    assert_eq!(plan["observed_sha256"], plan["intended_sha256"]);
    assert!(plan["request"].is_object(), "{plan}");
    let binding: ScopeBinding = serde_json::from_value(plan["request"]["binding"].clone()).unwrap();
    let scope_root = f
        .data
        .join("tickets")
        .join(binding.scope_id.strip_prefix("supervisor/").unwrap());
    let offline_snapshot = || {
        TicketService::open_offline(&scope_root, binding.clone())
            .unwrap()
            .published()
            .unwrap()
            .1
    };
    let submissions_before_ack = serde_json::to_value(offline_snapshot().submissions).unwrap();
    let request = f.temp.join("file-reconciliation-request.json");
    std::fs::write(
        &request,
        serde_json::to_vec_pretty(&plan["request"]).unwrap(),
    )
    .unwrap();
    let args = ["file-reconcile", "--request", request.to_str().unwrap()];
    let acknowledged = cli(&args);
    assert!(
        acknowledged.status.success(),
        "{}",
        String::from_utf8_lossy(&acknowledged.stderr)
    );
    let receipt: serde_json::Value = serde_json::from_slice(&acknowledged.stdout).unwrap();
    assert_eq!(receipt["ids"]["resource_released"], "true");
    let replay = cli(&args);
    assert!(
        replay.status.success(),
        "{}",
        String::from_utf8_lossy(&replay.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&replay.stdout).unwrap(),
        receipt
    );
    assert_eq!(
        serde_json::to_value(offline_snapshot().submissions).unwrap(),
        submissions_before_ack,
        "offline acknowledgement/replay never creates or rewrites Submission history"
    );
    assert_eq!(
        std::fs::metadata(&file).unwrap().ino(),
        inode,
        "plan/ack/replay never rewrite"
    );
    let calls = f.probe.calls.load(Ordering::SeqCst);
    eprintln!("unknown-file fixture phase: before reconciled Host restart");
    f.restart_after_boot_config().await;
    eprintln!("unknown-file fixture phase: reconciled Host ready, before inspect");
    let reconciled = post(&f.client, &f.base, "/tickets/inspect", &inspect).await;
    assert_eq!(reconciled["data"][0]["ticket"]["state"], "blocked");
    assert_eq!(reconciled["data"][0]["ticket"]["paused"], true);
    assert_eq!(
        reconciled["data"][0]["ticket"]["current_submission"],
        json!(null)
    );
    assert_eq!(
        reconciled["data"][0]["ticket"]["accepted_submission"],
        json!(null)
    );
    assert!(reconciled["data"][0]["submissions"]
        .as_array()
        .unwrap()
        .iter()
        .all(|s| s["stale"] == true && s["generation"] == 1 && s["assignment_id"] == assignment));
    assert_eq!(reconciled["data"][0]["assignments"][0]["state"], "failed");
    assert_eq!(
        f.probe.calls.load(Ordering::SeqCst),
        calls,
        "no automatic retry"
    );
    let next = command(
        &f.client,
        &f.base,
        "explicit-file-retry",
        json!([
            {"op":"ready","work_id":work},
            {"op":"start","work_id":work,"temp_id":"next","workspace":workspace}
        ]),
    )
    .await;
    let admitted = post(&f.client, &f.base, "/tickets/dispatch", &next).await;
    assert_eq!(admitted["errors"], json!([]), "{admitted}");
    eprintln!("unknown-file fixture phase: explicit retry dispatched, waiting submitted");
    let completed = tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            let view = post(&f.client, &f.base, "/tickets/inspect", &inspect).await;
            if view["data"][0]["ticket"]["state"] == "submitted" {
                break view;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    eprintln!("unknown-file fixture phase: explicit retry submitted");
    assert_eq!(completed["data"][0]["ticket"]["generation"], 2);
    let submission = completed["data"][0]["submissions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["id"] == completed["data"][0]["ticket"]["current_submission"])
        .unwrap();
    assert_eq!(submission["generation"], 2);
    assert_eq!(submission["stale"], false);
    let accept = command(&f.client, &f.base, "file-retry-accept", json!([
        {"op":"accept","work_id":work,"submission_id":submission["id"],"evidence":["Verified generation 2 exact managed code"]}
    ])).await;
    post(&f.client, &f.base, "/tickets/update", &accept).await;
    eprintln!("unknown-file fixture phase: before accepted Host restart");
    f.restart().await;
    eprintln!("unknown-file fixture phase: accepted Host ready, before inspect");
    let accepted = post(&f.client, &f.base, "/tickets/inspect", &inspect).await;
    assert_eq!(accepted["data"][0]["ticket"]["state"], "accepted");
    assert_eq!(accepted["data"][0]["ticket"]["generation"], 2);
    assert_eq!(
        accepted["data"][0]["ticket"]["current_submission"],
        submission["id"]
    );
    assert_eq!(
        accepted["data"][0]["ticket"]["accepted_submission"],
        submission["id"]
    );
    let submissions = accepted["data"][0]["submissions"].as_array().unwrap();
    assert_eq!(
        submissions.iter().filter(|s| s["stale"] == false).count(),
        1
    );
    assert!(submissions
        .iter()
        .filter(|s| s["id"] != submission["id"])
        .all(|s| s["stale"] == true && s["generation"] == 1 && s["assignment_id"] == assignment));
    f.finish().await;
}

fn git(dir: &Path, args: &[&str]) -> String {
    let result = Command::new("git")
        .args(["-C"])
        .arg(dir)
        .args(args)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    String::from_utf8(result.stdout).unwrap().trim().into()
}

#[actix_web::test]
async fn expired_capacity_lease_cannot_admit_same_worktree_while_native_pid_is_alive() {
    use bamboo_domain::{
        ActorPlacementClass, HostPlacementIntent, HostPlacementRequest, WorkerHostCapabilities,
        WorkerHostRegistration,
    };
    use bamboo_storage::v2::FileHostRegistry;
    use std::collections::BTreeSet;
    let f = Fixture::legacy_worker().await;
    let repo = f.temp.join("repo");
    let tree = f.temp.join("assignment");
    std::fs::create_dir(&repo).unwrap();
    git(&repo, &["init", "-b", "main"]);
    std::fs::write(repo.join("answer.rs"), "pub fn answer() -> u8 { 0 }\n").unwrap();
    git(&repo, &["add", "answer.rs"]);
    git(
        &repo,
        &[
            "-c",
            "user.name=Ticket fixture",
            "-c",
            "user.email=ticket@fixture.invalid",
            "commit",
            "-m",
            "fixture baseline",
        ],
    );
    let base = git(&repo, &["rev-parse", "HEAD"]);
    git(
        &repo,
        &[
            "worktree",
            "add",
            "-b",
            "ticket-code",
            tree.to_str().unwrap(),
        ],
    );
    let tree = tree.canonicalize().unwrap();
    *f.probe.coding_path.lock().unwrap() = Some((
        tree.join("answer-created.rs")
            .to_string_lossy()
            .into_owned(),
        repo.join("answer.rs").to_string_lossy().into_owned(),
    ));
    f.probe.hold_code.store(true, Ordering::SeqCst);
    let contract = json!({"title":"Lease alive fixture","objective":"Create own answer-created.rs; preserve existing answer.rs","constraints":["Own worktree only"],"acceptance":["exact code"],"user_acceptance_required":true,"allowed_tools":["Task","Read","Write"]});
    let create=command(&f.client,&f.base,"two-code",json!([
        {"op":"create","temp_id":"a","kind":"work","parent":null,"depends_on":[],"contract":contract},{"op":"ready","work_id":"a"},
        {"op":"create","temp_id":"b","kind":"work","parent":null,"depends_on":[],"contract":contract},{"op":"ready","work_id":"b"}])).await;
    let created = post(&f.client, &f.base, "/tickets/update", &create).await;
    let a = created["ids"]["a"].as_str().unwrap();
    let b = created["ids"]["b"].as_str().unwrap();
    let workspace = json!({"repo":repo,"base_commit":base,"branch":"ticket-code","worktree":tree,"write_roots":[tree],"claims":[format!("worktree:{}",tree.display())]});
    let start = command(
        &f.client,
        &f.base,
        "start-a",
        json!([{"op":"start","work_id":a,"temp_id":"aa","workspace":workspace}]),
    )
    .await;
    let dispatched = dispatch_with_settings_retry(&f.client, &f.base, &start).await;
    assert_eq!(dispatched["errors"], json!([]), "{dispatched}");
    tokio::time::timeout(Duration::from_secs(30), async {
        while f.probe.held.load(Ordering::SeqCst) != 1 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let host_pid = f.host.as_ref().unwrap().0.id();
    let system = sysinfo::System::new_all().expect("initialize the test process table");
    let pids: Vec<_> = system
        .processes()
        .iter()
        .filter(|(_, p)| {
            p.parent().is_some_and(|id| id.as_u32() == host_pid)
                && p.cmd().iter().any(|arg| arg == "subagent-worker")
        })
        .map(|(id, _)| id.as_u32())
        .collect();
    assert_eq!(
        pids.len(),
        1,
        "one actual native Worker owned by the isolated Host"
    );
    let pid = pids[0];
    assert_eq!(unsafe { libc::kill(pid as i32, 0) }, 0);
    // This is the existing capacity API with a controlled clock, bound to the
    // actual live Run. It is not the pending #1488 activation lease protocol.
    let registry = FileHostRegistry::new(f.temp.join("capacity"))
        .await
        .unwrap();
    let now = chrono::Utc::now();
    let key = dispatched["runtime"][0]["dispatch_key"].as_str().unwrap();
    let observed = fixture::get(&f.client, &f.base, &format!("/tickets/dispatch/{key}")).await;
    let run = observed["receipt"]["run_id"].as_str().unwrap();
    registry
        .observe_host(WorkerHostRegistration {
            host_ref: "fixture".into(),
            mailbox: "fixture".into(),
            role: Some("worker".into()),
            connection_generation: "one".into(),
            credential_expires_at: now + chrono::Duration::minutes(5),
            observed_at: now,
            lease_expires_at: now + chrono::Duration::minutes(2),
            expected_connection_generation: None,
            max_slots: 1,
            capabilities: WorkerHostCapabilities {
                placement_class: ActorPlacementClass::Local,
                project_ids: BTreeSet::new(),
                allow_unscoped_project: true,
                trust_zone: "fixture".into(),
                workspace_labels: BTreeSet::new(),
                executors: BTreeSet::from(["bamboo-runtime".into()]),
                tools: BTreeSet::from(["Write".into()]),
                network_zones: BTreeSet::new(),
                network_isolation: false,
                allowed_permission_modes: None,
            },
        })
        .await
        .unwrap();
    let request = HostPlacementRequest {
        intent: HostPlacementIntent::Auto,
        actor_id: "a".into(),
        run_id: run.into(),
        project_id: None,
        trust_zone: "fixture".into(),
        workspace_label: None,
        executor: "bamboo-runtime".into(),
        required_tools: BTreeSet::from(["Write".into()]),
        network_zone: None,
        require_network_isolation: false,
        effective_permission_mode: bamboo_domain::PermissionMode::Default,
        preferred_host_ref: None,
        now,
        lease_expires_at: now + chrono::Duration::seconds(1),
    };
    let old = registry.reserve_slot(request.clone()).await.unwrap();
    let mut next = request;
    next.actor_id = "b".into();
    next.run_id = "candidate".into();
    next.now = now + chrono::Duration::seconds(2);
    next.lease_expires_at = now + chrono::Duration::seconds(30);
    let reused = registry.reserve_slot(next).await.unwrap();
    assert_eq!(reused.slot, old.slot);
    assert!(reused.epoch > old.epoch);
    assert_eq!(unsafe { libc::kill(pid as i32, 0) }, 0);
    let blocked = command(
        &f.client,
        &f.base,
        "start-b-blocked",
        json!([{"op":"start","work_id":b,"temp_id":"bb","workspace":workspace}]),
    )
    .await;
    let (status, body) = dispatch_response_with_settings_retry(&f.client, &f.base, &blocked).await;
    assert_eq!(status, reqwest::StatusCode::LOCKED, "{body}");
    let response: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        response["error"]["message"],
        "resource_blocked: workspace has an unconfirmed or active owner"
    );
    assert_eq!(
        unsafe { libc::kill(pid as i32, 0) },
        0,
        "original native worker is still alive after the workspace refusal"
    );
    assert_eq!(
        std::fs::read_to_string(tree.join("answer.rs")).unwrap(),
        "pub fn answer() -> u8 { 0 }\n"
    );
    let cancel = command(
        &f.client,
        &f.base,
        "cancel-a",
        json!([{"op":"cancel","work_id":a}]),
    )
    .await;
    post(&f.client, &f.base, "/tickets/update", &cancel).await;
    let inspect = json!({"ids":[a],"depth":0,"sections":["assignments"],"budget_bytes":65536,"fixed_commit":null});
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let view = post(&f.client, &f.base, "/tickets/inspect", &inspect).await;
            if view["data"][0]["assignments"][0]["process_stopped"] == true {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_ne!(
        unsafe { libc::kill(pid as i32, 0) },
        0,
        "owned native process reaped before same-worktree resource release"
    );
    f.probe.release.notify_waiters();
    let start_b = command(
        &f.client,
        &f.base,
        "start-b-after-reap",
        json!([{"op":"start","work_id":b,"temp_id":"bb","workspace":workspace}]),
    )
    .await;
    let provider_calls_before_b = f.probe.calls.load(Ordering::SeqCst);
    let admitted = dispatch_with_settings_retry(&f.client, &f.base, &start_b).await;
    assert_eq!(admitted["errors"], json!([]), "{admitted}");
    let inspect = json!({"ids":[b],"depth":0,"sections":["assignments","submissions"],"budget_bytes":65536,"fixed_commit":null});
    let mut last = post_reap::LastInspect::default();
    let submitted = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let view = post(&f.client, &f.base, "/tickets/inspect", &inspect).await;
            if view["data"][0]["ticket"]["state"] == "submitted" {
                break;
            }
            last.completed += 1;
            last.view = Some(view);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    if submitted.is_err() {
        let evidence = post_reap::timeout_evidence(
            &f,
            b,
            &admitted,
            &last,
            pid,
            provider_calls_before_b,
            &tree,
        )
        .await;
        // The existing fixture teardown reports the owned Host exit and its current-launch log tail.
        panic!("Work B did not submit within 60s after the old Worker was reaped\n{evidence}");
    }
    assert_eq!(
        std::fs::read_to_string(tree.join("answer-created.rs")).unwrap(),
        "pub fn answer() -> u8 { 42 }\n"
    );
    assert_eq!(
        std::fs::read_to_string(tree.join("answer.rs")).unwrap(),
        "pub fn answer() -> u8 { 0 }\n",
        "existing Assignment file remains unchanged"
    );
    f.finish().await;
}

#[actix_web::test]
async fn actual_native_worker_writes_only_its_git_worktree_and_submits_managed_code() {
    let mut f = Fixture::new().await;
    let repo = f.temp.join("repo");
    let workspace = f.temp.join(".bamboo/worktrees/assignment");
    std::fs::create_dir_all(workspace.parent().unwrap()).unwrap();
    std::fs::create_dir(&repo).unwrap();
    git(&repo, &["init", "-b", "main"]);
    std::fs::write(repo.join("answer.rs"), "pub fn answer() -> u8 { 0 }\n").unwrap();
    git(&repo, &["add", "answer.rs"]);
    git(
        &repo,
        &[
            "-c",
            "user.name=Ticket fixture",
            "-c",
            "user.email=ticket@fixture.invalid",
            "commit",
            "-m",
            "fixture baseline",
        ],
    );
    let base = git(&repo, &["rev-parse", "HEAD"]);
    git(
        &repo,
        &[
            "worktree",
            "add",
            "-b",
            "ticket-code",
            workspace.to_str().unwrap(),
        ],
    );
    let workspace = workspace.canonicalize().unwrap();
    let file = workspace.join("answer-created.rs");
    let outside = repo.join("answer.rs");
    let cache = workspace.join(".bamboo/private-state.json");
    std::fs::create_dir(cache.parent().unwrap()).unwrap();
    std::fs::write(&cache, "private runtime state").unwrap();
    *f.probe.coding_path.lock().unwrap() = Some((
        file.to_string_lossy().into_owned(),
        outside.to_string_lossy().into_owned(),
    ));
    let create=command(&f.client,&f.base,"code-create",json!([
        {"op":"create","temp_id":"w","kind":"work","parent":null,"depends_on":[],"contract":{"title":"Code fixture","objective":"Create and verify own answer-created.rs, preserve answer.rs, then submit exact code evidence.","constraints":["Never write the sibling repo or TicketStore"],"acceptance":["answer returns 42"],"user_acceptance_required":true,"allowed_tools":["Task","Read","Write"]}},
        {"op":"set_artifact_verification","work_id":"w","expected_sha256":null,"required_new_files":["answer-created.rs"]},
        {"op":"ready","work_id":"w"}])).await;
    let created = post(&f.client, &f.base, "/tickets/update", &create).await;
    let work = created["ids"]["w"].as_str().unwrap();
    let start=command(&f.client,&f.base,"code-start",json!([{"op":"start","work_id":work,"temp_id":"a","workspace":{"repo":repo.canonicalize().unwrap(),"base_commit":base,"branch":"ticket-code","worktree":workspace,"write_roots":[workspace],"claims":[format!("worktree:{}",workspace.display())]}}])).await;
    let inspect = json!({"ids":[work],"depth":0,"sections":["assignments","submissions"],"budget_bytes":65536,"fixed_commit":null});
    std::fs::write(&file, "existing fixture output").unwrap();
    let response = f
        .client
        .post(format!("{}/tickets/dispatch", f.base))
        .json(&start)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 423);
    assert!(response
        .text()
        .await
        .unwrap()
        .contains("Required new Work file answer-created.rs already exists"));
    let denied = post(&f.client, &f.base, "/tickets/inspect", &inspect).await;
    assert_eq!(denied["data"][0]["ticket"]["state"], "ready");
    assert_eq!(denied["data"][0]["assignments"], json!([]));
    assert_eq!(f.probe.calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        std::fs::read_to_string(&file).unwrap(),
        "existing fixture output"
    );
    std::fs::remove_file(&file).unwrap();

    let started = post(&f.client, &f.base, "/tickets/dispatch", &start).await;
    assert_eq!(started["errors"], json!([]), "{started}");
    let view = tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            let view = post(&f.client, &f.base, "/tickets/inspect", &inspect).await;
            if view["data"][0]["ticket"]["state"] == "submitted" {
                break view;
            }
            assert_ne!(
                view["data"][0]["assignments"][0]["state"],
                "failed",
                "{}",
                std::fs::read_to_string(f.data.join("host.log")).unwrap()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "{}",
            std::fs::read_to_string(f.data.join("host.log")).unwrap()
        )
    });
    assert_eq!(
        std::fs::read_to_string(file).unwrap(),
        "pub fn answer() -> u8 { 42 }\n"
    );
    assert_eq!(
        std::fs::read_to_string(outside).unwrap(),
        "pub fn answer() -> u8 { 0 }\n"
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("answer.rs")).unwrap(),
        "pub fn answer() -> u8 { 0 }\n",
        "existing Assignment file remains unchanged"
    );

    assert_eq!(
        std::fs::read_to_string(cache).unwrap(),
        "private runtime state"
    );
    assert_eq!(view["data"][0]["assignments"][0]["process_stopped"], true);
    assert_eq!(
        view["data"][0]["assignments"][0]["plan"]["steps"][0]["id"],
        "code-step"
    );
    let submission = &view["data"][0]["submissions"][0];
    assert_eq!(submission["artifact_verification"]["status"], "passed");
    assert_eq!(
        submission["artifact_verification"]["required_new_files"],
        json!(["answer-created.rs"])
    );
    assert_eq!(submission["artifacts"].as_array().unwrap().len(), 2);
    assert_eq!(submission["effects"].as_object().unwrap().len(), 1);
    let artifacts = submission["artifacts"].as_array().unwrap();
    let mut contents = Vec::new();
    for artifact in artifacts {
        let response = f
            .client
            .get(format!(
                "{}/tickets/artifacts/{}",
                f.base,
                artifact["sha256"].as_str().unwrap()
            ))
            .send()
            .await
            .unwrap();
        assert!(response.status().is_success());
        contents.push(response.text().await.unwrap());
    }
    assert!(contents.contains(&"pub fn answer() -> u8 { 42 }\n".into()));
    assert!(contents.contains(&"TICKET_CODE_DONE".into()));
    let completed_calls = f.probe.calls.load(Ordering::SeqCst);
    let accept=command(&f.client,&f.base,"code-accept",json!([{"op":"accept","work_id":work,"submission_id":submission["id"],"evidence":["Read exact managed code; own worktree changed and sibling unchanged"]}])).await;
    post(&f.client, &f.base, "/tickets/update", &accept).await;
    f.restart().await;
    let restored = post(&f.client, &f.base, "/tickets/inspect", &inspect).await;
    assert_eq!(restored["data"][0]["ticket"]["state"], "accepted");
    assert_eq!(
        restored["data"][0]["submissions"][0]["artifact_verification"],
        submission["artifact_verification"]
    );
    assert_eq!(f.probe.calls.load(Ordering::SeqCst), completed_calls);
    f.finish().await;
}

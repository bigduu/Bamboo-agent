use super::*;
use bamboo_subagent::executor::{ChildExecutor, HostBridge};
use bamboo_subagent::proto::TerminalStatus;

fn executor(binary: PathBuf) -> ClaudeProfile {
    ClaudeProfile::new(
        Some(binary.to_string_lossy().into_owned()),
        None,
        None,
        None,
        None,
        false,
        vec![],
    )
}
fn run_spec(assignment: &str) -> RunSpec {
    RunSpec {
        assignment: assignment.to_string(),
        logical_session: None,
        project_id: None,
        reasoning_effort: None,
        permission_policy: None,
        messages: Vec::new(),
        activation_run_id: None,
        execution_epoch: 0,
        forwarded_idle_drafts: false,
        forwarded_parent_work: false,
        session_peer_discovery: false,
        session_peer_send: false,
        initial_session_messages: Vec::new(),
        secrets: Default::default(),
    }
}
#[tokio::test]
async fn explicit_deny_fails_before_claude_spawn_without_leaking_rule_resource() {
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("spawned");
    let bin = marker.clone();
    let secret_resource = "TOP_SECRET_CLAUDE_DENY_RESOURCE";
    let mut policy = bamboo_tools::permission::SerializablePermissionConfig::default();
    policy
        .whitelist
        .push(bamboo_tools::permission::PermissionRule::new(
            bamboo_tools::permission::PermissionType::ExecuteCommand,
            secret_resource,
            false,
        ));
    let mut spec = run_spec("must fail closed");
    spec.permission_policy = Some(bamboo_subagent::proto::PermissionPolicyContext {
        revision: 19,
        requested_mode: "auto".to_string(),
        effective_mode: "auto".to_string(),
        bypass_permissions: false,
        auto_approve_permissions: true,
        session_id: "claude-explicit-deny".to_string(),
        workspace_path: None,
        environment_lease: None,
        inherit_session_grants: false,
        policy: serde_json::to_value(policy).unwrap(),
    });
    let (sink, mut rx) = EventSink::channel();

    let outcome = executor(bin)
        .run(
            spec,
            sink,
            SteerInbox::disconnected(),
            CancellationToken::new(),
        )
        .await;

    assert_eq!(outcome.status, TerminalStatus::Error);
    assert!(outcome
        .error
        .as_deref()
        .is_some_and(|error| error.contains("explicit-deny")));
    assert!(!marker.exists(), "Claude process must not be spawned");
    let events = std::iter::from_fn(|| rx.try_recv().ok()).collect::<Vec<_>>();
    assert!(events.iter().any(|event| {
        event["type"] == "permission_posture_activated"
            && event["executor_mapping"] == "claude_code:blocked_explicit_deny"
    }));
    assert!(events.iter().any(|event| event["type"] == "error"));
    assert!(
        !serde_json::to_string(&events)
            .unwrap()
            .contains(secret_resource),
        "deny resources must not be emitted in audit/error events"
    );
}

#[tokio::test]
#[ignore = "run only from scripts/acp_parity/worker.py with a loopback model server"]
async fn real_worker() {
    assert_eq!(
        std::env::var("BAMBOO_ACP_FIXTURE").as_deref(),
        Ok("loopback")
    );
    let case = std::env::var("CASE").unwrap();
    let ws = std::env::current_dir().unwrap();
    let state = PathBuf::from(std::env::var_os("HOME").unwrap()).join("state");
    let readonly = case == "readonly";
    let mut spec = run_spec(&case);
    let mode = std::env::var("WORKER_MODE").unwrap_or_else(|_| "claude".into());
    let codex = mode != "claude";
    let exec: Box<dyn ChildExecutor> = if codex {
        use super::codex::*;
        let interactive = mode == "app_server";
        let resolve = if interactive {
            resolve_codex_app_server_permission_config
        } else {
            resolve_codex_permission_config
        };
        let sandbox = if case == "workspace" {
            "workspace-write"
        } else {
            "read-only"
        };
        let permissions = resolve(Some(sandbox), None, false, false, None, false, true)
            .unwrap()
            .with_provisioned_permission_resolution(
                bamboo_domain::resolve_permission_mode(
                    bamboo_domain::SessionPermissionMode::Default,
                    bamboo_domain::PermissionMode::Default,
                ),
                "fixture".into(),
            );
        let token = std::env::var("BAMBOO_TEST_TOKEN").unwrap();
        spec.secrets.codex_provider_token = Some(bamboo_subagent::proto::SecretValue::new(token));
        let auth = resolve_codex_auth_config(
            Some("bamboo"),
            false,
            Some(std::env::var("FIXTURE_URL").unwrap()),
            None,
            None,
            &[],
            &[],
        )
        .unwrap();
        Box::new(
            CodexProfile::new(
                None,
                Some("gpt-5.4".into()),
                Some(ws.to_string_lossy().into_owned()),
                Some(state),
                vec![],
                auth,
                permissions,
            )
            .await
            .unwrap(),
        )
    } else {
        Box::new(
            ClaudeProfile::new(
                None,
                None,
                None,
                Some(ws.to_string_lossy().into_owned()),
                Some(state),
                false,
                vec![
                    "ANTHROPIC_BASE_URL".into(),
                    "ANTHROPIC_API_KEY".into(),
                    "CLAUDE_CONFIG_DIR".into(),
                    "MAX_RETRIES".into(),
                    "CLAUDE_CODE_MAX_RETRIES".into(),
                    "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC".into(),
                ],
            )
            .with_provisioned_tool_policy(vec![], readonly),
        )
    };
    if case == "resume" || case == "missing" {
        spec.messages
            .push(json!({"role":"user","content":"fallback"}));
    }
    let (sink, mut rx) = EventSink::channel();
    let (bridge, mut requests) = HostBridge::channel();
    let cancel = CancellationToken::new();
    let token = cancel.clone();
    let notify = ws.join("waiting");
    let task = tokio::spawn(async move {
        while !notify.exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        token.cancel();
    });
    let allow = case == "allow";
    let approvals = tokio::spawn(async move {
        let mut seen = 0;
        while let Some(r) = requests.recv().await {
            seen += 1;
            assert_eq!(seen, 1);
            if codex {
                assert_eq!(r.body["tool_name"], "Bash");
                assert!(r.body["input"]["command"]
                    .as_str()
                    .unwrap()
                    .contains(ws.join("approved").to_str().unwrap()));
            } else {
                assert_eq!(r.body["tool_name"], "Write");
                assert_eq!(
                    r.body["input"]["file_path"].as_str(),
                    ws.join("approved").to_str()
                );
            }
            let _ = r.reply.send(json!({"approved":allow}));
        }
        seen
    });
    let result = timeout(
        Duration::from_secs(42),
        exec.run(
            spec,
            sink.with_host_bridge(bridge),
            SteerInbox::disconnected(),
            cancel,
        ),
    )
    .await
    .expect("worker failed to terminate");
    task.abort();
    assert_eq!(
        approvals.await.unwrap(),
        usize::from(matches!(case.as_str(), "deny" | "allow"))
    );
    if case == "cancel" || (codex && case == "deny") {
        assert_eq!(result.status, TerminalStatus::Cancelled);
        while let Some(event) = rx.recv().await {
            assert_ne!(event["type"], "complete");
        }
    } else if case == "revoked" {
        assert_eq!(result.status, TerminalStatus::Error);
        assert!(result.error.unwrap().contains("-32000"));
    } else {
        assert_eq!(
            result.status,
            TerminalStatus::Completed,
            "{:?}",
            result.error
        );
        assert!(result.result.unwrap().contains("acknowledged"));
    }
}

#[cfg(unix)]
#[tokio::test]
async fn only_one_matching_permission_can_reach_host() {
    let ack_dir = tempfile::tempdir().unwrap();
    let ack = ack_dir.path().join("host-received");
    let mut command = Command::new("python3");
    command.env("HOST_ACK", &ack);
    command.arg("-c").arg(r#"
import json, sys
def read(): return json.loads(sys.stdin.readline())
def send(**data): print(json.dumps(dict(jsonrpc='2.0', **data)),flush=True)
def reply(msg, **result): send(id=msg['id'],result=result)
reply(read(),protocolVersion=1,agentInfo=dict(name='fixture',version='1'))
reply(read(),sessionId='s',modes=dict(currentModeId='default',availableModes=[dict(id='default')]))
prompt=read()
assert prompt['method']=='session/prompt'
send(method='session/request_permission',id='pending',params=dict(sessionId='s',
    options=[dict(kind='allow_once',optionId='yes'),dict(kind='reject_once',optionId='no')],
    toolCall=dict(name='Edit',toolCallId='withdrawn',rawInput=dict(file_path='x'))))
import time, os
while not os.path.exists(os.environ["HOST_ACK"]): time.sleep(0.01)
send(method='$/cancel_request',params=dict(requestId='pending'))
for number, session in enumerate(['foreign','s','s']):
    send(method='session/request_permission',id=number,params=dict(sessionId=session,
        options=[dict(kind='allow_once',optionId='yes'),dict(kind='reject_once',optionId='no')],
        toolCall=dict(name='Write',toolCallId='one',rawInput=dict(file_path='x'))))
    decision=read()
    assert decision['id']==number
    assert decision['result']['outcome']==(dict(outcome='selected',optionId='yes') if number==1 else dict(outcome='cancelled'))
reply(prompt,stopReason='end_turn')
"#);
    let a = Activation {
        command,
        name: "fixture",
        version: "1",
        mode: "default".into(),
        params: json!({}),
        binding: json!(null),
        state: None,
        relay: true,
    };
    let (bridge, mut requests) = HostBridge::channel();
    let (sink, _rx) = EventSink::channel();
    let host = tokio::spawn(async move {
        let mut withdrawn = requests.recv().await.unwrap();
        assert_eq!(withdrawn.body["tool_name"], "Edit");
        std::fs::write(ack, b"ready").unwrap();
        timeout(Duration::from_secs(3), withdrawn.reply.closed())
            .await
            .unwrap();
        let request = requests.recv().await.unwrap();
        assert_eq!(request.body["tool_name"], "Write");
        request.reply.send(json!({"approved":true})).unwrap();
        assert!(requests.recv().await.is_none());
    });
    let outcome = timeout(
        Duration::from_secs(15),
        run(
            a,
            run_spec("test"),
            &sink.with_host_bridge(bridge),
            SteerInbox::disconnected(),
            CancellationToken::new(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(outcome.status, TerminalStatus::Completed);
    host.await.unwrap();
}

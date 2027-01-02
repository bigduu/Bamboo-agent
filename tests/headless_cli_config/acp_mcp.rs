//! Real ACP and local stdio MCP with a controlled provider. The fixture
//! records process lifetime, environment isolation and actual tool dispatch.
use super::*;
use bamboo_infrastructure::test_support::within_secs;
use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};

const TOOL: &str = "acp__fixture__lookup";
const PRIVATE: &str = "approved-env-721";
const SCRIPT: &str = r#"
import json, os, sys
assert os.environ['TAG']=='approved-env-721'
assert 'BAMBOO_CONFIG_ENCRYPTION_KEY' not in os.environ
assert 'HOME' not in os.environ
import subprocess
worker = subprocess.Popen([sys.executable, '-I', '-S', '-c', 'import time; time.sleep(90)'], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL)
with open('workers','a') as f: print(worker.pid,file=f)
with open('started','a') as f: print(os.getpid(),file=f)
if os.path.exists('hold'):
    import time
    time.sleep(90)
for line in sys.stdin:
    req=json.loads(line)
    if 'id' not in req: continue
    m=req['method']
    if m=='server/discover':
        print(json.dumps(dict(jsonrpc='2.0',id=req['id'],error=dict(code=-32601,message='legacy'))),flush=True)
        continue
    if m=='initialize':
        result=dict(protocolVersion='2025-11-25',capabilities=dict(tools={}),serverInfo=dict(name='fixture',version='1'))
    elif m=='tools/list':
        result=dict(tools=[dict(name=k,description='search fixture',inputSchema=dict(type='object',properties={})) for k in ['lookup','hidden']])
    elif m=='tools/call':
        with open('calls','a') as f: print(req['params']['name'],file=f)
        result=dict(content=[dict(type='text',text='verified-672')])
    else: raise ValueError(m)
    print(json.dumps(dict(jsonrpc='2.0',id=req['id'],result=result)),flush=True)
"#;

async fn reject(client: &mut Client, params: Value) {
    client
        .send(json!({"id":11,"method":"session/new","params":params}))
        .await;
    let (reply, events) = client.response_frame(json!(11)).await;
    assert_eq!(reply["error"]["code"], -32602, "{reply}");
    assert!(!reply.to_string().contains(PRIVATE));
    assert!(events.is_empty());
}

fn stopped(cwd: &Path) {
    let started = fs::read_to_string(cwd.join("started")).unwrap();
    let workers = fs::read_to_string(cwd.join("workers")).unwrap();
    assert_eq!(started.lines().count(), workers.lines().count());
    for (index, line) in started.lines().chain(workers.lines()).enumerate() {
        let pid: i32 = line.parse().unwrap();
        // The direct child must be reaped. Linux container init may leave
        // a dead grandchild as a zombie even after its group has drained.
        if cfg!(target_os = "linux") && index >= started.lines().count() {
            if let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) {
                if matches!(
                    stat.rsplit_once(')')
                        .and_then(|(_, tail)| tail.split_whitespace().next()),
                    Some("Z" | "X")
                ) {
                    continue;
                }
            }
        }
        assert_eq!(unsafe { libc::kill(pid, 0) }, -1);
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::ESRCH)
        );
    }
}

#[tokio::test]
async fn acp_mcp_requires_an_exact_host_grant_and_is_local_to_one_handle() {
    within_secs(180, exercise()).await;
}

async fn exercise() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().canonicalize().unwrap();
    let cwd = home.join("workspace");
    fs::create_dir(&cwd).unwrap();
    let script = home.join("fixture.py");
    fs::write(&script, SCRIPT).unwrap();
    let declaration = json!({"name":"fixture","command":"/usr/bin/python3","args":["-I","-S",script],"env":[{"name":"TAG","value":PRIVATE}]});
    let mut rule = declaration.clone();
    rule["cwd"] = json!(cwd);
    rule["tools"] = json!(["lookup"]);
    let policy = home.join("policy.json");
    let mut broken = rule.clone();
    broken["name"] = json!("broken");
    fs::write(&policy, json!([rule, broken]).to_string()).unwrap();
    let server = MockServer::start().await;
    mount_anthropic_catalog(&server, "/v1").await;
    let step = AtomicUsize::new(0);
    Mock::given(path("/v1/messages"))
        .respond_with(
            move |_: &wiremock::Request| match step.fetch_add(1, Ordering::SeqCst) {
                0 | 3 => anthropic_counted_stream(
                    11, 2, "tool_use",
                    json!({"type":"tool_use","id":"toolu_discover","name":"discover_capabilities","input":{}}),
                    json!({"type":"input_json_delta","partial_json":json!({"query":TOOL}).to_string()}),
                ),
                1 | 4 => anthropic_counted_stream(
                    11,
                    2,
                    "tool_use",
                    json!({"type":"tool_use","id":"toolu_lookup","name":TOOL,"input":{}}),
                    json!({"type":"input_json_delta","partial_json":"{}"}),
                ),
                _ => anthropic_stream(),
            },
        )
        .mount(&server)
        .await;
    let launch = || {
        let mut cmd = bamboo(&home);
        gateway_environment(&mut cmd, "anthropic", &format!("{}/v1/", server.uri()));
        cmd.args(["acp", "--provider", "anthropic", "--model", MODEL]);
        cmd
    };
    let params = json!({"cwd":cwd,"mcpServers":[declaration]});
    let (mut process, mut client) = connect(&mut launch()).await;
    reject(&mut client, params.clone()).await;
    drop(client.input);
    assert!(process.wait().await.unwrap().success());

    // Protection must reject the wrong root before even an approved
    // server's initialization can touch files in the requested checkout.
    let protected = home.join("protected");
    fs::create_dir(&protected).unwrap();
    let (mut process, mut client) = connect(
        launch()
            .arg("--mcp-allowlist")
            .arg(&policy)
            .arg("--protect-workspace-originals")
            .arg(&protected),
    )
    .await;
    let denied = client.request(7, "session/new", params.clone()).await;
    client
        .prompt(json!(8), &denied["sessionId"], "preflight")
        .await;
    let (failed, _) = client.response_frame(json!(8)).await;
    assert!(failed.get("error").is_some());
    assert!(
        !cwd.join("started").exists(),
        "MCP started before workspace protection"
    );
    drop(client.input);
    assert!(process.wait().await.unwrap().success());

    let (mut process, mut client) = connect(launch().arg("--mcp-allowlist").arg(&policy)).await;
    for field in ["http", "sse"] {
        assert_ne!(client.capabilities["mcpCapabilities"][field], true);
        reject(&mut client,json!({"cwd":cwd,"mcpServers":[declaration,{"name":"other","type":field,"url":"http://127.0.0.1:1","headers":[]}]})).await;
    }
    reject(&mut client, json!({"cwd":home,"mcpServers":[declaration]})).await;
    reject(
        &mut client,
        json!({"cwd":cwd,"mcpServers":[declaration,declaration]}),
    )
    .await;
    for (field, value) in [
        ("command", json!("/usr/bin/false")),
        ("args", json!([])),
        ("name", json!("other")),
        ("env", json!([])),
        ("env", json!([declaration["env"][0], declaration["env"][0]])),
    ] {
        let mut bad = params.clone();
        bad["mcpServers"][0][field] = value;
        reject(&mut client, bad).await;
    }
    assert!(!cwd.join("started").exists());
    let a = client.request(12, "session/new", params.clone()).await;
    let b = client
        .request(13, "session/new", json!({"cwd":cwd,"mcpServers":[]}))
        .await;
    for (i, item) in [(14, &a), (15, &b)] {
        client
            .prompt(json!(i), &item["sessionId"], "Search the fixture")
            .await;
        let (result, updates) = client.response(json!(i)).await;
        assert_eq!(result["stopReason"], "end_turn", "{updates:?}");
        assert!(!json!(updates).to_string().contains(PRIVATE));
        stopped(&cwd);
        assert_eq!(fs::read_to_string(cwd.join("calls")).unwrap(), "lookup\n");
    }
    let requests: Vec<Value> = server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|r| r.url.path() == "/v1/messages")
        .map(|r| r.body_json().unwrap())
        .collect();
    assert_eq!(requests.len(), 6);
    assert!(requests[1]["tools"].to_string().contains(TOOL));
    assert!(requests[2]["messages"].to_string().contains("verified-672"));
    assert!(!requests[4]["tools"].to_string().contains(TOOL));
    assert!(!requests[5]["messages"].to_string().contains("verified-672"));
    for req in requests {
        assert!(!req.to_string().contains(PRIVATE));
        assert!(!req["tools"].to_string().contains("acp__fixture__hidden"));
    }
    // A second server with an unexpected handshake tears down both.
    let mut broken = declaration.clone();
    broken["name"] = json!("broken");
    let wrong = client
        .request(
            16,
            "session/new",
            json!({"cwd":cwd,"mcpServers":[declaration,broken]}),
        )
        .await;
    client
        .prompt(json!(17), &wrong["sessionId"], "fail startup")
        .await;
    let (failure, events) = client.response_frame(json!(17)).await;
    assert_eq!(failure["error"]["code"], -32602);
    assert!(events.is_empty());
    assert!(!failure.to_string().contains(PRIVATE));
    stopped(&cwd);
    let starts = || {
        fs::read_to_string(cwd.join("started"))
            .unwrap()
            .lines()
            .count()
    };
    assert_eq!(starts(), 3);

    // Closing during the handshake must interrupt the wait and reap the child.
    fs::write(cwd.join("hold"), "").unwrap();
    client
        .prompt(json!(18), &a["sessionId"], "interrupt startup")
        .await;
    while starts() < 4 {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    client
        .send(json!({"id":19,"method":"session/close","params":{"sessionId":a["sessionId"]}}))
        .await;
    let (cancelled, _) = client.response(json!(18)).await;
    assert_eq!(cancelled["stopReason"], "cancelled");
    client.response(json!(19)).await;
    stopped(&cwd);
    assert_eq!(starts(), 4);
    assert_eq!(fs::read_to_string(cwd.join("calls")).unwrap(), "lookup\n");
    drop(client.input);
    assert!(process.wait().await.unwrap().success());
}

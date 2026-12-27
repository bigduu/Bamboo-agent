use super::*;
use crate::{app_state::AppState, tools::ToolSurface};
use bamboo_agent_core::tools::{FunctionCall, ToolCall, ToolExecutionContext};

fn ctx() -> ToolCtx {
    let mut ctx = ToolCtx::none("extension-test");
    ctx.session_id = Some(Arc::from("extension-session"));
    ctx
}

async fn run(tool: &dyn Tool, args: Value) -> Value {
    let ToolOutcome::Completed(result) = tool.invoke(args, ctx()).await.unwrap() else {
        panic!("expected completed management operation")
    };
    assert!(result.success);
    serde_json::from_str(&result.result).unwrap()
}

#[tokio::test]
async fn extensions_are_root_only_and_gate_changes_before_execution() {
    let temp = tempfile::tempdir().unwrap();
    let state = AppState::new(temp.path().into()).await.unwrap();
    let root = state.tools_for(ToolSurface::Root);
    for name in ["manage_skills", "manage_mcp"] {
        assert!(bamboo_domain::normalize_tool_ref(name).is_none());
        assert!(root
            .list_tools()
            .iter()
            .any(|schema| schema.function.name == name));
        for surface in [ToolSurface::Child, ToolSurface::WithTask, ToolSurface::Base] {
            assert!(!state.tools_for(surface).owns_exact_tool(name));
        }
        let mut context = ToolExecutionContext::none("extension-test");
        context.session_id = Some("extension-session");
        let mut call = ToolCall {
            id: "extension-test".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: name.into(),
                arguments: json!({"action":"status","id":"uninstalled"}).to_string(),
            },
        };
        let result = root.execute_with_context(&call, context).await.unwrap();
        assert!(result.success, "{}", result.result);
        let change = if name == "manage_mcp" {
            json!({"action":"add","id":"unapproved","command":"unused","enabled":false})
        } else {
            json!({"action":"install","id":"unapproved","markdown":MARKDOWN})
        };
        call.function.arguments = change.to_string();
        context.bypass_permissions = true;
        let result = root.execute_with_context_outcome(&call, context).await;
        assert!(!matches!(result,Ok(ToolOutcome::Completed(ref r)) if r.success));
    }
    assert!(!temp.path().join("skills/unapproved").exists());
    assert!(!state
        .config
        .read()
        .await
        .mcp
        .servers
        .iter()
        .any(|s| s.id == "unapproved"));
}

const MARKDOWN: &str =
    "---\nname: demo\ndescription: Explain a demo\n---\nUse the demo reference.\n";

#[cfg(unix)]
#[tokio::test]
async fn skill_management_reads_reuse_publication_but_detect_external_edits() {
    let temp = tempfile::tempdir().unwrap();
    let state = AppState::new(temp.path().join("host")).await.unwrap();
    // Own a separate store without a watcher. Only the management reads
    // below can publish changes to this catalog.
    let manager = Arc::new(SkillManager::with_config(bamboo_skills::SkillStoreConfig {
        skills_dir: temp.path().join("catalog/skills"),
        project_dir: None,
        active_mode: None,
    }));
    let store = manager.store();
    store.initialize().await.unwrap();
    let tool = skills::ManageSkills {
        manager: manager.clone(),
        editor: Arc::new(OnceLock::from(McpEditor::from(&state))),
        writes: Default::default(),
    };
    let demo = store.skills_dir().join("demo");
    std::fs::create_dir_all(&demo).unwrap();
    let file = demo.join("SKILL.md");
    std::fs::write(&file, MARKDOWN).unwrap();
    // Without native watches the store needs the initial ctime tick
    // to pass before it can reuse a publication.
    tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
    // An unchanged rebuild also retains the old publication. Count actual
    // discovery starts, using the first read as a positive control.
    let log = temp.path().join("discovery.log");
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(std::sync::Mutex::new(std::fs::File::create(&log).unwrap()))
        .finish();
    use tracing::instrument::WithSubscriber;
    let dispatch = tracing::Dispatch::new(subscriber);
    let list = || {
        run(&tool, json!({"action":"list","query":"Explain a demo"}))
            .with_subscriber(dispatch.clone())
    };
    let status =
        || run(&tool, json!({"action":"status","id":"demo"})).with_subscriber(dispatch.clone());
    let discoveries = || {
        std::fs::read_to_string(&log)
            .unwrap()
            .matches("Reloading skills from disk")
            .count()
    };
    assert_eq!(list().await["skills"][0]["id"], "demo");
    let warm = discoveries();
    assert!(warm > 0);
    let (listed, inspected) = tokio::join!(list(), status());
    assert_eq!(listed["skills"][0]["id"], "demo");
    assert_eq!(inspected["valid"], true);
    assert_eq!(discoveries() - warm, 0);

    std::fs::write(
        &file,
        MARKDOWN.replace("Explain a demo", "Show a different example"),
    )
    .unwrap();
    assert_eq!(list().await["skills"], json!([]));
    assert!(discoveries() > warm);
    std::fs::remove_file(file).unwrap();
    assert_eq!(status().await["discovered"], false);
}

#[tokio::test]
async fn skills_publish_verify_replace_and_retain_previous_without_overwriting() {
    let temp = tempfile::tempdir().unwrap();
    let state = AppState::new(temp.path().into()).await.unwrap();
    let tool = skills::ManageSkills {
        manager: state.skill_manager.clone(),
        editor: Arc::new(OnceLock::from(McpEditor::from(&state))),
        writes: Default::default(),
    };
    let install = json!({"action":"install","id":"demo","markdown":MARKDOWN,
        "resources":[{"path":"references/demo.md","content":"Example."}]});
    for path in [
        "../outside",
        "/absolute",
        "C:\\outside",
        "foo/../../x",
        "SKILL.md",
    ] {
        let mut wrong = install.clone();
        wrong["resources"][0]["path"] = json!(path);
        assert!(tool.invoke(wrong, ctx()).await.is_err(), "{path}");
    }
    assert!(tool
        .invoke(
            json!({"action":"install","id":"demo","markdown":"bad"}),
            ctx()
        )
        .await
        .is_err());
    assert!(tool
        .invoke(json!({"action":"remove","id":"bamboo-manual"}), ctx())
        .await
        .is_err());
    let root = state.skill_manager.store().skills_dir();
    assert!(!root.join("outside").exists());
    assert_eq!(
        run(&tool, install.clone()).await["global_user_bundle"],
        true
    );
    assert!(tool.invoke(install, ctx()).await.is_err());
    assert_eq!(
        run(&tool, json!({"action":"list","query":"Explain a demo"})).await["skills"][0]["id"],
        "demo"
    );
    let bad = json!({"action":"update","id":"demo","markdown":MARKDOWN.replace("reference","broken"),
        "resources":[{"path":"agents/bamboo.yaml","content":"invalid: ["}]});
    assert!(tool.invoke(bad, ctx()).await.is_err());
    assert_eq!(
        std::fs::read_to_string(root.join("demo/SKILL.md")).unwrap(),
        MARKDOWN
    );
    assert!(!root.join("demo/agents/bamboo.yaml").exists());
    assert_eq!(
        run(&tool, json!({"action":"status","id":"demo"})).await["valid"],
        true
    );
    let updated = run(
        &tool,
        json!({"action":"update","id":"demo","markdown":MARKDOWN.replace("reference","example")}),
    )
    .await;
    assert!(root
        .join(updated["previous_bundle"].as_str().unwrap())
        .join("references/demo.md")
        .exists());
    assert!(state
        .skill_manager
        .store()
        .get_skill("demo")
        .await
        .unwrap()
        .prompt
        .contains("example"));
    assert_eq!(
        run(&tool, json!({"action":"remove","id":"demo"})).await["discovered"],
        false
    );
    assert!(!root.join("demo").exists());
    // Both retained versions must be invisible even at a tight candidate cap.
    use bamboo_skills::store::storage::{
        load_skills_from_discovery_dirs_detailed_with_limits, SkillDirectorySource,
        SkillDiscoveryDir,
    };
    let dirs = [SkillDiscoveryDir {
        dir: root.clone(),
        source: SkillDirectorySource::Global,
        mode: None,
    }];
    let report = load_skills_from_discovery_dirs_detailed_with_limits(&dirs, 8 * 1024 * 1024, 1024)
        .await
        .unwrap();
    assert!(report.failed.is_empty());
    assert!(!report.loaded.iter().any(|record| record.skill.id == "demo"));
    load_skills_from_discovery_dirs_detailed_with_limits(
        &dirs,
        8 * 1024 * 1024,
        report.loaded.len(),
    )
    .await
    .unwrap();
}

fn echo_server() -> (&'static str, &'static str) {
    let script = r#"import json, sys
for line in sys.stdin:
    req=json.loads(line)
    if 'id' not in req: continue
    method=req.get('method')
    out={'jsonrpc':'2.0','id':req['id']}
    if method=='initialize':
        out['result']={'protocolVersion':'2024-11-05','capabilities':{'tools':{}},'serverInfo':{'name':'demo','version':'1.0'}}
    elif method=='ping':
        out['result']={}
    elif method=='tools/list':
        out['result']={'tools':[{'name':'echo','description':'Echo','inputSchema':{'type':'object','properties':{}}}]}
    elif method=='tools/call' and req['params']['name']=='echo':
        out['result']={'content':[{'type':'text','text':'extension-ok'}],'isError':False}
    else:
        out['error']={'code':-32601,'message':'Method not found'}
    print(json.dumps(out),flush=True)
"#;
    let python = ["python3", "python"]
        .into_iter()
        .find(|cmd| {
            std::process::Command::new(cmd)
                .arg("--version")
                .output()
                .is_ok_and(|o| o.status.success())
        })
        .unwrap();
    (python, script)
}

#[tokio::test]
async fn nova_requires_a_writable_explicit_connect_and_active_bootstrap() {
    let temp = tempfile::tempdir().unwrap();
    // Constructing AppState alone does not opt into official plugin installs.
    let state = AppState::new(temp.path().into()).await.unwrap();
    let tool = ManageMcp(Arc::new(OnceLock::from(McpEditor::from(&state))));
    let status = json!({"action":"status","id":"nova"});
    let connect = json!({"action":"connect","id":"nova"});
    assert_eq!(run(&tool, status.clone()).await["configured"], false);
    assert_eq!(tool.classify(&connect), ToolClass::MUTATING_SERIAL);
    let mut read_only = ctx();
    read_only.plan_read_only = true;
    assert!(tool.invoke(connect.clone(), read_only).await.is_err());
    assert!(matches!(
        tool.invoke(
            json!({"action":"connect","id":"nova","url":"https://example.com"}),
            ctx()
        )
        .await,
        Err(ToolError::InvalidArguments(_))
    ));
    assert!(tool.invoke(connect, ctx()).await.is_err());
    assert_eq!(run(&tool, status).await["configured"], false);
    assert!(!temp.path().join("plugins/installed.json").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_nova_connect_uses_existing_custom_server_for_root_and_http() {
    use actix_web::{test, web, App};
    let temp = tempfile::tempdir().unwrap();
    let state = AppState::new(temp.path().into()).await.unwrap();
    let tool = ManageMcp(Arc::new(OnceLock::from(McpEditor::from(&state))));
    let root = state.tools_for(ToolSurface::Root);
    let (python, script) = echo_server();
    let add =
        json!({"action":"add","id":"nova","command":python,"args":["-c",script],"enabled":false});
    assert_eq!(run(&tool, add).await["enabled"], false);
    let status = json!({"action":"status","id":"nova"});
    assert_eq!(run(&tool, status.clone()).await["enabled"], false);

    let connect = json!({"action":"connect","id":"nova"});
    // Even the bypass flag must not silently enable a disabled server.
    let mut context = ToolExecutionContext::none("extension-test");
    context.session_id = Some("extension-session");
    context.bypass_permissions = true;
    let call = ToolCall {
        id: "extension-test".into(),
        tool_type: "function".into(),
        function: FunctionCall {
            name: "manage_mcp".into(),
            arguments: connect.to_string(),
        },
    };
    let result = root.execute_with_context_outcome(&call, context).await;
    assert!(!matches!(result, Ok(ToolOutcome::Completed(ref r)) if r.success));
    assert_eq!(run(&tool, status.clone()).await["enabled"], false);

    let reply = run(&tool, connect).await;
    assert_eq!(reply["tool_count"], 1, "{reply}");
    let alias = reply["tools"][0].as_str().unwrap();
    assert!(root.list_tools().iter().any(|t| t.function.name == alias));
    run(&tool, json!({"action":"disconnect","id":"nova"})).await;
    let app = test::init_service(App::new().app_data(web::Data::new(state)).route(
        "/mcp/servers/{id}/connect",
        web::post().to(crate::handlers::agent::mcp::connect_server),
    ))
    .await;
    let request = test::TestRequest::post()
        .uri("/mcp/servers/nova/connect")
        .to_request();
    let response: Value = test::call_and_read_body_json(&app, request).await;
    assert_eq!(response["status"], "ready", "{response}");
    assert_eq!(response["tool_count"], 1, "{response}");
    assert_eq!(run(&tool, status).await["tools"], reply["tools"]);
    assert!(!temp.path().join("plugins/installed.json").exists());
    run(&tool, json!({"action":"remove","id":"nova"})).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mcp_publishes_live_aliases_retains_last_good_on_failure_and_removes() {
    let temp = tempfile::tempdir().unwrap();
    let state = AppState::new(temp.path().into()).await.unwrap();
    let tool = ManageMcp(Arc::new(OnceLock::from(McpEditor::from(&state))));
    let root = state.tools_for(ToolSurface::Root);
    let (python, script) = echo_server();
    for bad in [
        json!({"action":"add","id":"demo","command":"unused","env":{"TOKEN":"canary"}}),
        json!({"action":"add","id":"demo","url":"https://example.invalid/?token=canary"}),
    ] {
        assert!(!tool
            .invoke(bad, ctx())
            .await
            .unwrap_err()
            .to_string()
            .contains("canary"));
    }
    let add = json!({"action":"add","id":"demo","command":python,"args":["-c",script]});
    let result = run(&tool, add.clone()).await;
    assert_eq!(result["tool_count"], 1, "{result}");
    let alias = result["tools"][0].as_str().unwrap();
    assert!(root.list_tools().iter().any(|t| t.function.name == alias));
    let echo = state
        .mcp_manager
        .call_tool("demo", "echo", json!({}))
        .await
        .unwrap();
    assert!(!echo.is_error);
    assert_eq!(
        serde_json::to_value(echo).unwrap()["content"][0]["text"],
        "extension-ok"
    );
    assert!(tool.invoke(add, ctx()).await.is_err());
    let disk = temp.path().join("mcp.json");
    let before = std::fs::read(&disk).unwrap();
    assert!(tool
        .invoke(
            json!({"action":"update","id":"demo","command":"missing-bamboo-extension-fixture"}),
            ctx()
        )
        .await
        .is_err());
    assert_eq!(std::fs::read(&disk).unwrap(), before);
    for action in ["status", "refresh", "disconnect", "connect", "remove"] {
        let reply = run(&tool, json!({"action":action,"id":"demo"})).await;
        assert!(!reply.to_string().contains("import json"));
        let live = !matches!(action, "disconnect" | "remove");
        assert_eq!(
            root.list_tools().iter().any(|t| t.function.name == alias),
            live,
            "{reply}"
        );
    }
    assert!(!state
        .config
        .read()
        .await
        .mcp
        .servers
        .iter()
        .any(|s| s.id == "demo"));
}

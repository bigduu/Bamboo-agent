//! A real chat turn and coordinator with local model and check observations.
use super::*;
use bamboo_domain::{ConditionWait, ForgeProof, Observation, WaitReceipt};
use bamboo_engine::session_app::child_completion_coordinator::HostConditions;
use bamboo_orchestration::conditions::LAST_WAIT;
use tokio::sync::oneshot;

struct Checks(mpsc::UnboundedSender<(ConditionWait, oneshot::Sender<Observation>)>);

#[async_trait::async_trait]
impl HostConditions for Checks {
    async fn observe(
        &self,
        _: &Session,
        plan: &ConditionWait,
        values: &mut [Observation],
        _: &mut BTreeMap<usize, ForgeProof>,
    ) {
        let (tx, rx) = oneshot::channel();
        self.0.send((plan.clone(), tx)).unwrap();
        values[0] = rx.await.unwrap();
    }
}

async fn next<T>(rx: &mut mpsc::UnboundedReceiver<T>) -> T {
    tokio::time::timeout(WAIT, rx.recv())
        .await
        .expect("CI wait step")
        .unwrap()
}

#[actix_web::test]
async fn one_subagent_wait_resumes_after_ci_without_model_polls() {
    let home = tempfile::tempdir().unwrap();
    let (tx, mut turns) = mpsc::unbounded_channel();
    let provider = Arc::new(LocalProvider {
        requests: tx,
        calls: AtomicUsize::new(0),
        max_requests: 2,
    });
    let (tx, mut probes) = mpsc::unbounded_channel();
    let checks: Arc<dyn HostConditions> = Arc::new(Checks(tx));
    let mut state = Box::pin(host(home.path(), provider.clone())).await;
    state.bash_resume_hook = Arc::new(
        (*state.child_completion_coordinator)
            .clone()
            .with_conditions(Arc::downgrade(&checks)),
    );
    let state = web::Data::new(state);
    let mut root = Session::new("ci-wait", native_work::MODEL);
    root.set_workspace_path_meta(home.path().to_string_lossy().to_string());
    root.title = "CI status".into();
    root.title_generated = true;
    state.storage.save_session(&root).await.unwrap();
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    owner_post!(
        app,
        "/api/v1/chat",
        &json!({"session_id":root.id,"message":"Wait for the checks on PR 42.","model":native_work::MODEL}),
        StatusCode::ACCEPTED
    );
    let turn = next(&mut turns).await;
    let subagent = turn
        .tools
        .iter()
        .find(|tool| tool.function.name == "SubAgent")
        .unwrap();
    let until = &subagent.function.parameters["properties"]["until"];
    assert!(until["properties"]["conditions"]["description"]
        .as_str()
        .is_some_and(|guide| guide.contains("ci_passed")));
    let plan = json!({
        "repository":"team/app", "head":"a".repeat(40), "base":"dev", "deadline_ms":60000,
        "conditions":[{"kind":"ci_passed","target":"42"}]
    });
    model_tool(
        turn,
        "wait-for-checks",
        "SubAgent",
        json!({"intent":"wait","until":plan}),
    );
    let expected: ConditionWait = serde_json::from_value(plan).unwrap();
    let (first, reply) = next(&mut probes).await;
    assert_eq!(first, expected);
    reply.send(Observation::Pending).unwrap();
    let (second, reply) = next(&mut probes).await;
    assert_eq!(second, expected);
    let saved = state.storage.load_session(&root.id).await.unwrap().unwrap();
    assert!(saved.has_runtime_wait());
    assert!(!saved.metadata.contains_key(LAST_WAIT));
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    reply.send(Observation::Satisfied).unwrap();

    let resumed = next(&mut turns).await;
    let result = model_tool_result(&resumed, "wait-for-checks");
    assert_eq!(result["status"], "waiting");
    let notice = resumed
        .messages
        .iter()
        .find(|m| m.content.contains("Host condition result"))
        .expect("the resumed model receives the check result");
    assert!(notice.content.contains("ci_passed"));
    assert!(notice.content.contains(expected.head.as_deref().unwrap()));
    assert!(notice.content.contains(r#""satisfied":true"#));
    resumed
        .reply
        .send(LLMChunk::Token("CI passed.".into()))
        .unwrap();
    let saved = tokio::time::timeout(WAIT, async {
        loop {
            let saved = state.storage.load_session(&root.id).await.unwrap().unwrap();
            if saved.last_run_status().as_deref() == Some("completed") {
                break saved;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("resumed turn completed");
    let receipt: WaitReceipt = serde_json::from_str(&saved.metadata[LAST_WAIT]).unwrap();
    assert_eq!(receipt.request, expected);
    assert!(receipt.satisfied && !receipt.timed_out);
    assert_eq!(receipt.observations, [Observation::Satisfied]);
    assert!(!saved.has_runtime_wait());
    assert_eq!(saved.messages.last().unwrap().content, "CI passed.");
    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    assert!(probes.try_recv().is_err());
    state.shutdown().await;
}

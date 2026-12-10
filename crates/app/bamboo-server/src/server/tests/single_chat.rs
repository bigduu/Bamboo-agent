use super::*;
use actix_web::HttpServer;
use std::sync::Mutex;

const FIRST: &str = "Single chat first turn";
const FOLLOW: &str = "Single chat follow-up";
const GOAL: &str = "Verify the retained kickoff";

#[derive(Default)]
struct FollowupGate {
    entered: Notify,
    release: Notify,
}

async fn model(
    body: web::Json<Value>,
    calls: web::Data<Mutex<Vec<String>>>,
    gate: Option<web::Data<FollowupGate>>,
) -> HttpResponse {
    let contents = body["messages"].as_array().unwrap();
    let latest = contents.iter().rev().find(|v| v["role"] == "user").unwrap();
    let prompt = latest["content"].as_str().unwrap_or_default();
    let kickoff = prompt.starts_with("The user has set a session goal.") && prompt.contains(GOAL);
    if [FIRST, FOLLOW].contains(&prompt) || kickoff {
        if prompt == FOLLOW {
            assert!(contents
                .iter()
                .any(|v| v["role"] == "assistant" && v["content"] == "answer to first"));
        }
        calls
            .lock()
            .unwrap()
            .push(if kickoff { GOAL } else { prompt }.into());
    }
    if let Some(gate) = gate.filter(|_| prompt == FOLLOW) {
        gate.entered.notify_one();
        gate.release.notified().await;
    }
    let text = if kickoff {
        "answer to goal kickoff"
    } else if prompt == FIRST {
        "answer to first"
    } else {
        "answer to follow-up"
    };
    let frame = json!({"id":"fixture","model":"gpt-4.1-mini","choices":[{"index":0,"delta":{"content":text}}]});
    HttpResponse::Ok()
        .content_type("text/event-stream")
        .body(format!("data: {frame}\n\ndata: [DONE]\n\n"))
}

async fn wait_for_reply(http: &reqwest::Client, api: &str, id: &str, expected: &str) {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let history: Value = http
                .get(format!("{api}/sessions/{id}/history?limit=6"))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            if history["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["role"] == "assistant" && m["content"] == expected)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("one Chat POST completes the model turn");
}

struct ChatFixture {
    home: tempfile::TempDir,
    state: web::Data<AppState>,
    api: String,
    http: reqwest::Client,
    calls: web::Data<Mutex<Vec<String>>>,
    handle: actix_web::dev::ServerHandle,
    host: tokio::task::JoinHandle<std::io::Result<()>>,
    provider_handle: actix_web::dev::ServerHandle,
    provider_task: tokio::task::JoinHandle<std::io::Result<()>>,
}

async fn chat_fixture(gate: Option<web::Data<FollowupGate>>) -> ChatFixture {
    let calls = web::Data::new(Mutex::new(Vec::<String>::new()));
    let (listener, upstream) = test_listener();
    let log = calls.clone();
    let provider = HttpServer::new(move || {
        let mut app = App::new().app_data(log.clone());
        if let Some(gate) = &gate {
            app = app.app_data(gate.clone());
        }
        app.route("/v1/chat/completions", web::post().to(model))
    })
    .workers(1)
    .disable_signals()
    .listen(listener)
    .unwrap()
    .run();
    let provider_handle = provider.handle();
    let provider_task = tokio::spawn(provider);
    let home = tempfile::tempdir().unwrap();
    std::fs::write(home.path().join("config.json"), json!({
        "provider":"openai","default_provider_instance":"openai",
        "provider_instances":{"openai":{"provider_type":"openai","enabled":true,"api_key":"fixture",
            "base_url":format!("http://127.0.0.1:{upstream}/v1"),"model":"gpt-4.1-mini","runtime_models":["gpt-4.1-mini"]}},
        "defaults":{"chat":{"provider":"openai","model":"gpt-4.1-mini"}},
        "features":{"provider_model_ref":true,"chat_ultra_by_default":false}
    }).to_string()).unwrap();
    let (state, port, handle, host) = serve_chat_host(home.path()).await;
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    let api = format!("http://127.0.0.1:{port}/api/v1");
    ChatFixture {
        home,
        state,
        api,
        http,
        calls,
        handle,
        host,
        provider_handle,
        provider_task,
    }
}

async fn wait_for_idle_root(state: &AppState, id: &str) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let busy = state
                .agent_runners
                .read()
                .await
                .get(id)
                .is_some_and(|runner| {
                    matches!(
                        runner.status,
                        crate::app_state::AgentStatus::Pending
                            | crate::app_state::AgentStatus::Running
                    )
                });
            if !busy
                && !state
                    .session_activation_router
                    .has_activation_owner_or_reservation(id)
                    .await
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the Root turn retires");
}

#[actix_web::test]
async fn single_chat_starts_actor_and_replays_only_the_original_input() {
    let ChatFixture {
        home,
        state,
        api,
        http,
        calls,
        handle,
        host,
        provider_handle,
        provider_task,
    } = chat_fixture(None).await;
    let chat = format!("{api}/chat");
    let first = json!({"message":FIRST,"model_ref":{"provider":"openai","model":"gpt-4.1-mini"},
        "thinking_mode":"standard","execution":{"run_budget":{"max_tool_calls":3}}});
    let recovery = http
        .post(format!("{chat}/recover"))
        .json(&json!({"message":FIRST,"message_id":"body-only-id"}))
        .send()
        .await
        .unwrap();
    assert_eq!(recovery.status(), reqwest::StatusCode::BAD_REQUEST);
    let post = || {
        http.post(&chat)
            .header("Idempotency-Key", "single-chat-first")
            .json(&first)
            .send()
    };
    let (one, two) = tokio::join!(post(), post());
    let one: Value = one
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let two: Value = two
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        one, two,
        "both simultaneous calls return the same run receipt"
    );
    assert!(one["run_id"].is_string(), "{one}");
    let id = one["session_id"].as_str().unwrap();
    wait_for_reply(&http, &api, id, "answer to first").await;
    let changed = http.post(&chat).header("Idempotency-Key","single-chat-first")
        .json(&json!({"execution":{"no_human_approver":true},"message":FIRST,"model_ref":first["model_ref"],"thinking_mode":"standard"}))
        .send().await.unwrap();
    assert_eq!(changed.status(), reqwest::StatusCode::CONFLICT);
    let follow_input =
        json!({"session_id":id,"message":FOLLOW,"message_id":"single-chat-follow-input"});
    let follow: Value = http
        .post(&chat)
        .json(&follow_input)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        matches!(
            follow["status"].as_str(),
            Some("started" | "already_running" | "queued")
        ),
        "{follow}"
    );
    let repeated: Value = http
        .post(&chat)
        .json(&follow_input)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        repeated, follow,
        "the input ID alone replays its original handoff"
    );
    wait_for_reply(&http, &api, id, "answer to follow-up").await;
    for path in [
        format!("{api}/execute/{id}"),
        format!("{api}/sessions/{id}/execute"),
    ] {
        let old = http.post(path).json(&json!({})).send().await.unwrap();
        assert!(
            matches!(old.status().as_u16(), 404 | 405),
            "retired POST returned {}",
            old.status()
        );
    }
    let resume = http
        .post(&chat)
        .json(&json!({"action":"resume","session_id":id}))
        .send()
        .await
        .unwrap();
    let resume_status = resume.status();
    let resume: Value = resume.json().await.unwrap();
    if !resume_status.is_success() {
        let inbox = state.session_inbox.inspect(id).await.unwrap();
        let current_run = state.session_activation_router.current_run_id(id).await;
        panic!("plain resume returned {resume_status}: {resume}; Inbox {inbox:?}, owner {current_run:?}");
    }
    assert!(
        matches!(
            resume["status"].as_str(),
            Some("completed" | "already_running")
        ),
        "{resume}"
    );
    assert!(http
        .post(&chat)
        .json(&json!({"action":"resume","session_id":id,"message":"unexpected"}))
        .send()
        .await
        .unwrap()
        .status()
        .is_client_error());
    stop_server(handle, host).await;
    let (_, port, handle, host) = serve_chat_host(home.path()).await;
    let replay: Value = http
        .post(format!("http://127.0.0.1:{port}/api/v1/chat"))
        .header("Idempotency-Key", "single-chat-first")
        .json(&first)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(replay["status"], "accepted", "{replay}");
    assert_eq!(replay["message_id"], one["message_id"]);
    assert_eq!(*calls.lock().unwrap(), [FIRST, FOLLOW]);
    stop_server(handle, host).await;
    stop_server(provider_handle, provider_task).await;
}

async fn reserve_root_handoff_predecessor(
    fixture: &ChatFixture,
) -> (
    String,
    bamboo_engine::execution::SessionExecutionReservation,
) {
    use bamboo_engine::execution::{reserve_session_execution, SessionExecutionReserveOutcome};

    let first = fixture
        .http
        .post(format!("{}/chat", fixture.api))
        .json(&json!({"message":FIRST,"model_ref":{"provider":"openai","model":"gpt-4.1-mini"},"thinking_mode":"standard"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let id = first["session_id"].as_str().unwrap();
    wait_for_reply(&fixture.http, &fixture.api, id, "answer to first").await;
    let state = &fixture.state;
    wait_for_idle_root(state, id).await;

    let sender = state.get_session_event_sender(id).await;
    let SessionExecutionReserveOutcome::Reserved(mut predecessor) = reserve_session_execution(
        &state.agent,
        &state.agent_runners,
        &state.session_event_senders,
        id,
        &sender,
    )
    .await
    else {
        panic!("idle Root must reserve its writer");
    };
    let session = state.storage.load_session(id).await.unwrap().unwrap();
    predecessor
        .bind_root_actor(&state.agent, &session)
        .await
        .unwrap();
    (id.to_owned(), predecessor)
}

#[actix_web::test]
async fn single_chat_goal_kickoff_has_one_owner_and_replays_after_restart() {
    use bamboo_domain::ActorDirectoryPort;
    use bamboo_engine::model_config_helper::GOLD_CONFIG_METADATA_KEY;

    let fixture = chat_fixture(None).await;
    let (id, predecessor) = reserve_root_handoff_predecessor(&fixture).await;
    let send = |api: &str, objective: &str| {
        fixture
            .http
            .post(format!("{api}/chat"))
            .header("Idempotency-Key", "owned-goal-kickoff")
            .json(&json!({"session_id":id,"message":format!("/goal {objective}")}))
            .send()
    };
    let busy = send(&fixture.api, GOAL).await.unwrap();
    assert_eq!(busy.status(), reqwest::StatusCode::CONFLICT);
    let busy: Value = busy.json().await.unwrap();
    assert_eq!(busy["error"]["code"], "goal_start_busy", "{busy}");
    let blocked = fixture
        .state
        .storage
        .load_session(&id)
        .await
        .unwrap()
        .unwrap();
    assert!(!blocked.metadata.contains_key(GOLD_CONFIG_METADATA_KEY));
    assert!(blocked.messages.iter().all(|m| !m.content.contains(GOAL)));
    assert_eq!(
        fixture
            .state
            .session_inbox
            .inspect(&id)
            .await
            .unwrap()
            .pending,
        0
    );
    assert_eq!(*fixture.calls.lock().unwrap(), [FIRST]);
    predecessor.abandon().await;
    wait_for_idle_root(&fixture.state, &id).await;
    let prior_attempt = fixture
        .state
        .session_store
        .inspect_actor(&id)
        .await
        .unwrap()
        .actor
        .current_attempt;

    let started = send(&fixture.api, GOAL).await.unwrap();
    let status = started.status();
    let started: Value = started.json().await.unwrap();
    assert_eq!(status, reqwest::StatusCode::ACCEPTED, "{started}");
    assert_eq!(started["status"], "started", "{started}");
    assert_eq!(started["goal_command"]["gold_config"]["goal"], GOAL);
    assert_eq!(started["goal_command"]["should_execute"], false);
    let actor = fixture
        .state
        .session_store
        .inspect_actor(&id)
        .await
        .unwrap();
    assert_eq!(actor.actor.current_attempt, prior_attempt + 1);
    assert_eq!(
        actor.activation.as_ref().map(|owner| owner.run_id.as_str()),
        started["run_id"].as_str()
    );
    let repeated: Value = send(&fixture.api, GOAL)
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(repeated, started);
    wait_for_reply(&fixture.http, &fixture.api, &id, "answer to goal kickoff").await;
    let saved = fixture
        .state
        .storage
        .load_session(&id)
        .await
        .unwrap()
        .unwrap();
    let kickoff: Vec<_> = saved
        .messages
        .iter()
        .filter(|m| {
            m.content.contains(GOAL)
                && m.metadata
                    .as_ref()
                    .is_some_and(|m| m["runtime_kind"] == "gold_goal_resume")
        })
        .collect();
    assert_eq!(kickoff.len(), 1);
    assert!(bamboo_domain::session::history::is_hidden_from_ui(
        kickoff[0]
    ));
    let kickoff_id = &kickoff[0].id;
    let history: Value = fixture
        .http
        .get(format!("{}/sessions/{id}/history?limit=10", fixture.api))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(history["messages"]
        .as_array()
        .unwrap()
        .iter()
        .all(|message| message["id"] != *kickoff_id));

    let cleared = fixture
        .http
        .post(format!("{}/chat", fixture.api))
        .json(&json!({"session_id":id,"message":"/goal off"}))
        .send()
        .await
        .unwrap();
    assert!(cleared.status().is_success());
    stop_server(fixture.handle, fixture.host).await;
    let (reopened, port, handle, host) = serve_chat_host(fixture.home.path()).await;
    let api = format!("http://127.0.0.1:{port}/api/v1");
    let replayed: Value = send(&api, GOAL)
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(replayed["status"], "accepted", "{replayed}");
    assert!(replayed.get("run_id").is_none());
    assert_eq!(replayed["goal_command"]["gold_config"]["enabled"], false);
    assert_eq!(
        send(&api, "A different goal").await.unwrap().status(),
        reqwest::StatusCode::CONFLICT
    );
    let cold = reopened.storage.load_session(&id).await.unwrap().unwrap();
    assert_eq!(
        cold.messages.iter().filter(|m| &m.id == kickoff_id).count(),
        1
    );
    assert_eq!(*fixture.calls.lock().unwrap(), [FIRST, GOAL]);
    stop_server(handle, host).await;
    stop_server(fixture.provider_handle, fixture.provider_task).await;
}

#[actix_web::test]
async fn single_chat_followup_yields_to_a_root_successor() {
    use crate::handlers::agent::execute::{checked_selection_probe, selection_probe};
    use bamboo_domain::{SessionActivationPort, SessionMessageId};

    let gate = web::Data::new(FollowupGate::default());
    let fixture = chat_fixture(Some(gate.clone())).await;
    let (id, predecessor) = reserve_root_handoff_predecessor(&fixture).await;
    let id = id.as_str();
    let ChatFixture {
        home: _home,
        state,
        api,
        http,
        calls,
        handle,
        host,
        provider_handle,
        provider_task,
    } = fixture;
    let chat = format!("{api}/chat");
    // Hold an actual Root writer through the first selection, then give
    // its admitted follow-up to the real coordinator during the second.
    let (_probe, initial_selection, continue_selection) = selection_probe(id);
    let (second_selection, continue_reservation) = checked_selection_probe(id);
    let input =
        json!({"session_id":id,"message":FOLLOW,"message_id":"follow-through-root-handoff"});
    let submit = || http.post(&chat).json(&input).send();

    let transition = async {
        assert!(!initial_selection.await.unwrap());
        let hold = state
            .session_activation_router
            .hold_admissions_for_update()
            .await
            .expect("the fixture can delay automatic admission between observations");
        predecessor.abandon().await;
        continue_selection.send(()).unwrap();
        assert!(!second_selection.await.unwrap());
        let inbox = state.session_inbox.inspect(id).await.unwrap();
        assert_eq!(inbox.pending, 1);
        assert!(inbox.activation_pending());
        drop(hold);
        state
            .session_activation_router
            .request_activation(id, inbox.activation_generation)
            .await
            .unwrap();
        gate.entered.notified().await;
        continue_reservation.send(()).unwrap();
        inbox.activation_generation
    };
    let (response, generation) = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::join!(submit(), transition)
    })
    .await
    .expect("the HTTP admission and successor both reach their gates");
    let admitted: Value = response
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let replay: Value = submit()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    gate.release.notify_one();
    assert_eq!(admitted["status"], "queued", "{admitted}");
    assert_eq!(admitted["ingress_seq"], generation);
    assert_eq!(admitted["message_id"], "follow-through-root-handoff");
    assert!(admitted.get("run_id").is_none(), "{admitted}");
    assert_eq!(
        admitted, replay,
        "a retry replays the same accepted receipt"
    );
    wait_for_reply(&http, &api, id, "answer to follow-up").await;
    wait_for_idle_root(&state, id).await;
    let saved = state.storage.load_session(id).await.unwrap().unwrap();
    assert_eq!(
        saved
            .messages
            .iter()
            .filter(|m| m.role == bamboo_agent_core::Role::User
                && m.id == "follow-through-root-handoff")
            .count(),
        1
    );
    let input_id = SessionMessageId::parse("follow-through-root-handoff").unwrap();
    assert!(state
        .session_inbox
        .was_admitted(id, &input_id)
        .await
        .unwrap());
    assert_eq!(state.session_inbox.inspect(id).await.unwrap().pending, 0);
    assert_eq!(*calls.lock().unwrap(), [FIRST, FOLLOW]);
    stop_server(handle, host).await;
    stop_server(provider_handle, provider_task).await;
}

#[actix_web::test]
async fn single_chat_plain_resume_reports_the_running_root_successor() {
    resume_during_root_handoff(SuccessorPhase::Running).await;
}

#[actix_web::test]
async fn single_chat_plain_resume_completes_while_the_terminal_history_is_publishing() {
    resume_during_root_handoff(SuccessorPhase::Finalizing).await;
}

#[actix_web::test]
async fn single_chat_plain_resume_completes_after_the_root_successor_finishes() {
    resume_during_root_handoff(SuccessorPhase::Finished).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SuccessorPhase {
    Running,
    Finalizing,
    Finished,
}

async fn resume_during_root_handoff(phase: SuccessorPhase) {
    use crate::handlers::agent::execute::{checked_selection_probe, selection_probe};
    use bamboo_domain::session::runtime_metadata_access::QUEUED_CHAT_INGRESS_KEY;
    use bamboo_domain::{SessionActivationPort, SessionMessageId};
    use bamboo_engine::execution::event_forwarder::pause_history_commit_for_test;

    let gate = web::Data::new(FollowupGate::default());
    let fixture = chat_fixture(Some(gate.clone())).await;
    let (id, predecessor) = reserve_root_handoff_predecessor(&fixture).await;
    let id = id.as_str();
    let ChatFixture {
        home: _home,
        state,
        api,
        http,
        calls,
        handle,
        host,
        provider_handle,
        provider_task,
    } = fixture;
    let chat = format!("{api}/chat");
    let queued = http
        .post(&chat)
        .json(&json!({"session_id":id,"message":FOLLOW,"message_id":"queued-before-plain-resume"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(queued["message_id"], "queued-before-plain-resume");
    assert!(
        matches!(
            queued["status"].as_str(),
            Some("queued" | "already_running")
        ),
        "{queued}"
    );

    let (_probe, initial_selection, continue_selection) = selection_probe(id);
    let (second_selection, continue_reservation) = checked_selection_probe(id);
    let resume = http
        .post(&chat)
        .json(&json!({"action":"resume","session_id":id}))
        .send();
    let transition = async {
        assert!(!initial_selection.await.unwrap());
        let hold = state
            .session_activation_router
            .hold_admissions_for_update()
            .await
            .unwrap();
        predecessor.abandon().await;
        continue_selection.send(()).unwrap();
        assert!(!second_selection.await.unwrap());
        let inbox = state.session_inbox.inspect(id).await.unwrap();
        assert_eq!(inbox.pending, 1);
        assert!(inbox.activation_pending());
        assert_eq!(queued["ingress_seq"], inbox.activation_generation);
        drop(hold);
        state
            .session_activation_router
            .request_activation(id, inbox.activation_generation)
            .await
            .unwrap();
        gate.entered.notified().await;
        let run_id = state
            .session_activation_router
            .current_run_id(id)
            .await
            .unwrap();
        let resume_history = match phase {
            SuccessorPhase::Running => {
                assert!(state.session_activation_router.owns_run(id, &run_id).await);
                None
            }
            SuccessorPhase::Finalizing => {
                let (entered, release) = pause_history_commit_for_test(id);
                gate.release.notify_one();
                entered.await.unwrap();
                let canonical = state.storage.load_session(id).await.unwrap().unwrap();
                assert_eq!(canonical.last_run_status().as_deref(), Some("completed"));
                assert!(state
                    .session_store
                    .has_root_terminal_checkpoint_for_run(&canonical, &run_id)
                    .await
                    .unwrap());
                let router = &state.session_activation_router;
                assert_eq!(
                    router.current_run_id(id).await.as_deref(),
                    Some(run_id.as_str())
                );
                assert!(!router.owns_run(id, &run_id).await);
                {
                    let runners = state.agent_runners.read().await;
                    let runner = runners.get(id).unwrap();
                    assert_eq!(runner.run_id, run_id);
                    assert!(matches!(
                        runner.status,
                        crate::app_state::AgentStatus::Running
                    ));
                }
                Some(release)
            }
            SuccessorPhase::Finished => {
                gate.release.notify_one();
                wait_for_reply(&http, &api, id, "answer to follow-up").await;
                wait_for_idle_root(&state, id).await;
                None
            }
        };
        if phase != SuccessorPhase::Running {
            let inbox = state.session_inbox.inspect(id).await.unwrap();
            assert_eq!((inbox.pending, inbox.claimed), (0, 0));
            let session = state.storage.load_session(id).await.unwrap().unwrap();
            let input = SessionMessageId::parse("queued-before-plain-resume").unwrap();
            assert_eq!(
                session
                    .metadata
                    .get(QUEUED_CHAT_INGRESS_KEY)
                    .map(String::as_str),
                Some(input.as_str())
            );
            assert!(state.session_inbox.was_admitted(id, &input).await.unwrap());
        }
        continue_reservation.send(()).unwrap();
        (run_id, resume_history)
    };
    let (response, (successor_run, resume_history)) =
        tokio::time::timeout(Duration::from_secs(35), async {
            tokio::join!(resume, transition)
        })
        .await
        .expect("plain resume and the Root successor both reach the handoff");
    let response = response.unwrap();
    let http_status = response.status();
    let resumed = response.json::<Value>().await.unwrap();
    if phase == SuccessorPhase::Running {
        gate.release.notify_one();
    }
    if let Some(resume_history) = resume_history {
        resume_history.send(()).unwrap();
    }
    assert!(http_status.is_success(), "{http_status}: {resumed}");
    if phase != SuccessorPhase::Running {
        assert_eq!(resumed["status"], "completed");
        assert!(resumed.get("run_id").is_none());
    } else {
        assert_eq!(resumed["status"], "already_running");
        assert_eq!(resumed["run_id"], successor_run);
    }
    wait_for_reply(&http, &api, id, "answer to follow-up").await;
    wait_for_idle_root(&state, id).await;
    let session = state.storage.load_session(id).await.unwrap().unwrap();
    assert_eq!(
        session
            .messages
            .iter()
            .filter(|message| message.role == bamboo_agent_core::Role::User)
            .count(),
        2
    );
    assert_eq!(state.session_inbox.inspect(id).await.unwrap().pending, 0);
    assert_eq!(*calls.lock().unwrap(), [FIRST, FOLLOW]);
    stop_server(handle, host).await;
    stop_server(provider_handle, provider_task).await;
}

use super::*;
use actix_web::http::header;
use bamboo_config::AccessControlConfig;

impl Host {
    async fn restart(mut self, slow: bool) -> Self {
        self.state.shutdown().await;
        let home = std::mem::replace(&mut self._home, tempfile::tempdir().unwrap());
        drop(self);
        Box::pin(Self::reopen(home, slow)).await
    }

    async fn tracked(&self, label: &str) -> (ProjectId, Value) {
        let id = self.state.project_store.create(label, None).unwrap().id;
        self.edit(&id, start(label)).await;
        let current = self.wait_progress(&id).await;
        assert_eq!(current["goal"]["last_check_result"], "checked");
        assert_eq!(current["monitoring"]["state"], "manual");
        (id, current)
    }

    async fn opt_in(&self, label: &str) -> (ProjectId, Value) {
        let (id, view) = self.tracked(label).await;
        let armed = self
            .edit(&id, allow(&view, Utc::now() + Duration::hours(1)))
            .await;
        assert_eq!(armed["monitoring"]["state"], "armed");
        (id, armed)
    }

    // Advance the persisted clock inputs, not the runtime's admission code.
    async fn persist(&self, edit: impl FnOnce(&mut Portfolio)) {
        let service = &self.state.tickets.project_goals;
        let guard = service.access().await.unwrap();
        let mut saved = guard.as_ref().unwrap().book.clone();
        edit(&mut saved);
        service.commit(guard, saved, false).await.unwrap();
    }
}

fn allow(view: &Value, end: DateTime<Utc>) -> Value {
    json!({"action":"allow_monitoring_resume","id":view["goal"]["id"],
        "expected_revision":view["revision"],"expires_at":end})
}

#[actix_web::test]
async fn paired_owner_can_reconnect_and_revoke_but_stale_and_unpaired_clients_cannot_write() {
    let host = Host::boot(false).await;
    let (id, view) = host.tracked("Delivery").await;
    let uri = format!("/api/v1/projects/{id}/goals");
    let (device, token) = crate::handlers::settings::issue_device_token("second device");
    let device_id = device.device_id.clone();
    host.state.config.write().await.access_control = Some(AccessControlConfig {
        devices: vec![device],
        ..Default::default()
    });
    let request = |method: Method, path: &str| {
        webtest::TestRequest::default()
            .method(method)
            .uri(path)
            .peer_addr("192.0.2.14:5400".parse().unwrap())
            .insert_header((header::HOST, "bamboo.example.com"))
            .insert_header((header::AUTHORIZATION, format!("Bearer {token}")))
            .insert_header(("x-device-id", device_id.clone()))
    };
    let edit = |body: Value| {
        request(Method::POST, &format!("{uri}/actions"))
            .set_json(body)
            .to_request()
    };
    let read = || request(Method::GET, &uri).to_request();
    let app = crate::test_http::app(host.state.clone(), configure_routes).await;
    let end = Utc::now() + Duration::hours(1);
    for invalid in [
        Utc::now() - Duration::seconds(1),
        Utc::now() + Duration::days(31),
    ] {
        assert_eq!(
            webtest::call_service(&app, edit(allow(&view, invalid)))
                .await
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    let grant = allow(&view, end);
    let granted = webtest::call_service(&app, edit(grant.clone())).await;
    assert_eq!(granted.status(), StatusCode::OK);
    assert_eq!(
        granted.headers().get("cache-control").unwrap(),
        "private, no-store"
    );
    drop(app);
    let reconnected = crate::test_http::app(host.state.clone(), configure_routes).await;
    let current: Value = webtest::call_and_read_body_json(&reconnected, read()).await;
    assert_eq!(
        current["monitoring"],
        json!({"state":"armed","expires_at":end})
    );
    assert_eq!(
        current["goal"]["last_check_at"],
        view["goal"]["last_check_at"]
    );
    let revoke = json!({"action":"revoke_monitoring_resume","expected_revision":current["revision"],"id":view["goal"]["id"]});
    let manual: Value = webtest::call_and_read_body_json(&reconnected, edit(revoke.clone())).await;
    assert_eq!(manual["monitoring"]["state"], "manual");
    assert!(!manual["activity"]["paused"].as_bool().unwrap());
    assert_eq!(
        webtest::call_service(&reconnected, edit(grant))
            .await
            .status(),
        StatusCode::CONFLICT
    );
    host.state.config.write().await.access_control = None;
    for req in [read(), edit(revoke)] {
        assert_eq!(
            webtest::call_service(&reconnected, req).await.status(),
            StatusCode::FORBIDDEN
        );
    }
}

#[actix_web::test]
async fn one_cold_observation_keeps_manager_closed_and_revocation_cancels_the_original_check() {
    let host = Host::boot(false).await;
    let (id, armed) = host.opt_in("Slow").await;
    let (other, _) = host.tracked("Manual").await;
    let original = host
        .state
        .project_store
        .get(&id)
        .unwrap()
        .project_manager
        .unwrap();
    let restarted = host.restart(true).await;
    let state = &restarted.state;
    let app = &state.tickets;
    let cold = app.project_goal(&id).await.unwrap();
    assert_eq!(cold["monitoring"]["state"], "held");
    assert_ne!(armed["revision"], cold["revision"]);
    // Simulate a due timer. No live lease exists before standalone readiness.
    restarted
        .persist(|book| {
            let at = Utc::now() - Duration::minutes(20);
            for (_, time) in &mut book.attempts {
                *time = at;
            }
            for entry in book.projects.values_mut() {
                entry.goal.last_check_at = Some(at);
                entry.goal.schedule(at + MIN_INTERVAL, None);
            }
        })
        .await;
    state.resume_standalone_monitoring().await;
    timeout(
        Timeout::from_secs(12),
        restarted.provider.entered.notified(),
    )
    .await
    .unwrap();
    state.resume_standalone_monitoring().await;
    for _ in 0..4 {
        app.project_goals.wake.notify_one();
        app.ticket_changes.send_replace(());
    }
    let current = app.project_goal(&id).await.unwrap();
    assert_eq!(current["monitoring"]["state"], "resumed", "{current}");
    assert_eq!(current["goal"]["last_check_result"], "checking");
    assert_eq!(current["activity"]["needs_resume"], true);
    let manager = state
        .storage
        .load_session(&original.session_id.to_string())
        .await
        .unwrap()
        .unwrap();
    assert!(!app.project_admission.manager_allowed(&manager));
    assert!(app.project_goal(&other).await.unwrap()["goal"]["next_check_at"].is_null());
    let manual = restarted
        .edit(
            &id,
            json!({"action":"revoke_monitoring_resume","id":current["goal"]["id"]}),
        )
        .await;
    assert_eq!(manual["monitoring"]["state"], "manual");
    assert!(manual["goal"]["next_check_at"].is_null());
    assert_eq!(manual["goal"]["last_check_result"], "interrupted");
    timeout(
        Timeout::from_secs(5),
        restarted.provider.cancelled.notified(),
    )
    .await
    .unwrap();
    assert_eq!(restarted.provider.calls.load(Ordering::SeqCst), 1);
    let final_host = restarted.restart(false).await;
    final_host.state.resume_standalone_monitoring().await;
    let saved = final_host.state.tickets.project_goal(&id).await.unwrap();
    assert_eq!(saved["monitoring"]["state"], "manual");
    assert!(saved["goal"]["next_check_at"].is_null());
    assert_eq!(final_host.provider.calls.load(Ordering::SeqCst), 0);
}

#[actix_web::test]
async fn startup_rechecks_scope_permission_pauses_deadlines_and_budget_before_waking() {
    let host = Host::boot(false).await;
    let (ok, _) = host.opt_in("Track build").await;
    let (paused, _) = host.opt_in("Paused project").await;
    host.edit(&paused, json!({"action":"pause_activity"})).await;
    let (individual, grant) = host.opt_in("Paused goal").await;
    host.edit(
        &individual,
        json!({"action":"pause","id":grant["goal"]["id"]}),
    )
    .await;
    let (expired, _) = host.opt_in("Expired grant").await;
    let (budget, _) = host.opt_in("Spent").await;
    let (missing, _) = host.opt_in("Retired").await;
    let (denied, _) = host.opt_in("Permission changed").await;
    let (parked, _) = host.opt_in("Parked").await;
    let restarted = host.restart(false).await;
    let state = &restarted.state;
    let manager_id = |id| {
        state
            .project_store
            .get(id)
            .unwrap()
            .project_manager
            .unwrap()
            .session_id
            .to_string()
    };
    let retired = manager_id(&missing);
    assert!(state.storage.delete_session(&retired).await.unwrap());
    for (id, field, value) in [
        (&denied, "disabled_tools", r#"["project_manager_work"]"#),
        (
            &parked,
            "runtime.suspend_reason",
            bamboo_domain::session::PLANNED_UPDATE_SUSPEND_REASON,
        ),
    ] {
        let mut manager = state
            .storage
            .load_session(&manager_id(id))
            .await
            .unwrap()
            .unwrap();
        manager.metadata.insert(field.into(), value.into());
        state.storage.save_session(&manager).await.unwrap();
    }
    restarted
        .persist(|book| {
            let past = Utc::now() - Duration::minutes(20);
            book.projects.get_mut(&expired).unwrap().resume_until = Some(past);
            book.attempts = vec![(budget.clone(), past); 24];
            for entry in book
                .projects
                .values_mut()
                .filter(|e| e.goal.status == Status::Active)
            {
                entry.goal.last_check_at = Some(past);
                entry.goal.schedule(past + MIN_INTERVAL, None);
            }
        })
        .await;
    state.resume_standalone_monitoring().await;
    let app = &state.tickets;
    for id in [&paused, &individual, &expired, &missing, &denied, &parked] {
        let view = app.project_goal(id).await.unwrap();
        assert_ne!(view["monitoring"]["state"], "resumed", "{view}");
        assert!(view["goal"]["next_check_at"].is_null(), "{view}");
    }
    assert_eq!(manager_id(&missing), retired);
    assert_eq!(
        app.project_goal(&expired).await.unwrap()["monitoring"]["state"],
        "expired"
    );
    assert_eq!(
        app.project_goal(&budget).await.unwrap()["goal"]["reason"],
        "budget"
    );
    timeout(Timeout::from_secs(12), async {
        loop {
            let view = app.project_goal(&ok).await.unwrap();
            assert_eq!(view["monitoring"]["state"], "resumed", "{view}");
            let at: DateTime<Utc> =
                serde_json::from_value(view["goal"]["last_check_at"].clone()).unwrap();
            if at > Utc::now() - MIN_INTERVAL && view["goal"]["last_check_result"] == "checked" {
                assert_eq!(view["reports"].as_array().unwrap().len(), 1);
                break;
            }
            tokio::time::sleep(Timeout::from_millis(30)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(restarted.provider.calls.load(Ordering::SeqCst), 1);
    let held = restarted
        .edit(&ok, json!({"action":"pause_activity"}))
        .await;
    assert_eq!(held["monitoring"]["state"], "held");
    assert_eq!(held["activity"]["needs_resume"], false);
}

#[actix_web::test]
async fn an_unfinished_desktop_handoff_never_releases_observation() {
    let host = Host::boot(false).await;
    let (id, _) = host.opt_in("Await update").await;
    let restarted = host.restart(false).await;
    let pending = restarted.state.app_data_dir.join("managed-update");
    std::fs::create_dir_all(&pending).unwrap();
    let request = Uuid::new_v4();
    std::fs::write(
        pending.join(format!("{request}.json")),
        json!({
            "schema_version":1,"request":request,"roots":[]
        })
        .to_string(),
    )
    .unwrap();
    restarted.state.resume_standalone_monitoring().await;
    let view = restarted.state.tickets.project_goal(&id).await.unwrap();
    assert_eq!(view["monitoring"]["state"], "held");
    assert!(view["goal"]["next_check_at"].is_null());
    assert_eq!(restarted.provider.calls.load(Ordering::SeqCst), 0);
}

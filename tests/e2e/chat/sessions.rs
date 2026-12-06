use super::*;

#[actix_web::test]
async fn independent_chat_requests_identify_the_requested_sessions() {
    let (_data, state) = chat_state().await;
    let app = test::init_service(App::new().app_data(state).configure(agent_routes)).await;
    for _ in 0..3 {
        let session_id = uuid::Uuid::new_v4().to_string();
        let req = test::TestRequest::post()
            .peer_addr("127.0.0.1:5700".parse().unwrap())
            .uri("/api/v1/chat")
            .set_json(json!({
                "message":"Test execution","session_id":session_id,"model":"seed-model"
            }))
            .to_request();
        let receipt: serde_json::Value = test::call_and_read_body_json(&app, req).await;
        assert_eq!(receipt["session_id"], session_id, "{receipt}");
        assert_eq!(receipt["status"], "started", "{receipt}");
    }
}

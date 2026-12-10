use actix_web::{http::StatusCode, test, App};
use bamboo_agent::server::routes::configure_routes;

#[actix_web::test]
async fn test_health_returns_ok() {
    let app = test::init_service(App::new().configure(configure_routes)).await;
    let req = test::TestRequest::get().uri("/api/v1/health").to_request();

    let response = test::call_service(&app, req).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(test::read_body(response).await, "OK");
}

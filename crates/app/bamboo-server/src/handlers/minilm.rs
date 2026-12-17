//! Authenticated loopback adapter for the shared local encoder.
use actix_web::{web, HttpRequest, HttpResponse};
use anyhow::Result;
use bamboo_compression::minilm::{encode_batch, ID};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;

static SLOTS: Semaphore = Semaphore::const_new(4);
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    model: String,
    input: Vec<String>,
    truncate: bool,
}

impl Input {
    fn valid(&self) -> bool {
        let (count, bytes) = if self.truncate { (8, 4096) } else { (49, 640) };
        self.model == ID
            && (1..=count).contains(&self.input.len())
            && self.input.iter().all(|s| s.len() <= bytes)
    }
}

pub(crate) fn resource() -> actix_web::Resource {
    web::resource("/local/minilm")
        .app_data(web::PayloadConfig::new(256 * 1024))
        .route(web::get().to(identity))
        .route(web::post().to(encode))
}

static SESSION: std::sync::OnceLock<Session> = std::sync::OnceLock::new();

/// Enable local MiniLM for the process before starting HTTP workers.
/// Invalid keys leave it disabled. A running session cannot be rebound.
pub fn init_minilm_session(key: String) -> bool {
    Session::new(key).is_some_and(|session| SESSION.set(session).is_ok())
}

struct Session(String);

impl Session {
    fn new(key: String) -> Option<Self> {
        (key.len() == 64 && key.bytes().all(|b| b.is_ascii_hexdigit())).then_some(Self(key))
    }

    fn proof(&self, nonce: &[u8]) -> String {
        hex::encode(
            Sha256::new()
                .chain_update(ID.as_bytes())
                .chain_update(nonce)
                .chain_update(self.0.as_bytes())
                .finalize(),
        )
    }

    fn authorized(&self, req: &HttpRequest) -> bool {
        req.headers()
            .get("x-bamboo-minilm")
            .is_some_and(|v| Sha256::digest(v.as_bytes()) == Sha256::digest(self.0.as_bytes()))
    }
}

async fn identity(req: HttpRequest) -> HttpResponse {
    if !super::direct_loopback::is_direct_loopback(&req) {
        return HttpResponse::Forbidden().finish();
    }
    let Some(session) = SESSION.get() else {
        return HttpResponse::NotFound().finish();
    };
    // Bind the proof to a fresh, fixed-length client challenge. A process
    // that later reuses this port cannot replay an earlier response.
    let Some(nonce) = req
        .headers()
        .get("x-bamboo-minilm-nonce")
        .filter(|s| s.len() == 64 && s.as_bytes().iter().all(u8::is_ascii_hexdigit))
    else {
        return HttpResponse::BadRequest().finish();
    };
    HttpResponse::Ok()
        .insert_header(("Cache-Control", "no-store"))
        .body(session.proof(nonce.as_bytes()))
}

async fn encode(req: HttpRequest, body: web::Bytes) -> HttpResponse {
    if !super::direct_loopback::is_direct_loopback(&req) {
        return HttpResponse::Forbidden().finish();
    }
    let Some(session) = SESSION.get() else {
        return HttpResponse::NotFound().finish();
    };
    if !session.authorized(&req) {
        return HttpResponse::Forbidden().finish();
    }
    let Ok(input) = serde_json::from_slice::<Input>(&body) else {
        return HttpResponse::BadRequest().finish();
    };
    if !input.valid() {
        return HttpResponse::BadRequest().finish();
    }
    let Ok(permit) = SLOTS.try_acquire() else {
        return HttpResponse::TooManyRequests().finish();
    };
    let result = tokio::task::spawn_blocking(move || -> Result<_> {
        let _slot = permit;
        encode_batch(
            input.input.iter().map(String::as_str).collect(),
            input.truncate,
        )
    })
    .await;
    let Ok(Ok(vectors)) = result else {
        return HttpResponse::ServiceUnavailable().finish();
    };
    let rows: Vec<_> = vectors.iter().map(|v| v.as_slice()).collect();
    HttpResponse::Ok()
        .insert_header(("Cache-Control", "no-store"))
        .json(serde_json::json!({"model": ID, "vectors":rows}))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn session_rejects_invalid_keys_and_binds_each_challenge() {
        use actix_web::test::TestRequest;
        assert!(Session::new("x".repeat(64)).is_none());
        assert!(Session::new("a".repeat(63)).is_none());
        let key = "a".repeat(64);
        let session = Session::new(key.clone()).unwrap();
        let nonce = "b".repeat(64);
        assert_eq!(
            session.proof(nonce.as_bytes()),
            hex::encode(Sha256::digest(format!("{ID}{nonce}{key}")))
        );
        assert_ne!(
            session.proof(nonce.as_bytes()),
            session.proof(key.as_bytes())
        );
        assert!(!session.authorized(&TestRequest::post().to_http_request()));
        let request = |value: String| {
            TestRequest::post()
                .insert_header(("x-bamboo-minilm", value))
                .to_http_request()
        };
        assert!(!session.authorized(&request(nonce)));
        assert!(session.authorized(&request(key)));
    }

    #[test]
    fn bounded_inputs_and_pinned_identity() {
        let mut data = Input {
            model: ID.into(),
            input: vec!["s".repeat(640); 49],
            truncate: false,
        };
        assert!(data.valid());
        data.input.push("x".into());
        assert!(!data.valid());
        data.truncate = true;
        data.input = vec!["x".repeat(4096); 8];
        assert!(data.valid());
        data.input[0].push('x');
        assert!(!data.valid());
        data.input.clear();
        assert!(!data.valid());
        data.input.push("test".into());
        data.model = "minilm-l12-v2-e8f8c211-int8-384-v1".into();
        assert!(!data.valid());
    }
    #[actix_web::test]
    async fn browser_and_forwarded_requests_never_trigger_a_load() {
        use actix_web::{test, App};
        let app = test::init_service(App::new().service(resource())).await;
        for header in ["Origin", "X-Forwarded-For"] {
            let req = test::TestRequest::post()
                .uri("/local/minilm")
                .peer_addr("127.0.0.1:3456".parse().unwrap())
                .insert_header(("host", "127.0.0.1"))
                .insert_header((header, "untrusted"))
                .to_request();
            assert_eq!(test::call_service(&app, req).await.status(), 403);
        }
    }
}

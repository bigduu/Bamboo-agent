//! Process-wide, local-only MiniLM. No chat provider, tool execution,
//! persistence or text logging. Both clients retain their own ranking.
use anyhow::{ensure, Context, Result};
use rten::{Model, ValueView};
use sha2::{Digest, Sha256};
use std::{io::Read, path::Path};
use tokenizers::Tokenizer;

const DIM: usize = 384;

const MODEL: (&str, usize, &str) = (
    "model.onnx",
    63_173_230,
    "432450db271d4c5074c231bd5d6dee1348b18fee69d0f09532277093204a6bec",
);
const TOKENIZER: (&str, usize, &str) = (
    "tokenizer.json",
    3_715_468,
    "062c7107ab948333c3b57b58a23aedc5bcfd66f1b78b2e9d6864e486df76a4f5",
);

fn verified(dir: &Path, (name, size, digest): (&str, usize, &str)) -> Result<Vec<u8>> {
    let file = std::fs::File::open(dir.join(name)).with_context(|| {
        format!("missing models/minilm-zh-en-v1/{name}, install the offline pack under ~/.bamboo")
    })?;
    ensure!(
        file.metadata()?.len() == size as u64,
        "wrong size for {name}"
    );
    let mut data = Vec::with_capacity(size);
    file.take(size as u64 + 1).read_to_end(&mut data)?;
    ensure!(
        data.len() == size && hex::encode(Sha256::digest(&data)) == digest,
        "invalid checksum for {name}"
    );
    Ok(data)
}

// The graph is immutable. Truncation is a per-request policy. Never
// truncate a Nova button label into the name of a different control.
struct Encoder {
    tokenizer: Tokenizer,
    model: Model,
}

impl Encoder {
    fn load() -> Result<Self> {
        let dir = std::env::home_dir()
            .context("no home")?
            .join(".bamboo/models/minilm-zh-en-v1");
        let tokenizer =
            tokenizers::from_bytes(verified(&dir, TOKENIZER)?).map_err(anyhow::Error::msg)?;
        let model = Model::load(verified(&dir, MODEL)?)?;
        Ok(Self { tokenizer, model })
    }
    fn batch(&self, texts: Vec<&str>, truncate: bool) -> Result<Vec<[f32; DIM]>> {
        let model = &self.model;
        let options = tokenizers::EncodeOptions::default();
        let options = if truncate {
            options.with_truncation(tokenizers::TruncationParams::new(64))
        } else {
            options.without_truncation()
        };
        let count = texts.len();
        let rows = self
            .tokenizer
            .encode(texts, &options)
            .wait()
            .map_err(anyhow::Error::msg)?;
        ensure!(rows.len() == count && count > 0, "invalid batch length");
        let shape = [count, rows[0].ids().len()];
        ensure!((1..=64).contains(&shape[1]), "invalid sequence length");
        let mut ids = Vec::with_capacity(count * shape[1]);
        let mut mask = Vec::with_capacity(count * shape[1]);
        for row in &rows {
            ensure!(row.ids().len() == shape[1], "unexpected padding");
            ids.extend(row.ids().iter().map(|&id| id as i32));
            // Unpadded rows omit the mask in tokenizers 1.x.
            match row.attention_mask() {
                Some(bits) => {
                    ensure!(bits.len() == shape[1], "invalid attention mask");
                    mask.extend(bits.iter().copied().map(i32::from));
                }
                None => mask.extend(std::iter::repeat_n(1, shape[1])),
            }
        }
        let types = vec![0i32; ids.len()];
        let inputs = vec![
            (
                model.node_id("input_ids")?,
                ValueView::from_shape(shape, &ids)?.into(),
            ),
            (
                model.node_id("attention_mask")?,
                ValueView::from_shape(shape, &mask)?.into(),
            ),
            (
                model.node_id("token_type_ids")?,
                ValueView::from_shape(shape, &types)?.into(),
            ),
        ];
        let [out] = model.run_n(inputs, [model.node_id("last_hidden_state")?], None)?;
        let ([n, len, d], data) = out.into_shape_vec::<f32, 3>()?;
        ensure!([n, len] == shape && d == DIM, "invalid embedding shape");
        // L2 normalization cancels the mean's divisor.
        let mut vectors = vec![[0f32; DIM]; n];
        for (i, token) in data.chunks_exact(d).enumerate() {
            if mask[i] != 0 {
                for (x, a) in vectors[i / len].iter_mut().zip(token) {
                    *x += a;
                }
            }
        }
        for v in &mut vectors {
            let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
            ensure!(norm.is_finite() && norm > 0., "invalid embedding");
            for x in v {
                *x /= norm;
            }
        }
        Ok(vectors)
    }
}

use actix_web::{web, HttpRequest, HttpResponse};
use serde::Deserialize;
use std::sync::Mutex;
use tokio::sync::Semaphore;

// Actix constructs the app once per worker. Keep this outside the factory
// and bound queued CPU work, including work whose HTTP caller disconnected.
static ENCODER: Mutex<Option<Encoder>> = Mutex::new(None);
static SLOTS: Semaphore = Semaphore::const_new(4);
const ID: &str = "minilm-l12-v2-e8f8c211-zh-en-106185-int8-384-v1";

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
        let mut guard = ENCODER
            .lock()
            .map_err(|_| anyhow::anyhow!("encoder unavailable"))?;
        if guard.is_none() {
            *guard = Some(Encoder::load()?);
            tracing::info!(model = ID, "Loaded shared local MiniLM encoder");
        }
        let encoder = guard.as_ref().context("encoder unavailable")?;
        let texts = input.input.iter().map(String::as_str).collect();
        encoder.batch(texts, input.truncate)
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
    #[test]
    fn trimmed_pack_rejects_corruption_before_parsing() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("model.onnx");
        std::fs::write(&path, b"tampered").unwrap();
        assert!(verified(tmp.path(), MODEL).is_err());
        assert!(verified(tmp.path(), ("model.onnx", 8, MODEL.2)).is_err());
        assert_eq!(MODEL.1 + TOKENIZER.1, 66_888_698);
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

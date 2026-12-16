//! Process-wide, local-only MiniLM. No chat provider, tool execution,
//! persistence or text logging. Callers retain their own ranking.
use anyhow::{ensure, Context, Result};
use rten::{Model, ValueView};
use sha2::{Digest, Sha256};
use std::{io::Read, path::Path};
use tokenizers::Tokenizer;

pub const DIM: usize = 384;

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

/// One location for the encoder and the optional model installer, independent
/// of a particular session or server data directory.
pub fn model_dir() -> Result<std::path::PathBuf> {
    Ok(std::env::home_dir()
        .context("no home")?
        .join(".bamboo/models/minilm-zh-en-v1"))
}

/// Check both runtime inputs without initializing or replacing the process encoder.
pub fn verify_pack(dir: &Path) -> Result<()> {
    verified(dir, TOKENIZER)?;
    verified(dir, MODEL)?;
    Ok(())
}

// The graph is immutable. Truncation is a per-request policy. Never
// truncate a Nova button label into the name of a different control.
struct Encoder {
    tokenizer: Tokenizer,
    model: Model,
}

impl Encoder {
    fn load() -> Result<Self> {
        let dir = model_dir()?;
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

use std::sync::Mutex;
// Actix constructs the app once per worker. Keep this outside the factory
// and bound queued CPU work, including work whose HTTP caller disconnected.
static ENCODER: Mutex<Option<Encoder>> = Mutex::new(None);
pub const ID: &str = "minilm-l12-v2-e8f8c211-zh-en-106185-int8-384-v1";

/// Serialize use of the verified model across HTTP clients and in-process
/// retrieval. The latter must never queue behind an existing inference.
fn encode(texts: Vec<&str>, truncate: bool, opportunistic: bool) -> Result<Vec<[f32; DIM]>> {
    let mut guard = if opportunistic {
        ENCODER.try_lock().ok()
    } else {
        ENCODER.lock().ok()
    }
    .context("encoder unavailable")?;
    if guard.is_none() {
        *guard = Some(Encoder::load()?);
        tracing::info!(model = ID, "Loaded shared local MiniLM encoder");
    }
    guard
        .as_ref()
        .context("encoder unavailable")?
        .batch(texts, truncate)
}

/// Blocking entry for the authenticated HTTP handler, which owns admission.
pub fn encode_batch(texts: Vec<&str>, truncate: bool) -> Result<Vec<[f32; DIM]>> {
    encode(texts, truncate, false)
}

pub(crate) fn try_batch(texts: &[String]) -> Option<Vec<[f32; DIM]>> {
    encode(texts.iter().map(String::as_str).collect(), true, true).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn trimmed_pack_rejects_corruption_before_parsing() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("model.onnx");
        std::fs::write(&path, b"tampered").unwrap();
        assert!(verified(tmp.path(), MODEL).is_err());
        assert!(verified(tmp.path(), ("model.onnx", 8, MODEL.2)).is_err());
        assert_eq!(MODEL.1 + TOKENIZER.1, 66_888_698);
    }
}

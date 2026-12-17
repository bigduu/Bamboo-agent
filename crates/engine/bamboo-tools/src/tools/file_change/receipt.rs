//! Only Host-produced records can identify a workspace mutation. A transcript
//! carries the digest, never authority to choose the backup or destination.
use super::ensure_no_symlink_components;
use bamboo_agent_core::ToolCtx;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    io,
    path::{Path, PathBuf},
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub caller: bamboo_domain::SessionCallerReference,
    pub operation: String,
    pub call: String,
    pub workspace: PathBuf,
    pub file: PathBuf,
    pub backup: Option<PathBuf>,
    pub before: Option<String>,
    pub after: Option<String>,
}

pub fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn root() -> PathBuf {
    bamboo_config::paths::bamboo_dir().join("checkpoints")
}

fn checked_path(path: &Path) -> io::Result<()> {
    ensure_no_symlink_components(path).map_err(|_| io::Error::other("invalid checkpoint location"))
}

impl Receipt {
    /// Keep the receipt separate from mutable message data and address it by
    /// content. Missing evidence must disable restore, never imply creation.
    pub async fn store(&self) -> io::Result<String> {
        let bytes = serde_json::to_vec(self)?;
        let key = digest(&bytes);
        let dir = root().join("receipts-v1");
        checked_path(&dir)?;
        tokio::fs::create_dir_all(&dir).await?;
        let path = dir.join(&key);
        checked_path(&path)?;
        tokio::fs::write(path, bytes).await?;
        Ok(key)
    }

    pub fn load(key: &str) -> io::Result<Self> {
        if key.len() != 64 || !key.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(io::Error::other("invalid checkpoint key"));
        }
        let path = root().join("receipts-v1").join(key);
        checked_path(&path)?;
        let meta = std::fs::symlink_metadata(&path)?;
        if !meta.is_file() || meta.len() > 64 * 1024 {
            return Err(io::Error::other("invalid checkpoint record"));
        }
        let bytes = std::fs::read(path)?;
        if digest(&bytes) != key {
            return Err(io::Error::other("checkpoint record changed"));
        }
        let receipt: Self = serde_json::from_slice(&bytes)?;
        if let Some(backup) = &receipt.backup {
            checked_path(backup)?;
            if !backup.canonicalize()?.starts_with(root().canonicalize()?) {
                return Err(io::Error::other("invalid checkpoint backup"));
            }
        }
        Ok(receipt)
    }
}

pub(crate) async fn record(
    ctx: &ToolCtx,
    operation: &str,
    path: &Path,
    previous: Option<&[u8]>,
    updated: &[u8],
    checkpoint: &mut Value,
) {
    let Some(session) = ctx.session_id() else {
        return;
    };
    let Some(workspace) = bamboo_agent_core::workspace_state::peek_workspace(session) else {
        return;
    };
    let (Ok(workspace), Ok(file)) = (workspace.canonicalize(), path.canonicalize()) else {
        return;
    };
    if !file.starts_with(&workspace) {
        return;
    }
    let Some(caller) = ctx.executing_caller.as_deref() else {
        return;
    };
    if caller.session_id != session || !caller.is_ordinary_root() {
        return;
    }
    let receipt = Receipt {
        caller: caller.clone(),
        operation: operation.into(),
        call: ctx.tool_call_id.to_string(),
        workspace,
        file,
        backup: checkpoint["path"].as_str().map(PathBuf::from),
        before: previous.map(digest),
        after: Some(digest(updated)),
    };
    // The verified write has already committed. A failed evidence write
    // cannot be reported as a failed file operation.
    match receipt.store().await {
        Ok(key) => checkpoint["receipt_v1"] = Value::String(key),
        Err(error) => tracing::warn!(%error, "File checkpoint is unavailable for restore"),
    }
}

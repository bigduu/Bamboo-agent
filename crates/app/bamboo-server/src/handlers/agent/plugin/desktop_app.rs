//! Shared desktop delivery primitives. Only the owning handlers select releases.
use crate::app_state::AppState;
use crate::plugin_installer::ServerPluginInstaller;
use actix_web::web;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::future::Future;
use std::path::PathBuf;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};

#[cfg(target_os = "macos")]
mod launch;
#[cfg(target_os = "macos")]
pub(super) mod macos;
#[cfg(target_os = "macos")]
pub(super) mod stage;
#[cfg(target_os = "macos")]
pub(super) mod verification;

#[cfg(target_os = "macos")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Product {
    Nova,
    Jiandu,
}

#[cfg(target_os = "macos")]
impl Product {
    fn bundle(self) -> &'static str {
        match self {
            Self::Nova => "Nova.app",
            Self::Jiandu => "Jiandu.app",
        }
    }
}

pub(super) const MAX_ARCHIVE: u64 = 128 * 1024 * 1024;
const MAX_OUTPUT: u64 = 64 * 1024;
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
pub(super) struct AppArtifact {
    pub(super) artifact_id: String,
    pub(super) version: String,
    pub(super) url: String,
    pub(super) sha256: String,
    pub(super) signing: String,
    pub(super) install_mode: String,
    pub(super) development: bool,
}

pub(super) async fn read_bounded(reader: impl AsyncRead + Unpin) -> std::io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    reader.take(MAX_OUTPUT + 1).read_to_end(&mut bytes).await?;
    if bytes.len() as u64 > MAX_OUTPUT {
        return Err(std::io::Error::other("Command output exceeded the limit"));
    }
    Ok(bytes)
}

pub(super) async fn download_archive(
    artifact: &AppArtifact,
) -> Result<(tempfile::TempDir, PathBuf), &'static str> {
    let client = reqwest::Client::builder()
        .https_only(true)
        .redirect(reqwest::redirect::Policy::limited(5))
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(60))
        .build()
        .map_err(|_| "download_failed")?;
    let response = client
        .get(&artifact.url)
        .send()
        .await
        .map_err(|_| "download_failed")?;
    save_archive(response, &artifact.sha256, MAX_ARCHIVE).await
}

pub(super) async fn save_archive(
    response: reqwest::Response,
    expected_sha256: &str,
    max: u64,
) -> Result<(tempfile::TempDir, PathBuf), &'static str> {
    if !response.status().is_success() {
        return Err("download_failed");
    }
    if response.content_length().is_some_and(|size| size > max) {
        return Err("download_too_large");
    }
    let mut directory = tempfile::Builder::new();
    directory.prefix("bamboo-desktop-app-");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        directory.permissions(std::fs::Permissions::from_mode(0o700));
    }
    let temporary = directory.tempdir().map_err(|_| "download_failed")?;
    let archive = temporary.path().join("desktop-app.zip");
    let mut options = tokio::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    let mut file = options
        .open(&archive)
        .await
        .map_err(|_| "download_failed")?;
    let mut stream = response.bytes_stream();
    let mut total = 0u64;
    let mut hasher = Sha256::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| "download_failed")?;
        total += chunk.len() as u64;
        if total > max {
            return Err("download_too_large");
        }
        hasher.update(&chunk);
        file.write_all(&chunk)
            .await
            .map_err(|_| "download_failed")?;
    }
    file.sync_all().await.map_err(|_| "download_failed")?;
    if total == 0 || !hex::encode(hasher.finalize()).eq_ignore_ascii_case(expected_sha256) {
        return Err("archive_checksum_mismatch");
    }
    Ok((temporary, archive))
}

pub(super) async fn run_owned_operation<T: 'static>(
    state: web::Data<AppState>,
    operation: impl Future<Output = T> + 'static,
) -> Result<T, tokio::task::JoinError> {
    // Cancelled waiters must disappear before any work is detached. Once started,
    // retain the snapshot/lock until the operation's bounded cleanup completes.
    let installer = ServerPluginInstaller::new(state);
    let guard = installer.begin_operation().await;
    actix_web::rt::spawn(async move {
        let _guard = guard;
        operation.await
    })
    .await
}

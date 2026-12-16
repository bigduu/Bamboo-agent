use super::{Failure, Status};
use bamboo_compression::minilm;
use reqwest::{redirect, Client, Url};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{self, Cursor},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

const URL: &str = "https://github.com/bigduu/Bamboo-agent/releases/download/model-minilm-zh-en-v1/minilm-zh-en-v1.zip";
pub(super) const SIZE: u64 = 45_053_742;
const SHA256: &str = "7d7bcc9eff4cd2a510dd7681e49093e6475691ff17b01b69ebdd1695d776ba5e";
const FILES: [&str; 4] = [
    "LICENSE-2.0.txt",
    "SOURCE.txt",
    "tokenizer.json",
    "model.onnx",
];

fn allowed(url: &Url) -> bool {
    url.scheme() == "https"
        && url.port().is_none()
        && matches!(
            url.host_str(),
            Some(
                "github.com"
                    | "release-assets.githubusercontent.com"
                    | "objects.githubusercontent.com"
            )
        )
}

pub(super) async fn download(dir: PathBuf, progress: Arc<AtomicU64>) -> Result<(), Failure> {
    let client = Client::builder()
        .connect_timeout(Duration::from_secs(15))
        .timeout(Duration::from_secs(600))
        .redirect(redirect::Policy::custom(|attempt| {
            if attempt.previous().len() <= 5 && allowed(attempt.url()) {
                attempt.follow()
            } else {
                attempt.stop()
            }
        }))
        .build()
        .map_err(|_| Failure::Network)?;
    let response = client.get(URL).send().await.map_err(|_| Failure::Network)?;
    let bytes = receive(response, &progress).await?;
    tokio::task::spawn_blocking(move || unpack(&dir, bytes))
        .await
        .map_err(|_| Failure::Internal)?
}

async fn receive(
    mut response: reqwest::Response,
    progress: &AtomicU64,
) -> Result<Vec<u8>, Failure> {
    if response.status() != reqwest::StatusCode::OK {
        return Err(Failure::Network);
    }
    if response.content_length().is_some_and(|n| n != SIZE) {
        return Err(Failure::Integrity);
    }
    let mut bytes = Vec::with_capacity(SIZE as usize);
    while let Some(chunk) = response.chunk().await.map_err(|_| Failure::Network)? {
        if chunk.len() > SIZE as usize - bytes.len() {
            return Err(Failure::Integrity);
        }
        bytes.extend_from_slice(&chunk);
        progress.store(bytes.len() as u64, Ordering::Relaxed);
    }
    Ok(bytes)
}

// An explicit repair may replace only the four regular files belonging to
// this pack. Do not follow links or swap away a user-owned directory.
fn present(path: &Path, directory: bool) -> Result<bool, Failure> {
    match fs::symlink_metadata(path) {
        Ok(meta) if directory && meta.is_dir() => Ok(true),
        Ok(meta) if !directory && meta.is_file() => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        _ => Err(Failure::Storage),
    }
}

pub(super) fn inspect(dir: &Path) -> Result<Status, Failure> {
    if !present(dir.parent().ok_or(Failure::Storage)?, true)? || !present(dir, true)? {
        return Ok(Status::Missing);
    }
    let model = present(&dir.join("model.onnx"), false)?;
    let tokenizer = present(&dir.join("tokenizer.json"), false)?;
    Ok(if !model && !tokenizer {
        Status::Missing
    } else if model && tokenizer && minilm::verify_pack(dir).is_ok() {
        Status::Ready
    } else {
        Status::Invalid
    })
}

fn unpack(dir: &Path, bytes: Vec<u8>) -> Result<(), Failure> {
    if bytes.len() as u64 != SIZE || hex::encode(Sha256::digest(&bytes)) != SHA256 {
        return Err(Failure::Integrity);
    }
    // Authenticate the exact archive before reading any ZIP metadata. Extract
    // only fixed names and verify against the encoder's own pins before use.
    let parent = dir.parent().ok_or(Failure::Storage)?;
    present(parent, true)?;
    fs::create_dir_all(parent).map_err(|_| Failure::Storage)?;
    let stage = tempfile::tempdir_in(parent).map_err(|_| Failure::Storage)?;
    let mut zip = zip::ZipArchive::new(Cursor::new(bytes)).map_err(|_| Failure::Integrity)?;
    for name in FILES {
        let mut input = zip
            .by_name(&format!("models/minilm-zh-en-v1/{name}"))
            .map_err(|_| Failure::Integrity)?;
        let mut output =
            fs::File::create_new(stage.path().join(name)).map_err(|_| Failure::Storage)?;
        io::copy(&mut input, &mut output).map_err(|_| Failure::Storage)?;
        output.sync_all().map_err(|_| Failure::Storage)?;
    }
    drop(zip);
    minilm::verify_pack(stage.path()).map_err(|_| Failure::Integrity)?;
    if !present(dir, true)? {
        return fs::rename(stage.path(), dir).map_err(|_| Failure::Storage);
    }
    for name in FILES {
        present(&dir.join(name), false)?;
    }
    // Same filesystem, atomic file replacements. Each input has a single
    // accepted digest, so an interrupted repair can only leave valid inputs
    // or a pack that the encoder already rejects.
    for name in FILES {
        fs::rename(stage.path().join(name), dir.join(name)).map_err(|_| Failure::Storage)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_release_and_https_asset_hosts_only() {
        assert!(allowed(&Url::parse(URL).unwrap()));
        for url in [
            "http://github.com/a",
            "https://github.com.example.org/a",
            "https://example.org/",
            "https://github.com:8080/",
        ] {
            assert!(!allowed(&Url::parse(url).unwrap()));
        }
    }

    #[tokio::test]
    async fn rejects_server_error_and_unexpected_size_before_install() {
        use wiremock::{matchers::path, Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        for (code, expected) in [(404, Failure::Network), (200, Failure::Integrity)] {
            let route = format!("/{code}");
            Mock::given(path(&route))
                .respond_with(ResponseTemplate::new(code).set_body_bytes(b"truncated"))
                .mount(&server)
                .await;
            let response = reqwest::get(format!("{}{route}", server.uri()))
                .await
                .unwrap();
            let progress = AtomicU64::new(0);
            assert_eq!(receive(response, &progress).await.unwrap_err(), expected);
            assert_eq!(progress.load(Ordering::Relaxed), 0);
        }
    }

    #[test]
    fn bad_archive_cannot_replace_existing_files() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("pack");
        fs::create_dir(&dir).unwrap();
        let path = dir.join("model.onnx");
        fs::write(&path, b"old").unwrap();
        assert_eq!(
            unpack(&dir, vec![0; SIZE as usize]),
            Err(Failure::Integrity)
        );
        assert_eq!(fs::read(path).unwrap(), b"old");
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn links_cannot_redirect_installation() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("pack");
        std::os::unix::fs::symlink(root.path(), &dir).unwrap();
        assert_eq!(inspect(&dir), Err(Failure::Storage));
    }
}

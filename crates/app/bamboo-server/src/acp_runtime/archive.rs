//! Only built-in artifact URLs, member names and output paths are accepted.
//! No installer scripts, shell commands or archive-provided links are run.
use super::managed::Artifact;
use sha2::{Digest, Sha256, Sha512};
use std::{
    fs::{self, File},
    io::{self, Read},
    path::{Component, Path},
};
use tokio::io::AsyncWriteExt;

const DOWNLOAD_LIMIT: u64 = 512 * 1024 * 1024;
const EXTRACT_LIMIT: u64 = 1024 * 1024 * 1024;

pub(super) async fn download(
    client: &reqwest::Client,
    artifact: &Artifact,
    dir: &Path,
) -> Result<File, String> {
    // Retry a transient network failure once with an empty staging file.
    // Local writes, size limits and digest mismatches are never retried.
    for attempt in 0..=1 {
        let result = download_once(client, artifact, dir).await;
        match result {
            Ok(file) => return Ok(file),
            Err(TransferError::Local(reason)) => return Err(reason.into()),
            Err(TransferError::Network(e)) => {
                let retryable = e.status().is_none_or(|status| status.is_server_error());
                if attempt == 0 && retryable {
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                    continue;
                }
                let reason = if e.is_timeout() {
                    "transfer timed out".to_owned()
                } else {
                    e.status()
                        .map_or("connection interrupted".into(), |s| s.to_string())
                };
                return Err(format!(
                    "ACP download failed from {} ({reason})",
                    artifact.url
                ));
            }
        }
    }
    unreachable!()
}

enum TransferError {
    Local(&'static str),
    Network(reqwest::Error),
}

async fn download_once(
    client: &reqwest::Client,
    artifact: &Artifact,
    dir: &Path,
) -> Result<File, TransferError> {
    use TransferError::{Local, Network};
    let mut response = client
        .get(&artifact.url)
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(Network)?;
    let file = tempfile::tempfile_in(dir).map_err(|_| Local("cannot stage ACP download"))?;
    let mut file = tokio::fs::File::from_std(file);
    let mut remaining = DOWNLOAD_LIMIT;
    while let Some(bytes) = response.chunk().await.map_err(Network)? {
        remaining = remaining
            .checked_sub(bytes.len() as u64)
            .ok_or(Local("oversized ACP download"))?;
        file.write_all(&bytes)
            .await
            .map_err(|_| Local("cannot write ACP download"))?;
    }
    file.flush()
        .await
        .map_err(|_| Local("cannot finish ACP download"))?;
    Ok(file.into_std().await)
}

pub(super) fn file_digest(file: &mut File) -> io::Result<String> {
    hash::<Sha256>(file)
}
fn hash<D: Digest>(file: &mut File) -> io::Result<String> {
    let mut buf = vec![0; 256 * 1024];
    let mut hash = D::new();
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hash.update(&buf[..n]);
    }
    Ok(hex::encode(hash.finalize()))
}

pub(super) fn extract(mut file: File, artifact: &Artifact, stage: &Path) -> io::Result<()> {
    use std::io::Seek;
    file.rewind()?;
    let digest = match artifact.digest.len() {
        64 => hash::<Sha256>(&mut file)?,
        128 => hash::<Sha512>(&mut file)?,
        _ => return Err(io::Error::other("invalid ACP digest")),
    };
    if digest != artifact.digest {
        return Err(io::Error::other("ACP archive checksum mismatch"));
    }
    file.rewind()?;
    let mut remaining = EXTRACT_LIMIT;
    let mut count = 0;
    let mut write = |member: &Path, entry: &mut dyn Read| -> io::Result<()> {
        let Some((name, _)) = artifact
            .files
            .iter()
            .find(|(_, (source, _))| Path::new(source) == member)
        else {
            return Ok(());
        };
        let relative = Path::new(name);
        if !relative
            .components()
            .all(|c| matches!(c, Component::Normal(_)))
        {
            return Err(io::Error::other("invalid ACP catalog path"));
        }
        let target = stage.join(relative);
        fs::create_dir_all(
            target
                .parent()
                .ok_or_else(|| io::Error::other("invalid ACP target"))?,
        )?;
        let mut dest = File::create_new(&target)?;
        let len = io::copy(&mut entry.take(remaining + 1), &mut dest)?;
        remaining = remaining
            .checked_sub(len)
            .ok_or_else(|| io::Error::other("oversized ACP file"))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            dest.set_permissions(fs::Permissions::from_mode(0o700))?;
        }
        count += 1;
        Ok(())
    };
    if artifact.url.ends_with(".zip") {
        let mut zip = zip::ZipArchive::new(file)?;
        for i in 0..zip.len() {
            let mut entry = zip.by_index(i)?;
            if !entry.is_file() || entry.is_symlink() {
                continue;
            }
            let member = entry.name()?.into_owned();
            write(Path::new(&member), &mut entry)?;
        }
    } else {
        let mut tar = tar::Archive::new(
            flate2::read::GzDecoder::new(io::BufReader::new(file)).take(EXTRACT_LIMIT),
        );
        for entry in tar.entries()? {
            let mut entry = entry?;
            if !entry.header().entry_type().is_file() {
                continue;
            }
            let member = entry.path()?.into_owned();
            write(&member, &mut entry)?;
        }
    }
    if count != artifact.files.len() {
        return Err(io::Error::other("missing ACP archive members"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn interrupted_transfer_restarts_without_partial_bytes() {
        use tokio::io::AsyncReadExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let artifact = Artifact {
            url: format!("http://{}/runtime", listener.local_addr().unwrap()),
            digest: String::new(),
            files: Default::default(),
        };
        let server = tokio::spawn(async move {
            for body in ["bad", "good"] {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0; 1024];
                assert!(sock.read(&mut buf).await.unwrap() > 0);
                let response = format!(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 4\r\n\r\n{body}"
                );
                sock.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let mut file = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            download(&client, &artifact, dir.path()),
        )
        .await
        .unwrap()
        .unwrap();
        server.await.unwrap();
        std::io::Seek::rewind(&mut file).unwrap();
        let mut data = Vec::new();
        file.read_to_end(&mut data).unwrap();
        assert_eq!(data, b"good");
    }

    #[test]
    fn checks_archive_before_writing_and_uses_only_catalog_names() {
        let dir = tempfile::tempdir().unwrap();
        let mut gz = tar::Builder::new(flate2::write::GzEncoder::new(
            Vec::new(),
            flate2::Compression::fast(),
        ));
        for name in ["package/dist/index.js", "package/other.js"] {
            let mut header = tar::Header::new_gnu();
            header.set_size(4);
            header.set_mode(0o644);
            header.set_cksum();
            gz.append_data(&mut header, name, b"data".as_slice())
                .unwrap();
        }
        let bytes = gz.into_inner().unwrap().finish().unwrap();
        let archive = dir.path().join("test.tgz");
        fs::write(&archive, &bytes).unwrap();
        let mut artifact = Artifact {
            url: "https://example.invalid/test.tgz".into(),
            digest: "f".repeat(128),
            files: std::collections::BTreeMap::from([(
                "index.mjs".to_string(),
                ("package/dist/index.js".to_string(), "".into()),
            )]),
        };
        let unpack = |asset: &Artifact| extract(File::open(&archive).unwrap(), asset, dir.path());
        assert!(unpack(&artifact).is_err());
        assert!(!dir.path().join("index.mjs").exists());
        artifact.digest = hex::encode(Sha512::digest(bytes));
        unpack(&artifact).unwrap();
        assert_eq!(fs::read(dir.path().join("index.mjs")).unwrap(), b"data");
        assert!(!dir.path().join("package").exists());
        assert!(unpack(&artifact).is_err());
    }
}

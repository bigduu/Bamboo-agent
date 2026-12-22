//! One listener's cached identity. No disk I/O or parsing in the handshake.
use std::{
    fmt,
    fs::{File, OpenOptions},
    io::{Cursor, Read},
    path::Path,
    sync::{Arc, Condvar, Mutex, RwLock},
    time::Duration,
};

use bamboo_config::TlsConfig;
use rustls::{
    crypto::CryptoProvider,
    pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer},
    server::{ClientHello, ResolvesServerCert},
    sign::CertifiedKey,
};
use sha2::{Digest, Sha256};

const POLL_INTERVAL: Duration = Duration::from_secs(1);
const PEM_FILE_BYTES: usize = 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::server) enum ReloadError {
    CertificateRead,
    CertificateParse,
    CertificateEmpty,
    KeyRead,
    KeyParse,
    PairMismatch,
}

impl ReloadError {
    fn startup(self, tls: &TlsConfig) -> String {
        let cert = tls.cert_file.display();
        let key = tls.key_file.display();
        match self {
            Self::CertificateRead => {
                format!("TLS: failed to open cert_file '{cert}' as a bounded regular PEM file")
            }
            Self::CertificateParse => format!("TLS: failed to parse certificates from '{cert}'"),
            Self::CertificateEmpty => format!("TLS: no certificates found in cert_file '{cert}'"),
            Self::KeyRead | Self::KeyParse => {
                format!("TLS: failed to load key_file '{key}' as a bounded PEM private key")
            }
            Self::PairMismatch => {
                format!("TLS: rustls rejected the cert/key pair (cert '{cert}', key '{key}')")
            }
        }
    }
}

fn open_pem(path: &Path) -> std::io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true);
    // Follow operator-managed symlinks (e.g. certificate renewal layouts), but
    // do not let opening a FIFO block a Unix reload worker.
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK | libc::O_CLOEXEC);
    }
    let file = options.open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() > PEM_FILE_BYTES as u64 {
        return Err(std::io::Error::other("invalid PEM file size/type"));
    }
    Ok(file)
}

struct PemPair {
    cert: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
    fingerprint: [u8; 32],
}

impl PemPair {
    fn read(tls: &TlsConfig) -> Result<Self, ReloadError> {
        let file = open_pem(&tls.cert_file).map_err(|_| ReloadError::CertificateRead)?;
        let mut cert_bytes = Vec::new();
        file.take(PEM_FILE_BYTES as u64 + 1)
            .read_to_end(&mut cert_bytes)
            .map_err(|_| ReloadError::CertificateRead)?;
        if cert_bytes.len() > PEM_FILE_BYTES {
            return Err(ReloadError::CertificateRead);
        }
        let cert: Vec<_> = CertificateDer::pem_reader_iter(Cursor::new(&cert_bytes))
            .collect::<Result<_, _>>()
            .map_err(|_| ReloadError::CertificateParse)?;
        if cert.is_empty() {
            return Err(ReloadError::CertificateEmpty);
        }
        let file = open_pem(&tls.key_file).map_err(|_| ReloadError::KeyRead)?;
        // The existing first-supported-key policy, with bounded I/O. Keep key
        // material in the library's owned private-key type, not a PEM cache.
        let key = super::load_private_key(file.take(PEM_FILE_BYTES as u64))
            .map_err(|_| ReloadError::KeyParse)?;
        // An internal change detector only. Neither key bytes nor their digest
        // are emitted in diagnostics; correctness uses Rustls pair validation.
        let mut digest = Sha256::new();
        digest.update((cert_bytes.len() as u64).to_be_bytes());
        digest.update(&cert_bytes);
        digest.update(key.secret_der());
        Ok(Self {
            cert,
            key,
            fingerprint: digest.finalize().into(),
        })
    }

    fn certified_key(self, provider: &CryptoProvider) -> Result<CertifiedKey, ReloadError> {
        let certified = CertifiedKey::from_der(self.cert, self.key, provider)
            .map_err(|_| ReloadError::PairMismatch)?;
        // from_der permits unknown consistency with some providers. Renewal
        // requires a positively matched complete pair, never an unknown match.
        certified
            .keys_match()
            .map_err(|_| ReloadError::PairMismatch)?;
        Ok(certified)
    }
}

struct Current {
    key: Arc<CertifiedKey>,
    fingerprint: [u8; 32],
    error: Option<ReloadError>,
}

pub(in crate::server) struct ReloadingCertificate {
    paths: TlsConfig,
    provider: Arc<CryptoProvider>,
    current: RwLock<Current>,
    refresh_lock: Mutex<()>,
    stop: Arc<(Mutex<bool>, Condvar)>,
}

impl fmt::Debug for ReloadingCertificate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReloadingCertificate")
            .finish_non_exhaustive()
    }
}

impl ReloadingCertificate {
    // Keep initialization separate from polling so tests that assert the
    // result of a particular refresh are the sole writer to that resolver.
    fn load(paths: TlsConfig, provider: Arc<CryptoProvider>) -> Result<Arc<Self>, String> {
        let pair = PemPair::read(&paths).map_err(|error| error.startup(&paths))?;
        let fingerprint = pair.fingerprint;
        let key = pair
            .certified_key(&provider)
            .map_err(|error| error.startup(&paths))?;
        Ok(Arc::new(Self {
            paths,
            provider,
            current: RwLock::new(Current {
                key: Arc::new(key),
                fingerprint,
                error: None,
            }),
            refresh_lock: Mutex::new(()),
            stop: Arc::new((Mutex::new(false), Condvar::new())),
        }))
    }

    pub(super) fn start(
        paths: TlsConfig,
        provider: Arc<CryptoProvider>,
    ) -> Result<Arc<Self>, String> {
        let resolver = Self::load(paths, provider)?;
        let weak = Arc::downgrade(&resolver);
        let stop = resolver.stop.clone();
        std::thread::Builder::new()
            .name("bamboo-tls-reload".into())
            .spawn(move || loop {
                let (lock, wake) = &*stop;
                let stopped = lock.lock().unwrap_or_else(|error| error.into_inner());
                let (stopped, _) = wake
                    .wait_timeout_while(stopped, POLL_INTERVAL, |stopped| !*stopped)
                    .unwrap_or_else(|error| error.into_inner());
                if *stopped {
                    break;
                }
                drop(stopped);
                let Some(resolver) = weak.upgrade() else {
                    break;
                };
                let _ = resolver.refresh();
            })
            .map_err(|error| format!("TLS: failed to start PEM reload worker: {error}"))?;
        Ok(resolver)
    }

    pub(in crate::server) fn refresh(&self) -> Result<bool, ReloadError> {
        let _serial = self
            .refresh_lock
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let candidate = (|| {
            let pair = PemPair::read(&self.paths)?;
            if pair.fingerprint
                == self
                    .current
                    .read()
                    .unwrap_or_else(|error| error.into_inner())
                    .fingerprint
            {
                return Ok(None);
            }
            let fingerprint = pair.fingerprint;
            let key = Arc::new(pair.certified_key(&self.provider)?);
            Ok(Some((key, fingerprint)))
        })();
        let mut current = self
            .current
            .write()
            .unwrap_or_else(|error| error.into_inner());
        match candidate {
            Ok(candidate) => {
                let changed = candidate.is_some();
                let previous = candidate.map(|(key, fingerprint)| {
                    current.fingerprint = fingerprint;
                    std::mem::replace(&mut current.key, key)
                });
                let recovered = current.error.take().is_some();
                drop(current);
                // Neither diagnostics nor old-key destruction hold the cache
                // write lock that handshake callbacks need.
                drop(previous);
                if changed || recovered {
                    tracing::info!("TLS PEM renewal accepted; cached listener identity ready");
                }
                Ok(changed)
            }
            Err(error) => {
                let report = current.error != Some(error);
                current.error = Some(error);
                drop(current);
                if report {
                    tracing::warn!(reason = ?error, "TLS PEM renewal rejected; keeping previous listener identity");
                }
                Err(error)
            }
        }
    }

    #[cfg(test)]
    pub(in crate::server) fn last_error(&self) -> Option<ReloadError> {
        self.current
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .error
    }
}

impl ResolvesServerCert for ReloadingCertificate {
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(
            self.current
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .key
                .clone(),
        )
    }
}

impl Drop for ReloadingCertificate {
    fn drop(&mut self) {
        let (lock, wake) = &*self.stop;
        *lock.lock().unwrap_or_else(|error| error.into_inner()) = true;
        wake.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::super::test_support::gen_self_signed;
    use super::*;

    fn paths(home: &Path) -> TlsConfig {
        let (cert_file, key_file) = gen_self_signed(home)
            .unwrap()
            .expect("openssl is required for renewal validation");
        TlsConfig {
            cert_file,
            key_file,
        }
    }

    #[test]
    fn rejected_pem_inputs_leave_the_exact_last_known_good_key_and_bounded_reason() {
        let home = tempfile::tempdir().unwrap();
        let paths = paths(home.path());
        let cert = std::fs::read(&paths.cert_file).unwrap();
        let key = std::fs::read(&paths.key_file).unwrap();
        let resolver = ReloadingCertificate::load(
            paths.clone(),
            Arc::new(rustls::crypto::ring::default_provider()),
        )
        .unwrap();
        let original = resolver.current.read().unwrap().key.clone();
        for (file, bytes, expected) in [
            (
                &paths.cert_file,
                b"PRIVATE_INVALID_CERT".as_slice(),
                ReloadError::CertificateEmpty,
            ),
            (
                &paths.cert_file,
                b"-----BEGIN CERTIFICATE-----\n!invalid!\n-----END CERTIFICATE-----\n".as_slice(),
                ReloadError::CertificateParse,
            ),
            (
                &paths.key_file,
                b"PRIVATE_INVALID_KEY".as_slice(),
                ReloadError::KeyParse,
            ),
        ] {
            std::fs::write(&paths.cert_file, &cert).unwrap();
            std::fs::write(&paths.key_file, &key).unwrap();
            std::fs::write(file, bytes).unwrap();
            for _ in 0..2 {
                assert_eq!(resolver.refresh(), Err(expected));
                assert_eq!(resolver.last_error(), Some(expected));
                assert!(Arc::ptr_eq(
                    &original,
                    &resolver.current.read().unwrap().key
                ));
                assert!(!format!("{resolver:?} {expected:?}").contains("PRIVATE_INVALID"));
            }
        }
        std::fs::write(&paths.cert_file, &cert).unwrap();
        let oversized = OpenOptions::new()
            .write(true)
            .open(&paths.key_file)
            .unwrap();
        oversized.set_len(PEM_FILE_BYTES as u64 + 1).unwrap();
        drop(oversized);
        assert_eq!(resolver.refresh(), Err(ReloadError::KeyRead));
        assert!(Arc::ptr_eq(
            &original,
            &resolver.current.read().unwrap().key
        ));
        std::fs::remove_file(&paths.key_file).unwrap();
        assert_eq!(resolver.refresh(), Err(ReloadError::KeyRead));
        std::fs::create_dir(&paths.key_file).unwrap();
        assert_eq!(resolver.refresh(), Err(ReloadError::KeyRead));
        std::fs::remove_dir(&paths.key_file).unwrap();
        std::fs::write(&paths.key_file, &key).unwrap();
        assert_eq!(resolver.refresh(), Ok(false));
        assert!(resolver.last_error().is_none());
    }

    #[test]
    fn renewed_pair_is_detected_even_when_file_lengths_and_timestamps_are_preserved() {
        let old = tempfile::tempdir().unwrap();
        let new = tempfile::tempdir().unwrap();
        let paths = paths(old.path());
        let new_paths = self::paths(new.path());
        let mut replacements = Vec::new();
        for (old, new) in [
            (&paths.cert_file, &new_paths.cert_file),
            (&paths.key_file, &new_paths.key_file),
        ] {
            let mut before = std::fs::read(old).unwrap();
            let mut after = std::fs::read(new).unwrap();
            let len = before.len().max(after.len()) + 16;
            before.resize(len, b'\n');
            after.resize(len, b'\n');
            std::fs::write(old, before).unwrap();
            replacements.push((
                old,
                after,
                std::fs::metadata(old).unwrap().modified().unwrap(),
            ));
        }
        let resolver = ReloadingCertificate::load(
            paths.clone(),
            Arc::new(rustls::crypto::ring::default_provider()),
        )
        .unwrap();
        let original = resolver.current.read().unwrap().key.clone();
        for (path, bytes, modified) in replacements {
            std::fs::write(path, &bytes).unwrap();
            OpenOptions::new()
                .write(true)
                .open(path)
                .unwrap()
                .set_times(std::fs::FileTimes::new().set_modified(modified))
                .unwrap();
            let metadata = std::fs::metadata(path).unwrap();
            assert_eq!(metadata.len(), bytes.len() as u64);
            assert_eq!(metadata.modified().unwrap(), modified);
        }
        assert_eq!(resolver.refresh(), Ok(true));
        assert_ne!(resolver.current.read().unwrap().key.cert, original.cert);
        assert_eq!(resolver.refresh(), Ok(false));
    }

    #[cfg(unix)]
    #[test]
    fn operator_pem_symlink_targets_can_renew_without_accepting_a_partial_pair() {
        use std::os::unix::fs::symlink;
        let old = tempfile::tempdir().unwrap();
        let new = tempfile::tempdir().unwrap();
        let links = tempfile::tempdir().unwrap();
        let old_paths = paths(old.path());
        let new_paths = paths(new.path());
        let configured = TlsConfig {
            cert_file: links.path().join("cert.pem"),
            key_file: links.path().join("key.pem"),
        };
        symlink(&old_paths.cert_file, &configured.cert_file).unwrap();
        symlink(&old_paths.key_file, &configured.key_file).unwrap();
        let resolver = ReloadingCertificate::load(
            configured.clone(),
            Arc::new(rustls::crypto::ring::default_provider()),
        )
        .unwrap();
        let original = resolver.current.read().unwrap().key.clone();
        std::fs::remove_file(&configured.cert_file).unwrap();
        symlink(&new_paths.cert_file, &configured.cert_file).unwrap();
        assert_eq!(resolver.refresh(), Err(ReloadError::PairMismatch));
        assert!(Arc::ptr_eq(
            &original,
            &resolver.current.read().unwrap().key
        ));
        std::fs::remove_file(&configured.key_file).unwrap();
        symlink(&new_paths.key_file, &configured.key_file).unwrap();
        assert_eq!(resolver.refresh(), Ok(true));
        assert_ne!(resolver.current.read().unwrap().key.cert, original.cert);
        assert!(resolver.last_error().is_none());
    }
}

use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    process::{Child, Stdio},
    time::Duration,
};
use tokio::time::Instant;

use crate::host_readiness::{current_log_tail, HealthProbe, LOG_TAIL_BYTES};
pub(super) use crate::root_probe_evidence::{observe_http, HttpEvidence};

#[path = "listener_discovery.rs"]
mod listener_discovery;
use listener_discovery::ListenerDiscovery;

const STARTUP_BUDGET: Duration = Duration::from_secs(30);
const PROBE_INTERVAL: Duration = Duration::from_millis(30);

async fn probe_health(
    client: &reqwest::Client,
    base: &str,
    probe: &mut HealthProbe,
    evidence: &mut HttpEvidence,
) -> bool {
    let response = probe.send(client.get(format!("{base}/health"))).await;
    let next_probe = Instant::now() + PROBE_INTERVAL;
    let healthy = tokio::time::timeout_at(next_probe, observe_http(response, evidence))
        .await
        .is_ok_and(|success| success);
    if !healthy {
        tokio::time::sleep_until(next_probe).await;
    }
    healthy
}

struct Launch {
    id: uuid::Uuid,
    generation: usize,
    requested_port: u16,
    address: Option<SocketAddr>,
    log: PathBuf,
    log_start: u64,
    readiness_reported: bool,
}

pub struct Host(pub Child, Launch);

pub fn start_host(data: &Path, generation: usize) -> Host {
    start_on_port(data, generation, 0)
}

fn start_on_port(data: &Path, generation: usize, port: u16) -> Host {
    let path = data.join(format!("host-{generation}.log"));
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .unwrap();
    let launch = Launch {
        id: uuid::Uuid::new_v4(),
        generation,
        requested_port: port,
        readiness_reported: false,
        address: None,
        log: path,
        log_start: log.metadata().unwrap().len(),
    };
    let process = crate::actor_host::serve(data, port)
        .args(["--workers", "1"])
        .env("RUST_LOG", "info")
        .stdout(Stdio::from(log.try_clone().unwrap()))
        .stderr(Stdio::from(log))
        .spawn()
        .unwrap_or_else(|error| {
            panic!(
                "Host spawn failed: launch={} generation={} log={}: {error}",
                launch.id,
                launch.generation,
                launch.log.display()
            )
        });
    Host(process, launch)
}

impl Host {
    pub fn generation(&self) -> usize {
        self.1.generation
    }

    fn diagnostics(&mut self, reason: &str) -> String {
        let exit = match self.0.try_wait() {
            Ok(Some(status)) => status.to_string(),
            Ok(None) => "running".to_string(),
            Err(error) => format!("unavailable: {error}"),
        };
        let tail = match current_log_tail(&self.1.log, self.1.log_start) {
            Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
            Err(error) => format!("current-launch log unavailable: {error}"),
        };
        let endpoint = self.1.address.map_or_else(
            || "unannounced".into(),
            |address| format!("http://{address}/api/v1"),
        );
        format!(
            "{reason}: pid={} launch={} generation={} exit={} endpoint={endpoint} requested_port={} log={} start={}\nCurrent-launch log tail (at most {LOG_TAIL_BYTES} bytes):\n{tail}",
            self.0.id(),
            self.1.id,
            self.1.generation,
            exit,
            self.1.requested_port,
            self.1.log.display(),
            self.1.log_start
        )
    }

    pub async fn ready(&mut self, client: &reqwest::Client) -> Result<String, String> {
        let mut discovery = ListenerDiscovery::new(self.1.log_start);
        let mut probe = HealthProbe::default();
        let mut last_probe = HttpEvidence::default();
        let ready = tokio::time::timeout(STARTUP_BUDGET, async {
            loop {
                match self.0.try_wait() {
                    Ok(None) => {}
                    Ok(Some(_)) => return Err("Host exited before readiness".into()),
                    Err(error) => return Err(format!("Host status failed: {error}")),
                }
                let address = discovery
                    .read(&self.1.log)
                    .map_err(|error| format!("Host log read failed: {error}"))?;
                if let Some(address) = address {
                    self.1.address = Some(address);
                    let base = format!("http://{address}/api/v1");
                    if probe_health(client, &base, &mut probe, &mut last_probe).await {
                        return match self.0.try_wait() {
                            Ok(None) => Ok(base),
                            Ok(Some(_)) => Err("Host exited during health probe".into()),
                            Err(error) => Err(format!("Host status failed: {error}")),
                        };
                    }
                } else {
                    tokio::time::sleep(PROBE_INTERVAL).await;
                }
            }
        })
        .await;
        let reason = match ready {
            Ok(Ok(base)) => return Ok(base),
            Ok(Err(reason)) => reason,
            Err(_) => "Host readiness timed out".into(),
        };
        let error = self.diagnostics(&format!("{reason}; {}", probe.summary(Some(&last_probe))));
        // Do not read and print a second tail if the caller panics with this receipt.
        self.1.readiness_reported = true;
        Err(error)
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        if std::thread::panicking() && !self.1.readiness_reported {
            eprintln!("{}", self.diagnostics("Host before panic teardown"));
        }
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[cfg(test)]
mod tests {
    use super::listener_discovery::{announced_address, DISCOVERY_READ_BYTES};
    use super::*;
    use actix_web::{web, App, HttpResponse, HttpServer};
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    fn isolated_data(path: &Path) {
        std::fs::create_dir_all(path).unwrap();
        std::fs::write(
            path.join("config.json"),
            serde_json::to_vec(&serde_json::json!({
                "provider":"openai",
                "providers":{"openai":{"api_key":"fixture-key","base_url":"http://127.0.0.1:9/v1","model":"fixture"}},
                "defaults":{"chat":{"provider":"openai","model":"fixture"}}
            }))
            .unwrap(),
        )
        .unwrap();
    }

    fn client() -> reqwest::Client {
        reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .pool_max_idle_per_host(0)
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap()
    }

    async fn healthy_peer() -> (SocketAddr, Arc<AtomicUsize>, actix_web::dev::ServerHandle) {
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let server = HttpServer::new(move || {
            let calls = observed.clone();
            App::new().default_service(web::to(move || {
                calls.fetch_add(1, Ordering::SeqCst);
                async { HttpResponse::Ok().body("OK") }
            }))
        })
        .workers(1)
        .bind(("127.0.0.1", 0))
        .unwrap();
        let address = server.addrs()[0];
        let server = server.run();
        let handle = server.handle();
        actix_web::rt::spawn(server);
        (address, calls, handle)
    }

    #[actix_web::test]
    async fn cancelled_health_send_retains_the_previous_status_and_request_count() {
        let server = HttpServer::new(|| {
            App::new().default_service(web::to(|| async {
                HttpResponse::ServiceUnavailable().finish()
            }))
        })
        .workers(1)
        .bind(("127.0.0.1", 0))
        .unwrap();
        let url = format!("http://{}/api/v1/health", server.addrs()[0]);
        let server = server.run();
        let handle = server.handle();
        actix_web::rt::spawn(server);
        let client = client();
        let mut probe = HealthProbe::default();
        let first = probe.send(client.get(url)).await.unwrap();
        assert_eq!(first.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
        // Wait for a real request to reach the second listener, then cancel
        // before it has returned any headers. No sleeps or guessed timing.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/api/v1/health", listener.local_addr().unwrap());
        tokio::select! {
            response = probe.send(client.get(url)) => panic!("unexpected response: {response:?}"),
            accepted = listener.accept() => { let _peer = accepted.unwrap(); }
        }
        let receipt = probe.summary(None);
        assert!(receipt.contains("attempts=2 in_flight=true"), "{receipt}");
        assert!(receipt.contains("status=503"), "{receipt}");
        let large = format!("status=503 {}{}", "字".repeat(2000), "beyond-budget");
        let summary = probe.summary(Some(&large));
        assert_eq!(summary.chars().count(), 1024);
        assert!(!summary.contains("beyond-budget"));
        handle.stop(false).await;
    }

    #[actix_web::test]
    async fn stalled_health_body_retains_evidence_within_the_next_probe_interval() {
        let server = HttpServer::new(|| {
            App::new().route(
                "/api/v1/health",
                web::get().to(|| async {
                    HttpResponse::ServiceUnavailable()
                        .insert_header(("retry-after", "1"))
                        .streaming(futures::stream::pending::<
                            Result<web::Bytes, actix_web::Error>,
                        >())
                }),
            )
        })
        .workers(1)
        .bind(("127.0.0.1", 0))
        .unwrap();
        let base = format!("http://{}/api/v1", server.addrs()[0]);
        let server = server.run();
        let handle = server.handle();
        actix_web::rt::spawn(server);

        let mut probe = HealthProbe::default();
        let mut last_probe = HttpEvidence::default();
        assert!(!probe_health(&client(), &base, &mut probe, &mut last_probe).await);
        let evidence = probe.summary(Some(&last_probe));
        assert!(
            evidence.contains("attempts=1 in_flight=false"),
            "{evidence}"
        );
        assert!(evidence.contains("status=503"), "{evidence}");
        assert!(evidence.contains("retry-after=\"1\""), "{evidence}");
        assert!(evidence.contains("body_read=incomplete"), "{evidence}");
        handle.stop(false).await;
    }

    #[actix_web::test]
    async fn ephemeral_hosts_publish_owned_addresses_and_restart() {
        let temp = tempfile::tempdir().unwrap();
        let first_data = temp.path().join("first");
        let second_data = temp.path().join("second");
        isolated_data(&first_data);
        isolated_data(&second_data);
        let (peer, calls, handle) = healthy_peer().await;
        let stale = format!("STALE_LAUNCH\nUnified server running on http://{peer}\n");
        std::fs::write(first_data.join("host-1.log"), &stale).unwrap();
        let mut first = start_host(&first_data, 1);
        let mut second = start_host(&second_data, 1);
        let client = client();
        let (first_base, second_base) = tokio::join!(first.ready(&client), second.ready(&client));
        let first_base = first_base.unwrap();
        let second_base = second_base.unwrap();
        assert_ne!(first_base, second_base);
        assert_ne!(first_base, format!("http://{peer}/api/v1"));
        let diagnostics = first.diagnostics("test");
        assert!(
            diagnostics.contains(&format!("endpoint={first_base}")),
            "{diagnostics}"
        );
        assert!(
            diagnostics.contains(&format!("pid={}", first.0.id())),
            "{diagnostics}"
        );
        let first_launch = first.1.id;
        drop(first);
        std::fs::write(
            first_data.join("host-2.log"),
            format!(
                "{stale}Unified server running on {}\n",
                first_base.trim_end_matches("/api/v1")
            ),
        )
        .unwrap();
        let mut restarted = start_host(&first_data, 2);
        assert_ne!(first_launch, restarted.1.id);
        let restarted_base = restarted.ready(&client).await.unwrap();
        assert_ne!(restarted_base, second_base);
        assert_ne!(restarted_base, format!("http://{peer}/api/v1"));
        let embedded = bamboo_server::services::frontend_package::has_embedded_frontend_package();
        for data in [&first_data, &second_data] {
            assert_eq!(data.join("fixture-static").is_dir(), embedded);
            if embedded {
                assert!(
                    !data.join("frontend").try_exists().unwrap(),
                    "an Actor fixture unpacked the embedded UI"
                );
            }
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0, "never probe a stale peer");
        drop(restarted);
        drop(second);
        handle.stop(true).await;
    }

    #[actix_web::test]
    async fn occupied_port_reports_current_launch_exit_without_probing_peer() {
        let temp = tempfile::tempdir().unwrap();
        isolated_data(temp.path());
        let (peer, calls, handle) = healthy_peer().await;
        std::fs::write(
            temp.path().join("host-1.log"),
            format!("STALE_LAUNCH\nUnified server running on http://{peer}\n"),
        )
        .unwrap();
        let mut host = start_on_port(temp.path(), 1, peer.port());
        let error = host.ready(&client()).await.unwrap_err();
        assert!(error.contains("Host exited before readiness"), "{error}");
        for evidence in [
            format!("pid={}", host.0.id()),
            format!("launch={}", host.1.id),
            "generation=1".to_string(),
            "exit=exit status:".to_string(),
            "endpoint=unannounced".to_string(),
            format!("requested_port={}", peer.port()),
            "attempts=0 in_flight=false".to_string(),
            "last GET /api/v1/health: no HTTP result captured".to_string(),
            "host-1.log".to_string(),
            "Failed to bind listener".to_string(),
        ] {
            assert!(error.contains(&evidence), "missing {evidence}: {error}");
        }
        assert!(!error.contains("STALE_LAUNCH"));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        drop(host);
        handle.stop(true).await;
    }

    #[test]
    fn startup_log_is_bounded_and_excludes_previous_launches() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("host.log");
        let old = b"STALE\nUnified server running on http://127.0.0.1:45678\n";
        std::fs::write(&path, old).unwrap();
        let start = old.len() as u64;
        assert!(announced_address(&current_log_tail(&path, start).unwrap()).is_none());
        for invalid in [
            "127.0.0.1:0",
            "192.0.2.1:45678",
            "[::1]:45678",
            "127.0.0.1:45678 trailing text",
        ] {
            assert!(announced_address(
                format!("Unified server running on http://{invalid}\n").as_bytes()
            )
            .is_none());
        }
        let mut log = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        use std::io::Write;
        log.write_all(&[b'x'; (LOG_TAIL_BYTES * 2) as usize])
            .unwrap();
        log.write_all(b"\nUnified server running on http://127.0.0.1:45679\n")
            .unwrap();
        let tail = current_log_tail(&path, start).unwrap();
        assert!(tail.len() as u64 <= LOG_TAIL_BYTES);
        assert!(!String::from_utf8_lossy(&tail).contains("STALE"));
        assert_eq!(
            announced_address(&tail),
            Some("127.0.0.1:45679".parse().unwrap())
        );
        assert!(current_log_tail(&path, u64::MAX).is_err());
    }

    #[test]
    fn discovery_retains_announcements_across_large_logs_and_split_writes() {
        use std::io::Write;
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("host.log");
        let stale = b"Unified server running on http://127.0.0.1:45678\n";
        std::fs::write(&path, stale).unwrap();
        let mut discovery = ListenerDiscovery::new(stale.len() as u64);
        assert_eq!(discovery.read(&path).unwrap(), None);
        let mut log = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        log.write_all(&[b'x'; (DISCOVERY_READ_BYTES * 2) as usize])
            .unwrap();
        log.write_all(b"\nUnified server running on http://127.0.0.1:45679\n")
            .unwrap();
        log.write_all(&[b'x'; (DISCOVERY_READ_BYTES * 2) as usize])
            .unwrap();
        assert!(announced_address(&current_log_tail(&path, stale.len() as u64).unwrap()).is_none());
        let expected = Some("127.0.0.1:45679".parse().unwrap());
        let mut found = None;
        for _ in 0..8 {
            found = discovery.read(&path).unwrap();
            if found.is_some() {
                break;
            }
        }
        assert_eq!(found, expected);
        log.write_all(b"\nUnified server running on http://127.0.0.1:45680\n")
            .unwrap();
        assert_eq!(discovery.read(&path).unwrap(), expected);

        let mut split = ListenerDiscovery::new(log.metadata().unwrap().len());
        log.write_all(b"Unified server running on http://127.0.0.1:456")
            .unwrap();
        assert_eq!(split.read(&path).unwrap(), None);
        log.write_all(b"81\n").unwrap();
        assert_eq!(
            split.read(&path).unwrap(),
            Some("127.0.0.1:45681".parse().unwrap())
        );
    }
}

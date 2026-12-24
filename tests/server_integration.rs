//! Server integration tests
//!
//! Tests for server startup, configuration, and basic functionality.

use bamboo_agent::{BambooServer, Config};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bamboo_config_default() {
        let config = Config::default();
        assert!(config.server.port > 0);
        assert!(!config.server.bind.is_empty());
        assert!(!bamboo_config::paths::bamboo_dir()
            .to_string_lossy()
            .is_empty());
    }

    #[test]
    fn test_bamboo_server_creation() {
        let config = Config::default();
        let server = BambooServer::new(config);
        assert!(!server.server_addr().is_empty());
    }

    #[test]
    fn test_bamboo_server_addr() {
        let mut config = Config::default();
        config.server.port = 8080;
        config.server.bind = "127.0.0.1".to_string();

        let server = BambooServer::new(config);
        assert!(server.server_addr().contains("127.0.0.1"));
        assert!(server.server_addr().contains("8080"));
    }

    #[test]
    fn test_bamboo_paths() {
        use bamboo_config::paths::*;

        let bamboo_home = bamboo_dir();
        assert!(bamboo_home.to_string_lossy().ends_with(".bamboo"));
    }

    #[test]
    fn test_bamboo_builder() {
        use bamboo_agent::BambooBuilder;
        use std::path::PathBuf;

        let server = BambooBuilder::new()
            .port(3000)
            .bind("0.0.0.0")
            .data_dir(PathBuf::from("/tmp/test"))
            .build()
            .unwrap();

        assert!(server.server_addr().contains("0.0.0.0"));
        assert!(server.server_addr().contains("3000"));
    }
}

mod startup_access_password {
    use std::fs;
    use std::net::TcpListener;
    use std::path::Path;
    use std::process::Stdio;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    use std::time::Duration;

    use futures::{future::join_all, SinkExt, StreamExt};
    use reqwest::{header, Client, Response, StatusCode};
    use serde_json::{json, Value};
    use tokio::{process::Command, time};
    use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Message};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, Request, ResponseTemplate};

    // Each fixture boots an entire AppState and extracts the embedded frontend.
    // Keep those boots sequential so the startup deadlines are reproducible.
    static SERVER_STARTUP: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    fn command(fixture: &Path) -> (Command, String) {
        command_with_bind(fixture, "0.0.0.0")
    }

    fn command_with_bind(fixture: &Path, bind: &str) -> (Command, String) {
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let mut command = serve_command(fixture);
        command
            .args(["--bind", bind, "--port"])
            .arg(port.to_string());
        (command, format!("http://127.0.0.1:{port}"))
    }

    fn serve_command(fixture: &Path) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_bamboo"));
        command
            .env_clear()
            .env("BAMBOO_PLUGIN_OFFLINE", "1")
            .current_dir(fixture)
            .env("HOME", fixture)
            .env("USERPROFILE", fixture)
            .env("BAMBOO_JIANDU_DATA_DIR", fixture.join("jiandu"))
            .env("BAMBOO_WS_AUTH_DEADLINE_MS", "300")
            .args(["serve", "--workers", "1"])
            .arg("--data-dir")
            .arg(fixture.join("data"))
            .stdin(Stdio::null())
            .kill_on_drop(true);
        #[cfg(windows)]
        if let Some(system_root) = std::env::var_os("SystemRoot") {
            command.env("SystemRoot", system_root);
        }
        command
    }

    async fn ready(
        mut command: Command,
        client: &Client,
        base: &str,
        fixture: &Path,
    ) -> tokio::process::Child {
        let log = fixture.join("bamboo-test.log");
        let file = fs::File::create(&log).unwrap();
        let mut child = command
            .stdout(file.try_clone().unwrap())
            .stderr(file)
            .spawn()
            .unwrap();
        let started = time::timeout(Duration::from_secs(30), async {
            loop {
                if child.try_wait().unwrap().is_some() {
                    break false;
                }
                if client
                    .get(format!("{base}/api/v1/health"))
                    .send()
                    .await
                    .is_ok_and(|response| response.status().is_success())
                {
                    break true;
                }
                time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await;
        assert_eq!(started.ok(), Some(true), "{:?}", fs::read_to_string(log));
        child
    }

    #[tokio::test]
    async fn first_local_node_verifies_echo_without_restarting_the_host() {
        let _startup = SERVER_STARTUP.lock().await;
        let temp = tempfile::tempdir().unwrap();
        let fixture = temp.path();
        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(45))
            .build()
            .unwrap();
        let (command, base) = command_with_bind(fixture, "127.0.0.1");
        let mut host = ready(command, &client, &base, fixture).await;
        let nodes = format!("{base}/api/v1/bamboo/settings/nodes");
        let data = fixture.join("data");
        assert!(!data.join("broker").exists());
        let created = client
            .post(&nodes)
            .json(&json!({
                "expected_revision": 0, "label": "First", "placement": {"type": "local"},
                "credential_changes": {
                    "password": {"action":"clear"}, "private_key": {"action":"clear"},
                    "passphrase": {"action":"clear"}
                }
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(
            created.status(),
            StatusCode::CREATED,
            "{}",
            created.text().await.unwrap()
        );
        let created: Value = created.json().await.unwrap();
        let node = format!("{nodes}/{}", created["node_id"].as_str().unwrap());
        let revision = created["revision"].as_u64().unwrap();
        let action = |path: String| {
            let request = client.post(format!("{node}/{path}"));
            async move {
                let response = request.send().await.unwrap();
                assert_eq!(
                    response.status(),
                    StatusCode::OK,
                    "{}",
                    response.text().await.unwrap()
                );
                response.json::<Value>().await.unwrap()
            }
        };
        let test = action(format!("test?expected_revision={revision}")).await;
        assert_eq!(test["ok"], true);
        assert_eq!(test["revision"], revision);
        // The host verifies a ping over the broker before returning Running.
        let deployed = action(format!("deploy?echo=true&expected_revision={revision}")).await;
        let stopped = action(format!("stop?expected_revision={}", deployed["revision"])).await;
        host.kill().await.unwrap();
        assert_eq!(deployed["state"]["status"], "running");
        assert!(deployed["state"]["worker_id"].is_string());
        assert_eq!(stopped["state"]["status"], "stopped");
        assert!(!data.join("broker.json").exists());
    }

    #[tokio::test]
    async fn model_catalog_retries_recovered_invalid_provider_responses() {
        let _startup = SERVER_STARTUP.lock().await;
        let temp = tempfile::tempdir().unwrap();
        let fixture = temp.path();
        let data = fixture.join("data");
        fs::create_dir(&data).unwrap();

        let upstream = MockServer::start().await;
        let recovered = Arc::new(AtomicBool::new(false));
        let healthy = json!({"data":[{"id":"recovered-model","max_context_tokens":8192}]});
        let empty = json!({"data":[]});
        let cases = [
            (
                "unknown-envelope",
                json!({"unexpected":[{"id":"ignored"}]}),
                healthy.clone(),
            ),
            (
                "unusable-ids",
                json!({"data":[{"id":123},{"name":"not-an-id"},{"id":" "},{"id":""}]}),
                healthy.clone(),
            ),
            ("empty", empty.clone(), empty),
            ("healthy", healthy.clone(), healthy),
        ];
        let mut providers = serde_json::Map::new();
        for (name, initial, after) in cases {
            providers.insert(
                name.into(),
                json!({
                    "provider_type":"openai",
                    "enabled":true,
                    "label":name,
                    "model":"chat",
                    "runtime_models":["chat"],
                    "base_url":format!("{}/{name}", upstream.uri()),
                    "api_key":"fixture-key-not-a-real-credential"
                }),
            );
            let recovered = Arc::clone(&recovered);
            Mock::given(method("GET"))
                .and(path(format!("/{name}/models")))
                .respond_with(move |_: &Request| {
                    let catalog = if recovered.load(Ordering::Relaxed) {
                        &after
                    } else {
                        &initial
                    };
                    ResponseTemplate::new(200).set_body_json(catalog)
                })
                .mount(&upstream)
                .await;
        }
        fs::write(
            data.join("config.json"),
            serde_json::to_vec(&json!({
                "headless_auth":true,
                "features":{"provider_model_ref":true},
                "default_provider_instance":"unknown-envelope",
                "defaults":{"chat":{"provider":"unknown-envelope","model":"chat"}},
                "provider_instances":providers
            }))
            .unwrap(),
        )
        .unwrap();

        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let (command, base) = command_with_bind(fixture, "127.0.0.1");
        let mut host = ready(command, &client, &base, fixture).await;
        let url = format!("{base}/api/v1/bamboo/provider-catalog/fetch-models");
        let fetch = |provider: &str| {
            let request = client.post(&url).json(&json!({"provider":provider}));
            async move {
                let response = request.send().await.unwrap();
                let status = response.status();
                (status, response.json::<Value>().await.unwrap())
            }
        };
        let wrong_envelope = fetch("unknown-envelope").await;
        let unusable_ids = fetch("unusable-ids").await;
        let empty = fetch("empty").await;
        let healthy = fetch("healthy").await;
        recovered.store(true, Ordering::Relaxed);
        let recovered_envelope = fetch("unknown-envelope").await;
        let recovered_ids = fetch("unusable-ids").await;
        let cached_recovery = fetch("unknown-envelope").await;
        let requests = upstream.received_requests().await.unwrap();
        let counts = ["unknown-envelope", "unusable-ids", "empty", "healthy"].map(|name| {
            let route = format!("/{name}/models");
            requests
                .iter()
                .filter(|request| request.url.path() == route)
                .count()
        });
        host.kill().await.unwrap();

        assert_eq!(
            (wrong_envelope.0, unusable_ids.0, counts),
            (StatusCode::BAD_REQUEST, StatusCode::BAD_REQUEST, [2, 2, 1, 1]),
            "wrong envelope {wrong_envelope:?} recovered as {recovered_envelope:?}; unusable IDs {unusable_ids:?} recovered as {recovered_ids:?}"
        );
        for (_, body) in [wrong_envelope, unusable_ids] {
            assert_eq!(body["error"]["code"], "model_discovery_invalid_response");
        }
        assert_eq!(empty.0, StatusCode::OK);
        assert_eq!(empty.1["fetched"][0]["models"], json!([]));
        for (status, body) in [healthy, recovered_envelope, recovered_ids, cached_recovery] {
            assert_eq!(status, StatusCode::OK, "{body}");
            let models = body["fetched"][0]["models"].as_array().unwrap();
            assert_eq!(models.len(), 1);
            assert_eq!(models[0]["reference"]["model"], "recovered-model");
            assert_eq!(models[0]["capabilities"]["max_context_tokens"], 8192);
        }
    }

    #[tokio::test]
    async fn named_model_discovery_retries_a_recovered_network_failure() {
        let _startup = SERVER_STARTUP.lock().await;
        let temp = tempfile::tempdir().unwrap();
        let fixture = temp.path();
        let data = fixture.join("data");
        fs::create_dir_all(&data).unwrap();
        let upstream = MockServer::start().await;
        let recovered = Arc::new(AtomicBool::new(false));
        let upstream_recovered = Arc::clone(&recovered);
        Mock::given(method("GET"))
            .and(path("/models"))
            .respond_with(move |_: &Request| {
                if upstream_recovered.load(Ordering::Relaxed) {
                    ResponseTemplate::new(200)
                        .set_body_json(json!({"data":[{"id":"recovered-model"}]}))
                } else {
                    ResponseTemplate::new(200)
                        .set_body_json(json!({"data":[]}))
                        .set_delay(Duration::from_secs(3))
                }
            })
            .mount(&upstream)
            .await;
        fs::write(
            data.join("config.json"),
            serde_json::to_vec(&json!({
                "headless_auth":true,
                "features":{"provider_model_ref":true},
                "default_provider_instance":"retry-catalog",
                "defaults":{"chat":{"provider":"retry-catalog","model":"chat"}},
                "provider_instances":{
                    "retry-catalog":{
                        "provider_type":"openai","enabled":true,
                        "api_key":"fixture-key-not-a-real-credential",
                        "base_url":upstream.uri(),"model":"chat","runtime_models":["chat"]
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();

        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let (command, base) = command_with_bind(fixture, "127.0.0.1");
        let mut host = ready(command, &client, &base, fixture).await;
        let url = format!("{base}/api/v1/bamboo/provider-catalog/fetch-models");
        let fetch = |body: Value| {
            let request = client.post(&url).json(&body);
            async move {
                let response = request.send().await.unwrap();
                (response.status(), response.json::<Value>().await.unwrap())
            }
        };
        let named = || json!({"provider":"retry-catalog"});
        let first = fetch(named()).await;
        recovered.store(true, Ordering::Relaxed);
        let bulk = fetch(json!({})).await;
        let before_retry = upstream.received_requests().await.unwrap().len();
        let retry = fetch(named()).await;
        let cached = fetch(named()).await;
        let after_retry = upstream.received_requests().await.unwrap().len();
        host.kill().await.unwrap();

        assert_eq!(first.0, StatusCode::BAD_REQUEST, "{first:?}");
        assert_eq!(first.1["error"]["code"], "model_discovery_network");
        assert_eq!(bulk.0, StatusCode::OK, "{bulk:?}");
        assert_eq!(
            bulk.1["fetched"][0]["error_code"],
            "model_discovery_network"
        );
        assert_eq!(
            (retry.0, before_retry, after_retry),
            (StatusCode::OK, 1, 2),
            "{retry:?}"
        );
        assert_eq!(retry.1["fetched"][0]["provider"], "retry-catalog");
        assert_eq!(
            retry.1["fetched"][0]["models"][0]["reference"]["model"],
            "recovered-model"
        );
        assert_eq!(cached, retry);
    }

    async fn verify(client: &Client, base: &str, password: &str) -> Response {
        client
            .post(format!("{base}/api/v1/bamboo/access/verify"))
            .header(header::ORIGIN, base)
            .json(&json!({"password": password}))
            .send()
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn startup_password_protects_local_clients_and_preserves_settings_changes() {
        let _startup = SERVER_STARTUP.lock().await;
        let temp = tempfile::tempdir().unwrap();
        let fixture = temp.path();
        let password = uuid::Uuid::new_v4().to_string();
        let updated_password = uuid::Uuid::new_v4().to_string();
        let password_file = fixture.join("initial password.txt");
        fs::write(&password_file, format!("\u{feff}{password}\r\n")).unwrap();
        let web = fixture.join("web");
        fs::create_dir_all(web.join("assets")).unwrap();
        fs::write(web.join("index.html"), "frontend-fixture").unwrap();
        fs::write(web.join("assets/app-fixture.js"), "/* asset */").unwrap();
        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        let (mut process, base) = command(fixture);
        process
            .arg("--password-file")
            .arg(&password_file)
            .arg("--static-dir")
            .arg(&web);
        let mut process = ready(process, &client, &base, fixture).await;
        assert_eq!(
            client
                .get(&base)
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap(),
            "frontend-fixture"
        );
        let assets =
            join_all((0..32).map(|_| client.get(format!("{base}/assets/app-fixture.js")).send()))
                .await;
        assert!(assets
            .into_iter()
            .all(|result| result.unwrap().status() == StatusCode::OK));

        let access = client
            .get(format!("{base}/api/v1/bamboo/access/status"))
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        assert_eq!(access["password_enabled"], true);
        assert_eq!(access["requires_password"], true);
        assert_eq!(access["local_bypass"], false);
        let sessions = format!("{base}/api/v1/sessions");
        assert_eq!(
            client.get(&sessions).send().await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            verify(&client, &base, "wrong-password").await.status(),
            StatusCode::UNAUTHORIZED
        );
        let login = verify(&client, &base, &password).await;
        assert_eq!(login.status(), StatusCode::OK);
        let cookie = login.headers()[header::SET_COOKIE]
            .to_str()
            .unwrap()
            .split(';')
            .next()
            .unwrap();
        assert_eq!(
            client
                .get(&sessions)
                .header(header::COOKIE, cookie)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );

        let stream_url = format!("ws://{}/v2/stream", base.trim_start_matches("http://"));
        let (mut unauthenticated, _) = tokio_tungstenite::connect_async(&stream_url).await.unwrap();
        unauthenticated
            .send(Message::Text(r#"{"type":"ping"}"#.into()))
            .await
            .unwrap();
        time::timeout(Duration::from_secs(3), async {
            while let Some(Ok(frame)) = unauthenticated.next().await {
                assert!(!frame.is_text(), "unauthenticated stream emitted data");
                if frame.is_close() {
                    break;
                }
            }
        })
        .await
        .expect("unauthenticated stream must close");
        let mut stream_request = stream_url.into_client_request().unwrap();
        stream_request
            .headers_mut()
            .insert("cookie", cookie.parse().unwrap());
        let (mut stream, _) = tokio_tungstenite::connect_async(stream_request)
            .await
            .unwrap();
        stream
            .send(Message::Text(r#"{"type":"ping"}"#.into()))
            .await
            .unwrap();
        time::timeout(Duration::from_secs(3), async {
            while let Some(frame) = stream.next().await {
                if let Message::Text(text) = frame.unwrap() {
                    let message: Value = serde_json::from_str(&text).unwrap();
                    if message["type"] == "pong" {
                        return;
                    }
                }
            }
            panic!("authenticated stream ended before pong");
        })
        .await
        .expect("authenticated stream must answer ping");
        drop(stream);

        let change_url = format!("{base}/api/v1/bamboo/access/password");
        let revision = &access["revision"];
        for (url, payload) in [
            (
                change_url.clone(),
                json!({"expected_revision": revision, "action": "clear", "current_password": password}),
            ),
            (
                format!("{base}/api/v1/bamboo/config/sections/access-control/reset"),
                json!({"expected_revision": revision}),
            ),
        ] {
            assert_eq!(
                client
                    .post(url)
                    .header(header::COOKIE, cookie)
                    .json(&payload)
                    .send()
                    .await
                    .unwrap()
                    .status(),
                StatusCode::BAD_REQUEST
            );
        }
        assert_eq!(
            client
                .post(change_url)
                .header(header::COOKIE, cookie)
                .json(&json!({
                    "expected_revision": revision,
                    "current_password": password,
                    "new_password": updated_password
                }))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        process.kill().await.unwrap();

        let (mut restart, base) = command(fixture);
        restart
            .arg("--password-file")
            .arg(&password_file)
            .arg("--static-dir")
            .arg(&web);
        let mut process = ready(restart, &client, &base, fixture).await;
        assert_eq!(
            client
                .get(format!("{base}/api/v1/sessions"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            verify(&client, &base, &password).await.status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            verify(&client, &base, &updated_password).await.status(),
            StatusCode::OK
        );
        process.kill().await.unwrap();
    }

    #[tokio::test]
    async fn explicit_cli_password_can_initialize_and_replace_the_saved_password() {
        let _startup = SERVER_STARTUP.lock().await;
        let temp = tempfile::tempdir().unwrap();
        let fixture = temp.path();
        let initial_password = uuid::Uuid::new_v4().to_string();
        let replacement = uuid::Uuid::new_v4().to_string();
        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap();

        for password in [&initial_password, &replacement] {
            let (mut process, base) = command(fixture);
            process.arg("--password").arg(password);
            let mut process = ready(process, &client, &base, fixture).await;
            assert_eq!(
                client
                    .get(format!("{base}/api/v1/sessions"))
                    .send()
                    .await
                    .unwrap()
                    .status(),
                StatusCode::UNAUTHORIZED
            );
            if password == &replacement {
                assert_eq!(
                    verify(&client, &base, &initial_password).await.status(),
                    StatusCode::UNAUTHORIZED
                );
            }
            assert_eq!(
                verify(&client, &base, password).await.status(),
                StatusCode::OK
            );
            process.kill().await.unwrap();

            let log = fs::read_to_string(fixture.join("bamboo-test.log")).unwrap();
            assert!(!log.contains(password), "server logged the password");
        }
    }

    #[tokio::test]
    async fn required_password_without_a_valid_seed_exits_before_serving() {
        let _startup = SERVER_STARTUP.lock().await;
        let temp = tempfile::tempdir().unwrap();
        let password_file = temp.path().join("empty-password");
        fs::write(&password_file, " \r\n").unwrap();
        for (seed, diagnostic) in [
            (None, "must be initialized"),
            (Some(password_file.as_path()), "at least four characters"),
        ] {
            let (mut process, _) = command(temp.path());
            process.arg("--require-password");
            if let Some(seed) = seed {
                process.arg("--password-file").arg(seed);
            }
            let result = time::timeout(Duration::from_secs(30), process.output())
                .await
                .expect("missing startup password must not leave a listener running")
                .unwrap();
            let stderr = String::from_utf8_lossy(&result.stderr);
            assert!(!result.status.success(), "{stderr}");
            assert!(stderr.contains(diagnostic), "{stderr}");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cancelling_the_password_prompt_restores_terminal_echo() {
        use std::io::{Read, Write};
        use std::mem::MaybeUninit;
        use std::os::fd::{AsRawFd, FromRawFd};
        use tokio::io::{unix::AsyncFd, Interest};

        fn terminal_mode(terminal: &fs::File) -> libc::tcflag_t {
            let mut settings = MaybeUninit::<libc::termios>::uninit();
            // SAFETY: The owned PTY descriptor and writable output location are valid.
            unsafe {
                assert_eq!(
                    libc::tcgetattr(terminal.as_raw_fd(), settings.as_mut_ptr()),
                    0
                );
                settings.assume_init().c_lflag
            }
        }

        let _startup = SERVER_STARTUP.lock().await;
        let temp = tempfile::tempdir().unwrap();
        let (master, terminal) = unsafe {
            let mut master = -1;
            let mut terminal = -1;
            // SAFETY: openpty writes the two owned descriptors on success.
            assert_eq!(
                libc::openpty(
                    &mut master,
                    &mut terminal,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                ),
                0
            );
            let master = fs::File::from_raw_fd(master);
            let terminal = fs::File::from_raw_fd(terminal);
            assert_eq!(
                libc::fcntl(master.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK),
                0
            );
            // SAFETY: The file owns the descriptor for the full registration.
            (AsyncFd::register(master).unwrap(), terminal)
        };
        let original_mode = terminal_mode(&terminal);
        let (mut command, _) = command(temp.path());
        let mut child = command
            .stdin(terminal.try_clone().unwrap())
            .stderr(terminal.try_clone().unwrap())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();

        time::timeout(Duration::from_secs(45), async {
            let mut seen = Vec::new();
            let mut buffer = [0; 1024];
            let prompt = b"Set Bamboo access password: ";
            while !seen.windows(prompt.len()).any(|part| part == prompt) {
                let count = master
                    .async_io(Interest::READABLE, |mut pty| pty.read(&mut buffer))
                    .await
                    .unwrap();
                assert!(count > 0);
                seen.extend_from_slice(&buffer[..count]);
            }
            assert_eq!(terminal_mode(&terminal) & libc::ECHO, 0);
            assert_eq!(
                master
                    .async_io(Interest::WRITABLE, |mut pty| pty.write(b"\x03"))
                    .await
                    .unwrap(),
                1
            );
            assert!(!child.wait().await.unwrap().success());
        })
        .await
        .expect("password prompt must exit after Ctrl+C");
        assert_eq!(terminal_mode(&terminal), original_mode);
    }

    // Only constructed from our fixture launcher's startup receipt, never
    // from a configured port or a machine-wide process lookup.
    struct BackgroundFixture(u32);

    impl BackgroundFixture {
        fn from_stdout(stdout: &str) -> Option<Self> {
            let pid = stdout.lines().find_map(|line| {
                line.strip_prefix("Bamboo is running in the background (PID ")
                    .and_then(|pid| pid.strip_suffix(")."))
            })?;
            let pid: u32 = pid.parse().ok()?;
            (pid > 1).then_some(Self(pid))
        }
    }

    impl Drop for BackgroundFixture {
        fn drop(&mut self) {
            #[cfg(unix)]
            unsafe {
                libc::kill(self.0 as libc::pid_t, libc::SIGKILL);
            }
            #[cfg(windows)]
            unsafe {
                use windows_sys::Win32::{
                    Foundation::CloseHandle,
                    System::Threading::{
                        OpenProcess, TerminateProcess, WaitForSingleObject, PROCESS_SYNCHRONIZE,
                        PROCESS_TERMINATE,
                    },
                };

                let handle = OpenProcess(PROCESS_TERMINATE | PROCESS_SYNCHRONIZE, 0, self.0);
                if !handle.is_null() {
                    TerminateProcess(handle, 1);
                    WaitForSingleObject(handle, 5_000);
                    CloseHandle(handle);
                }
            }
        }
    }

    async fn background_output(mut command: Command) -> std::process::Output {
        time::timeout(Duration::from_secs(75), command.output())
            .await
            .expect("background launcher should return")
            .unwrap()
    }

    #[tokio::test]
    async fn background_lan_is_ready_after_the_launcher_exits_and_requires_the_password() {
        let _startup = SERVER_STARTUP.lock().await;
        let temp = tempfile::Builder::new()
            .prefix("bamboo background test ")
            .tempdir()
            .unwrap();
        let password = uuid::Uuid::new_v4().to_string();
        let mut command = serve_command(temp.path());
        command
            .args([
                "--background",
                "--bind",
                "0.0.0.0",
                "--port",
                "0",
                "--password",
            ])
            .arg(&password);
        let output = background_output(command).await;
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        let server = BackgroundFixture::from_stdout(&stdout);
        assert!(output.status.success(), "{stderr}\n{stdout}");
        let _server = server.expect("launcher must report the detached process");
        assert!(!stdout.contains(&password));
        assert!(!stderr.contains(&password));
        assert!(temp
            .path()
            .join("data/logs/background-stderr.log")
            .is_file());

        let port = stdout
            .lines()
            .find_map(|line| line.strip_prefix("Listening on http://0.0.0.0:"))
            .expect("launcher must report the dynamic IPv4 address");
        let base = format!("http://127.0.0.1:{port}");
        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        assert_eq!(
            client
                .get(format!("{base}/api/v1/sessions"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            verify(&client, &base, &password).await.status(),
            StatusCode::OK
        );

        #[cfg(unix)]
        {
            let pid = _server.0;
            // SAFETY: getsid only queries the PID reported by our own launcher.
            assert_eq!(
                unsafe { libc::getsid(pid as libc::pid_t) },
                pid as libc::pid_t
            );
            let argv = Command::new("/bin/ps")
                .args(["-p", &pid.to_string(), "-o", "args="])
                .output()
                .await
                .unwrap();
            assert!(argv.status.success());
            let argv = String::from_utf8_lossy(&argv.stdout);
            assert!(argv.contains("--background-ready-file"));
            assert!(
                !argv.contains(&password),
                "password reached the server process command line"
            );
        }
    }

    #[tokio::test]
    async fn background_lan_without_an_access_password_fails() {
        let _startup = SERVER_STARTUP.lock().await;
        let temp = tempfile::tempdir().unwrap();
        let mut command = serve_command(temp.path());
        command.args(["--background", "--bind", "0.0.0.0", "--port", "0"]);
        let output = background_output(command).await;
        let _server = BackgroundFixture::from_stdout(&String::from_utf8_lossy(&output.stdout));
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("background-stderr.log"), "{stderr}");
        let log = fs::read_to_string(temp.path().join("data/logs/background-stderr.log")).unwrap();
        assert!(log.contains("must be initialized"), "{log}");
    }

    #[tokio::test]
    async fn occupied_port_rejects_background_start_without_replacing_the_password() {
        let _startup = SERVER_STARTUP.lock().await;
        let temp = tempfile::tempdir().unwrap();
        let fixture = temp.path();
        let password = uuid::Uuid::new_v4().to_string();
        let replacement = uuid::Uuid::new_v4().to_string();
        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let (mut process, base) = command_with_bind(fixture, "127.0.0.1");
        process.arg("--password").arg(&password);
        let mut process = ready(process, &client, &base, fixture).await;

        let mut blocked = serve_command(fixture);
        blocked
            .args(["--background", "--bind", "127.0.0.1", "--port"])
            .arg(base.rsplit_once(':').unwrap().1)
            .arg("--password")
            .arg(&replacement);
        let output = background_output(blocked).await;
        let _server = BackgroundFixture::from_stdout(&String::from_utf8_lossy(&output.stdout));
        assert!(!output.status.success());
        let log = fs::read_to_string(temp.path().join("data/logs/background-stderr.log")).unwrap();
        assert!(log.contains("Failed to bind listener"), "{log}");
        assert_eq!(
            verify(&client, &base, &password).await.status(),
            StatusCode::OK
        );
        process.kill().await.unwrap();

        let (process, base) = command(fixture);
        let mut process = ready(process, &client, &base, fixture).await;
        assert_eq!(
            verify(&client, &base, &password).await.status(),
            StatusCode::OK
        );
        assert_eq!(
            verify(&client, &base, &replacement).await.status(),
            StatusCode::UNAUTHORIZED
        );
        process.kill().await.unwrap();
    }
}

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
    fn test_bamboo_config_custom_port() {
        let mut config = Config::default();
        config.server.port = 9090;
        config.server.bind = "127.0.0.1".to_string();

        assert_eq!(config.server.port, 9090);
        assert_eq!(config.server.bind, "127.0.0.1");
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
    use std::time::Duration;

    use futures::{future::join_all, SinkExt, StreamExt};
    use reqwest::{header, Client, Response, StatusCode};
    use serde_json::{json, Value};
    use tokio::{process::Command, time};
    use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Message};

    fn command(fixture: &Path) -> (Command, String) {
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let mut command = Command::new(env!("CARGO_BIN_EXE_bamboo"));
        command
            .env_clear()
            .current_dir(fixture)
            .env("HOME", fixture)
            .env("USERPROFILE", fixture)
            .env("BAMBOO_JIANDU_DATA_DIR", fixture.join("jiandu"))
            .env("BAMBOO_WS_AUTH_DEADLINE_MS", "300")
            .args(["serve", "--bind", "0.0.0.0", "--workers", "1", "--port"])
            .arg(port.to_string())
            .arg("--data-dir")
            .arg(fixture.join("data"))
            .stdin(Stdio::null())
            .kill_on_drop(true);
        #[cfg(windows)]
        if let Some(system_root) = std::env::var_os("SystemRoot") {
            command.env("SystemRoot", system_root);
        }
        (command, format!("http://127.0.0.1:{port}"))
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
}

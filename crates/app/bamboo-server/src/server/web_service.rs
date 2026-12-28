use std::path::PathBuf;

use actix_web::{web, App};
use tokio::sync::oneshot;
use tracing::{error, info};

use super::entrypoints::{canonicalize_static_dir, static_files};
use super::h1::build_h1_server;
use super::listeners::{build_resolved_listeners, DEFAULT_WORKER_COUNT};
use super::tls::build_rustls_config;
use crate::app_state::AppState;
use crate::config::{
    build_cors, build_rate_limiter, build_security_headers, configure_body_limits,
    is_loopback_bind, require_limiter_for_nonloopback, wrap_governor_and_cors,
};
use crate::routes::configure_routes;
use bamboo_config::TlsConfig;

/// Manageable web service with start/stop lifecycle
///
/// Use this when you need to programmatically control the server lifecycle,
/// such as in tests or embedded scenarios.
pub struct WebService {
    shutdown_tx: Option<oneshot::Sender<()>>,
    server_handle: Option<tokio::task::JoinHandle<()>>,
    /// Handle to the running server's [`AppState`], retained so [`WebService::stop`]
    /// /[`Drop`] can gracefully stop AppState-owned background tasks (the #47
    /// MCP-proxy reconnect supervisor) instead of leaking them until process exit.
    /// #119.
    app_state: Option<web::Data<AppState>>,
    /// Bamboo home directory containing all application data (config, sessions, skills, etc.)
    bamboo_home_dir: PathBuf,
    port: u16,
}

impl WebService {
    /// Create a new WebService instance
    ///
    /// # Arguments
    /// * `bamboo_home_dir` - Bamboo home directory (e.g., `${HOME}/.bamboo` or custom path)
    pub fn new(bamboo_home_dir: PathBuf) -> Self {
        Self {
            shutdown_tx: None,
            server_handle: None,
            app_state: None,
            bamboo_home_dir,
            port: 3456, // Default port
        }
    }

    /// Start the web service on the specified port using the default localhost bind.
    pub async fn start(&mut self, port: u16) -> Result<(), String> {
        self.start_with_bind(port, "127.0.0.1").await
    }

    /// Start the web service on the specified port and bind address.
    pub async fn start_with_bind(&mut self, port: u16, bind: &str) -> Result<(), String> {
        self.start_with_bind_tls(port, bind, None).await
    }

    /// Start the web service, terminating TLS itself when `tls` is `Some` (#181).
    ///
    /// `None` keeps the plaintext HTTP/1.1 path unchanged (desktop loopback).
    pub async fn start_with_bind_tls(
        &mut self,
        port: u16,
        bind: &str,
        tls: Option<&TlsConfig>,
    ) -> Result<(), String> {
        self.start_server(port, bind, None, tls).await
    }

    /// Start the web service on the specified port and bind address, serving static files
    /// alongside the API routes.
    pub async fn start_with_bind_and_static(
        &mut self,
        port: u16,
        bind: &str,
        static_dir: PathBuf,
    ) -> Result<(), String> {
        self.start_with_bind_and_static_tls(port, bind, static_dir, None)
            .await
    }

    /// Like [`WebService::start_with_bind_and_static`], terminating TLS itself
    /// when `tls` is `Some` (#181). `None` keeps the plaintext HTTP/1.1 path unchanged.
    pub async fn start_with_bind_and_static_tls(
        &mut self,
        port: u16,
        bind: &str,
        static_dir: PathBuf,
        tls: Option<&TlsConfig>,
    ) -> Result<(), String> {
        self.start_server(port, bind, Some(static_dir), tls).await
    }

    async fn start_server(
        &mut self,
        port: u16,
        bind: &str,
        static_dir: Option<PathBuf>,
        tls: Option<&TlsConfig>,
    ) -> Result<(), String> {
        let mode = if static_dir.is_some() {
            " with static frontend"
        } else {
            ""
        };
        info!("Starting web service{mode}...");
        if self.is_running() {
            return Err("Web service is already running".to_string());
        }

        let apply_rate_limit = static_dir.is_some() && !is_loopback_bind(bind);
        require_limiter_for_nonloopback(bind, apply_rate_limit)?;
        self.port = port;
        let static_dir = static_dir
            .as_deref()
            .map(canonicalize_static_dir)
            .transpose()?;

        let app_state = AppState::new(self.bamboo_home_dir.clone())
            .await
            .map_err(|e| format!("Failed to initialize app state: {e}"))?
            .into_http_data();
        let state = self.app_state.insert(app_state.clone());
        let base_app = move || {
            App::new()
                .configure(configure_body_limits)
                .app_data(app_state.clone())
        };

        let frontend = static_dir.map(|dir| (dir, build_rate_limiter()));
        let bind_addr = bind.to_owned();
        let rustls_config = tls.map(build_rustls_config).transpose()?;
        let listeners = build_resolved_listeners(bind, port)?;
        let server = if let Some((dir, rate_limiter)) = frontend {
            let factory = move || {
                wrap_governor_and_cors(
                    base_app(),
                    &rate_limiter,
                    apply_rate_limit,
                    &bind_addr,
                    port,
                )
                .wrap(build_security_headers())
                .wrap(actix_web::middleware::from_fn(
                    crate::config::add_asset_cache_headers,
                ))
                .configure(configure_routes)
                .service(static_files(&dir))
            };
            build_h1_server(
                factory,
                listeners,
                DEFAULT_WORKER_COUNT,
                rustls_config,
                Some(state.proactive_shutdown.clone()),
            )
        } else {
            let factory = move || {
                base_app()
                    .wrap(build_cors(&bind_addr, port))
                    .configure(configure_routes)
            };
            build_h1_server(
                factory,
                listeners,
                DEFAULT_WORKER_COUNT,
                rustls_config,
                Some(state.proactive_shutdown.clone()),
            )
        }
        .map_err(|e| format!("Failed to build HTTP/1.1 server: {e}"))?;

        crate::handlers::agent::plugin::start_official_plugins(state).await;
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let shutdown = state.proactive_shutdown.clone();
        let server_handle = tokio::spawn(async move {
            tokio::select! {
                result = server => {
                    if let Err(e) = result {
                        error!("Server error: {}", e);
                    }
                }
                _ = shutdown_rx => {
                    info!("Web service shutdown signal received");
                }
            }
            shutdown.cancel();
        });

        self.shutdown_tx = Some(shutdown_tx);
        self.server_handle = Some(server_handle);

        let scheme = if tls.is_some() { "https" } else { "http" };
        info!("Web service{mode} started successfully on {scheme}://{bind}:{port}");
        Ok(())
    }

    /// Stop the web service
    pub async fn stop(&mut self) -> Result<(), String> {
        if let Some(shutdown_tx) = self.shutdown_tx.take() {
            if let Some(state) = &self.app_state {
                state.proactive_shutdown.cancel();
            }
            if shutdown_tx.send(()).is_err() {
                error!("Failed to send shutdown signal");
                return Err("Error sending shutdown signal".to_string());
            }

            if let Some(handle) = self.server_handle.take() {
                if let Err(e) = handle.await {
                    error!("Error waiting for server shutdown: {}", e);
                    return Err(format!("Error waiting for server shutdown: {}", e));
                }
            }

            // Gracefully stop AppState-owned background tasks — the #47 MCP-proxy
            // reconnect supervisor (via its cancellation token) and the MCP servers.
            // Without this the token was wired but never cancelled, so the
            // supervisor only died at process exit. #119.
            if let Some(state) = self.app_state.take() {
                state.shutdown().await;
            }

            info!("Web service stopped successfully");
        }

        Ok(())
    }

    /// Check if the web service is currently running
    pub fn is_running(&self) -> bool {
        self.server_handle.is_some()
    }

    /// Get the port the web service is running on
    pub fn port(&self) -> u16 {
        self.port
    }
}

impl Drop for WebService {
    fn drop(&mut self) {
        if let Some(shutdown_tx) = self.shutdown_tx.take() {
            let _ = shutdown_tx.send(());
        }
        // Drop can't run the async shutdown(), but cancelling the MCP-proxy
        // supervisor's token is synchronous — so a WebService dropped without an
        // explicit stop() still tears down the reconnect loop. (The async MCP
        // server cleanup is left to process exit on this fallback path.) #119.
        if let Some(state) = self.app_state.take() {
            state.mcp_proxy_shutdown.cancel();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[actix_web::test]
    async fn shared_factory_raises_json_body_limit() {
        use actix_web::{http::StatusCode, test, HttpResponse};

        async fn echo(_body: web::Json<serde_json::Value>) -> HttpResponse {
            HttpResponse::Ok().finish()
        }

        // ~3MB JSON body: over actix's ~2MB default, under the 25MB shared limit.
        let big = "x".repeat(3 * 1024 * 1024);
        let payload = serde_json::json!({ "data": big });

        // Via the shared factory (what every serve path now funnels through).
        let app = test::init_service(
            App::new()
                .configure(configure_body_limits)
                .route("/echo", web::post().to(echo)),
        )
        .await;
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/echo")
                .set_json(&payload)
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "shared factory must accept a >2MB JSON body (#252)"
        );

        // Control: a plain `App` (actix's ~2MB default) rejects the same body.
        let app_default = test::init_service(App::new().route("/echo", web::post().to(echo))).await;
        let resp_default = test::call_service(
            &app_default,
            test::TestRequest::post()
                .uri("/echo")
                .set_json(&payload)
                .to_request(),
        )
        .await;
        assert_eq!(
            resp_default.status(),
            StatusCode::PAYLOAD_TOO_LARGE,
            "actix's default JSON limit must reject a >2MB body"
        );
    }

    /// #169 part 3: the no-limiter `start_with_bind` path must REFUSE a
    /// non-loopback bind (which would run unthrottled on a routable interface),
    /// while still accepting a loopback bind. Without the guard, this call would
    /// happily start an unthrottled network server (returning `Ok`), so the
    /// `is_err()` assertion fails without the fix.
    #[tokio::test]
    async fn start_with_bind_rejects_nonloopback_without_limiter() {
        let home = tempfile::TempDir::new().expect("tempdir");
        let mut service = WebService::new(home.path().to_path_buf());

        // Port 0 → OS-assigned ephemeral port, so a false "Ok" would actually bind.
        let err = service
            .start_with_bind(0, "0.0.0.0")
            .await
            .expect_err("non-loopback bind without a limiter must be rejected (#169 part 3)");
        assert!(
            err.contains("without a rate limiter"),
            "rejection must explain the missing limiter, got: {err}"
        );
        assert!(
            !service.is_running(),
            "the guard must reject BEFORE the server starts"
        );

        // Sanity: loopback is still accepted (desktop behavior preserved).
        service
            .start_with_bind(0, "127.0.0.1")
            .await
            .expect("loopback bind must still start without a limiter");
        service.stop().await.expect("web service stops");
    }

    #[tokio::test]
    async fn static_start_checks_the_directory_before_starting_and_allows_retry() {
        let home = tempfile::tempdir().unwrap();
        let mut service = WebService::new(home.path().into());
        let root = home.path().join("frontend");
        let bind = "127.0.0.1";

        let error = service
            .start_with_bind_and_static(1234, bind, root.clone())
            .await
            .unwrap_err();
        assert!(error.starts_with("Static directory not found:"));
        assert_eq!(service.port(), 1234);
        assert!(!service.is_running());

        std::fs::write(&root, b"file").unwrap();
        let error = service
            .start_with_bind_and_static(4321, bind, root.clone())
            .await
            .unwrap_err();
        assert_eq!(
            error,
            format!(
                "Static path is not a directory: {}",
                root.canonicalize().unwrap().display()
            )
        );
        assert!(!service.is_running());

        let assets = tempfile::tempdir().unwrap();
        service
            .start_with_bind_and_static(0, bind, assets.path().into())
            .await
            .unwrap();
        assert!(service.is_running());
        assert_eq!(
            service
                .start_with_bind_and_static(1234, bind, root)
                .await
                .unwrap_err(),
            "Web service is already running"
        );
        assert_eq!(service.port(), 0);
        service.stop().await.unwrap();
        assert!(!service.is_running());
    }

    /// #119 e2e: WebService::stop() must cancel the AppState-owned MCP-proxy
    /// reconnect supervisor's token, so it terminates on server stop rather than
    /// leaking until process exit.
    #[tokio::test]
    async fn stop_cancels_mcp_proxy_supervisor_token() {
        let home = tempfile::TempDir::new().expect("tempdir");
        let mut service = WebService::new(home.path().to_path_buf());
        // Port 0 -> OS-assigned ephemeral port (no conflict).
        service
            .start_with_bind(0, "127.0.0.1")
            .await
            .expect("web service starts");

        // Capture the supervisor's cancellation token while the service runs.
        let token = service
            .app_state
            .as_ref()
            .expect("app_state retained after start")
            .mcp_proxy_shutdown
            .clone();
        assert!(
            !token.is_cancelled(),
            "supervisor token is live while the service runs"
        );

        service.stop().await.expect("web service stops");

        assert!(
            token.is_cancelled(),
            "stop() must cancel the MCP-proxy supervisor token so it terminates"
        );
    }
}

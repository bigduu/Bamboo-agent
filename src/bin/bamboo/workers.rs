//! Dedicated workers own their transport and exit conventions.
use super::*;

fn print_worker_capabilities() {
    let report = bamboo_subagent::WorkerCapabilityReport::current();
    println!(
        "{}",
        serde_json::to_string(&report).expect("worker capability report must serialize")
    );
}

pub(super) async fn worker(print_capabilities: bool) {
    if print_capabilities {
        return print_worker_capabilities();
    }
    let result = bamboo_agent::subagent_worker::run().await;
    if let Err(e) = &result {
        eprintln!("subagent-worker failed: {e}");
    }
    if let SubagentWorkerProcessAction::HardExit(code) = subagent_worker_process_action(&result) {
        std::process::exit(code);
    }
}

fn broker_token(token: Option<String>, command: &str, telemetry: &mut TelemetryGuard) -> String {
    token
        .or_else(|| std::env::var("BAMBOO_BROKER_TOKEN").ok())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| {
            eprintln!(
                "{command}: a Bearer token is required (pass --token or set BAMBOO_BROKER_TOKEN)"
            );
            exit_after_telemetry(telemetry, 1);
        })
}

pub(super) async fn broker(command: BrokerCommands, telemetry: &mut TelemetryGuard) {
    let BrokerCommands::Serve {
        bind,
        token,
        root,
        peer_policy_stdin,
        cert,
        key,
        max_connections,
        messages_per_second,
        message_burst,
        max_pending_per_mailbox,
    } = command;
    let peer_policy = if peer_policy_stdin {
        use std::io::Read;
        let mut bytes = Vec::new();
        let parsed = std::io::stdin()
            .lock()
            .take(bamboo_broker::MAX_PEER_POLICY_BYTES as u64 + 1)
            .read_to_end(&mut bytes)
            .ok()
            .and_then(|_| bamboo_broker::PeerPolicy::from_json(&bytes).ok());
        let Some(policy) = parsed else {
            eprintln!("broker: invalid scoped peer policy");
            exit_after_telemetry(telemetry, 2);
        };
        let Ok(address) = bind.parse::<std::net::SocketAddr>() else {
            eprintln!("broker: scoped mode requires a numeric bind address");
            exit_after_telemetry(telemetry, 2);
        };
        if !address.ip().is_loopback() && cert.is_none() {
            eprintln!("broker: scoped non-loopback listener requires TLS");
            exit_after_telemetry(telemetry, 2);
        }
        Some(policy)
    } else {
        None
    };
    let token = if peer_policy.is_some() {
        String::new()
    } else {
        broker_token(token, "broker", telemetry)
    };
    let root = root.unwrap_or_else(|| bamboo_config::paths::resolve_bamboo_dir().join("broker"));
    let listener = match tokio::net::TcpListener::bind(&bind).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("broker: failed to bind {bind}: {e}");
            exit_after_telemetry(telemetry, 1);
        }
    };
    let addr = listener
        .local_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| bind.clone());
    // #48: `--cert`/`--key` (clap `requires` enforces both-or-neither)
    // switch the listener to `wss://`. `is_tls` only for the log line
    // below — the boolean itself never gates anything security-relevant.
    let is_tls = cert.is_some();
    // Launchers read the bound address from the original CLI tracing target.
    tracing::info!(
        target: "bamboo",
        %addr,
        root = %root.display(),
        tls = is_tls,
        max_connections,
        messages_per_second,
        message_burst,
        max_pending_per_mailbox,
        "bamboo broker serving"
    );
    let core = std::sync::Arc::new(
        (if peer_policy.is_some() {
            bamboo_broker::BrokerCore::new_scoped(root)
        } else {
            bamboo_broker::BrokerCore::new(root)
        })
        .with_max_pending_per_mailbox(max_pending_per_mailbox),
    );
    // Reclaim empty, unsubscribed mailbox dirs every 5 minutes.
    let _gc = core
        .clone()
        .spawn_mailbox_gc(std::time::Duration::from_secs(300));
    let limits = bamboo_broker::BrokerLimits {
        max_connections,
        // `parse_nonzero_u32` (the clap `value_parser` on both flags)
        // already rejected `0` at CLI-parse time, so these are
        // infallible here — no silent fallback needed.
        messages_per_second: std::num::NonZeroU32::new(messages_per_second)
            .expect("clap value_parser rejects 0"),
        message_burst: std::num::NonZeroU32::new(message_burst)
            .expect("clap value_parser rejects 0"),
    };
    let mut server = match peer_policy {
        Some(policy) => bamboo_broker::BrokerServer::with_peer_policy(core, policy, limits),
        None => bamboo_broker::BrokerServer::with_limits(core, token, limits),
    };
    // Fail-fast (#48): a bad/missing cert or key must abort startup, never
    // silently downgrade to plaintext.
    if let (Some(cert), Some(key)) = (&cert, &key) {
        server = match server.with_tls(cert, key) {
            Ok(s) => s,
            Err(e) => {
                if peer_policy_stdin {
                    eprintln!("broker: invalid scoped TLS configuration");
                } else {
                    eprintln!("broker: failed to load TLS cert/key: {e}");
                }
                exit_after_telemetry(telemetry, 1);
            }
        };
    }
    let server = std::sync::Arc::new(server);
    if let Err(e) = server.serve(listener).await {
        eprintln!("broker server failed: {e}");
        exit_after_telemetry(telemetry, 1);
    }
}

// A scoped pairing grant travels only over the supervisor pipe. Closing
// the pipe also retires the executor if its local Host exits unexpectedly.
fn paired_token(telemetry: &mut TelemetryGuard) -> String {
    use std::io::{BufRead, Read};
    let mut line = String::new();
    if std::io::stdin()
        .lock()
        .take(66)
        .read_line(&mut line)
        .is_err()
        || line.len() != 65
        || !line.ends_with('\n')
        || !line[..64].bytes().all(|b| b.is_ascii_hexdigit())
    {
        eprintln!("paired worker bootstrap failed");
        exit_after_telemetry(telemetry, 1);
    }
    std::thread::spawn(|| {
        let _ = std::io::stdin().read(&mut [0u8]);
        std::process::exit(0);
    });
    line.truncate(64);
    line
}

pub(super) async fn broker_agent(command: BrokerAgentCommands, telemetry: &mut TelemetryGuard) {
    let BrokerAgentCommands::Serve {
        broker,
        token,
        id,
        role,
        model,
        workspace,
        echo,
        mcp_proxy,
        spec_stdin,
        scoped_worker,
        paired_mode,
        print_capabilities,
        spec_file,
        tls_ca_cert,
    } = command;
    if print_capabilities {
        if !spec_stdin || spec_file.is_some() {
            eprintln!(
                "broker-agent capability probe requires --spec-stdin and forbids --spec-file"
            );
            exit_after_telemetry(telemetry, 2);
        }

        return print_worker_capabilities();
    }
    let paired_mode = paired_mode
        .as_deref()
        .and_then(bamboo_domain::PermissionMode::from_audit_str);
    let token = if paired_mode.is_some() {
        paired_token(telemetry)
    } else {
        broker_token(token, "broker-agent", telemetry)
    };
    let result = bamboo_agent::broker_agent::run_with_admission(
        bamboo_agent::broker_agent::BrokerAgentArgs {
            broker,
            token,
            id,
            role,
            model,
            workspace,
            echo,
            mcp_proxy,
            spec_stdin,
            scoped_worker,
            spec_file,
            tls_ca_cert,
        },
        paired_mode,
    )
    .await;
    if let Err(e) = result {
        eprintln!("broker-agent failed: {e}");
        exit_after_telemetry(telemetry, 1);
    }
}

pub(super) async fn actor(command: ActorCommands, telemetry: &mut TelemetryGuard) {
    let result = match command {
        ActorCommands::Run {
            prompt,
            model,
            role,
            workspace,
            data_dir,
            echo,
            raw,
        } => {
            bamboo_agent::actor_cli::run(bamboo_agent::actor_cli::ActorRunArgs {
                prompt,
                model,
                role,
                workspace,
                data_dir,
                echo,
                raw,
            })
            .await
        }
        ActorCommands::Serve {
            role,
            id,
            model,
            workspace,
            data_dir,
            echo,
            bind,
            tls,
            cert_file,
            key_file,
            token,
        } => {
            bamboo_agent::actor_cli::serve(bamboo_agent::actor_cli::ActorServeArgs {
                role,
                id,
                model,
                workspace,
                data_dir,
                echo,
                bind,
                tls,
                cert_file,
                key_file,
                token,
            })
            .await
        }
        ActorCommands::List => bamboo_agent::actor_cli::list().await,
        ActorCommands::Call { agent, prompt, raw } => {
            bamboo_agent::actor_cli::call(bamboo_agent::actor_cli::ActorCallArgs {
                agent,
                prompt,
                raw,
            })
            .await
        }
    };
    if let Err(e) = result {
        eprintln!("actor command failed: {e}");
        exit_after_telemetry(telemetry, 1);
    }
}

pub(super) async fn adapters(
    command: AdapterCommand,
    data_dir: Option<PathBuf>,
    telemetry: &mut TelemetryGuard,
) {
    use bamboo_server::acp_runtime::Adapter;
    let data = data_dir.unwrap_or_else(bamboo_config::paths::bamboo_dir);
    let mut reports = Vec::new();
    for adapter in Adapter::ALL {
        let status = match &command {
            AdapterCommand::Status => adapter.status_in(&data).await,
            AdapterCommand::Install { adapter: chosen } => {
                if !matches!(
                    (chosen.as_str(), adapter),
                    ("all", _) | ("claude", Adapter::Claude) | ("codex", Adapter::Codex)
                ) {
                    continue;
                }
                match adapter.install(&data).await {
                    Ok(status) => status,
                    Err(error) => {
                        eprintln!("{} installation failed: {error}", adapter.package());
                        exit_after_telemetry(telemetry, 1);
                    }
                }
            }
        };
        reports.push(status);
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&reports).expect("adapter status")
    );
}

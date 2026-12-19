//! The four-Child MVP and local Actor fixtures probe every 50ms. Only
//! dynamically bound Hosts require listener discovery and a second exit check.
use std::{net::SocketAddr, path::Path, process::Child, time::Duration};

#[path = "host_readiness.rs"]
mod host_readiness;
use crate::listener_discovery::ListenerDiscovery;
pub(super) use host_readiness::current_log_tail;
use host_readiness::{HealthProbe, LOG_TAIL_BYTES};

fn live(child: &mut Child) -> Result<(), String> {
    match child.try_wait() {
        Ok(None) => Ok(()),
        Ok(Some(status)) => Err(format!("Host exited ({status})")),
        Err(error) => Err(format!("Host status unavailable: {error}")),
    }
}

pub(crate) async fn ready(
    child: &mut Child,
    client: &reqwest::Client,
    fixed: Option<SocketAddr>,
    data: &Path,
    log_start: u64,
    scenario: &str,
) -> Result<SocketAddr, String> {
    let log = data.join("host.log");
    let mut discovery = ListenerDiscovery::new(log_start);
    let mut endpoint = fixed;
    let mut probe = HealthProbe::default();
    let result = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            live(child)?;
            if fixed.is_none() {
                endpoint = discovery
                    .read(&log)
                    .map_err(|error| format!("listener discovery: {error}"))?;
            }
            if let Some(address) = endpoint {
                let request = client.get(format!("http://{address}/api/v1/health"));
                if probe
                    .send(request)
                    .await
                    .is_ok_and(|r| r.status().is_success())
                {
                    if fixed.is_none() {
                        live(child)?;
                    }
                    return Ok(address);
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    let reason = match result {
        Ok(Ok(address)) => return Ok(address),
        Ok(Err(error)) => error,
        Err(_) => "Host startup health timeout".to_string(),
    };
    let state = live(child).err().unwrap_or_else(|| "running".into());
    let endpoint = endpoint.map_or_else(|| "unannounced".into(), |addr| addr.to_string());
    let tail = match current_log_tail(&log, log_start) {
        Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
        Err(error) => format!("current-launch log unavailable: {error}"),
    };
    Err(format!(
        "{reason}: {scenario} pid={} state={state} endpoint={endpoint} {} log={} start={log_start}\nCurrent-launch log tail (at most {LOG_TAIL_BYTES} bytes):\n{tail}",
        child.id(), probe.summary(None), log.display()
    ))
}

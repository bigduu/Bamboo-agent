//! Recovery Hosts each truncate their own launch log before spawning.
//! Only probe a listener announced by the live process within the startup budget.
use crate::host_readiness::HealthProbe;
use crate::listener_discovery::ListenerDiscovery;
use std::{path::Path, process::Child, time::Duration};

const WAIT: Duration = Duration::from_secs(30);

// HTTP health can succeed while the managed update task is still starting.
pub(super) async fn wait_for_startup(
    mut healthy: impl AsyncFnMut() -> Result<bool, String>,
    marker: Option<&Path>,
) -> Result<(), String> {
    tokio::time::timeout(WAIT, async {
        loop {
            if healthy().await? && marker.is_none_or(Path::is_file) {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .map_err(|_| "Host startup timed out".to_string())?
}

struct Startup<'a> {
    child: &'a mut Child,
    log: &'a Path,
    base: &'a mut String,
    discovery: ListenerDiscovery,
    probe: HealthProbe,
}

impl Startup<'_> {
    fn live(&mut self) -> Result<(), String> {
        match self.child.try_wait() {
            Ok(None) => Ok(()),
            Ok(Some(status)) => Err(format!("Host exited before readiness ({status})")),
            Err(error) => Err(format!("Host status failed: {error}")),
        }
    }

    async fn healthy(&mut self, client: &reqwest::Client) -> Result<bool, String> {
        self.live()?;
        let Some(address) = self
            .discovery
            .read(self.log)
            .map_err(|e| format!("Host log read failed: {e}"))?
        else {
            return Ok(false);
        };
        *self.base = format!("http://{address}/api/v1");
        let request = client
            .get(format!("{}/health", self.base))
            .timeout(Duration::from_secs(2));
        let healthy = self
            .probe
            .send(request)
            .await
            .is_ok_and(|r| r.status().is_success());
        self.live()?;
        Ok(healthy)
    }
}

pub(super) async fn ready(
    client: &reqwest::Client,
    child: &mut Child,
    log: &Path,
    base: &mut String,
    marker: Option<&Path>,
) -> Result<(), String> {
    let mut startup = Startup {
        child,
        log,
        base,
        discovery: ListenerDiscovery::new(0),
        probe: HealthProbe::default(),
    };
    wait_for_startup(async || startup.healthy(client).await, marker)
        .await
        .map_err(|reason| format!("{reason} {}", startup.probe.summary(None)))
}

use std::{
    collections::{BTreeMap, BTreeSet},
    net::{IpAddr, Ipv4Addr, SocketAddrV4},
    time::Duration,
};

use mdns_sd::{DaemonStatus, IfKind, IfPredicate, ServiceDaemon, ServiceEvent, ServiceInfo};
use tokio::time::{timeout, timeout_at, Instant};

use super::Discovered;

const SERVICE: &str = "_bamboo-pair._tcp.local.";
const UNAVAILABLE: &str = "Local discovery unavailable. Use a direct invitation link.";
const LIMIT: usize = 32;

pub(in super::super) fn addresses() -> Vec<Ipv4Addr> {
    let mut ips = Vec::new();
    for iface in if_addrs::get_if_addrs().unwrap_or_default() {
        if let IpAddr::V4(ip) = iface.ip() {
            if ip.is_private() && iface.is_oper_up() {
                ips.push(ip);
            }
        }
    }
    ips.sort_unstable();
    ips.dedup();
    ips
}

pub(super) struct Discovery {
    daemon: ServiceDaemon,
    registration: Option<String>,
}

impl Discovery {
    async fn start(ips: Vec<Ipv4Addr>) -> Result<Self, String> {
        if ips.is_empty() {
            return Err(UNAVAILABLE.into());
        }
        let this = Self {
            daemon: ServiceDaemon::new().map_err(|_| UNAVAILABLE)?,
            registration: None,
        };
        let enabled = IfKind::Predicate(IfPredicate::new(
            move |iface| matches!(iface.ip(), IpAddr::V4(addr) if ips.contains(&addr)),
        ));
        this.daemon
            .disable_interface(IfKind::All)
            .map_err(|_| UNAVAILABLE)?;
        this.daemon
            .enable_interface(enabled)
            .map_err(|_| UNAVAILABLE)?;
        let status = this.daemon.status().map_err(|_| UNAVAILABLE)?;
        let state = timeout(Duration::from_secs(2), status.recv_async())
            .await
            .map_err(|_| UNAVAILABLE)?
            .map_err(|_| UNAVAILABLE)?;
        if matches!(state, DaemonStatus::Running(ref s) if s.enabled_intfs().iter().any(
            |i| i.ipv4().is_some_and(|v| v.is_joined())
        )) {
            Ok(this)
        } else {
            Err(UNAVAILABLE.into())
        }
    }
}

impl Drop for Discovery {
    fn drop(&mut self) {
        if let Some(name) = &self.registration {
            let _ = self.daemon.unregister(name);
        }
        let _ = self.daemon.shutdown();
    }
}

pub(super) async fn announce(ip: Ipv4Addr, port: u16) -> Result<Discovery, String> {
    // Public, per-invitation label. Never include hostnames, cluster names,
    // application URLs, credentials or a pin in the DNS records.
    let label = format!("bamboo-{}", uuid::Uuid::new_v4().simple());
    let mut info = ServiceInfo::new(
        SERVICE,
        &label,
        &format!("{label}.local."),
        IpAddr::V4(ip),
        port,
        &[("v", "1")][..],
    )
    .map_err(|_| UNAVAILABLE)?;
    info.set_interfaces(vec![IfKind::Addr(IpAddr::V4(ip))]);
    info.set_host_ttl(15).map_err(|_| UNAVAILABLE)?;
    info.set_other_ttl(15).map_err(|_| UNAVAILABLE)?;
    let mut scope = Discovery::start(vec![ip]).await?;
    scope.registration = Some(info.get_fullname().to_owned());
    scope.daemon.register(info).map_err(|_| UNAVAILABLE)?;
    Ok(scope)
}

pub(in super::super) async fn discover() -> Result<Vec<Discovered>, String> {
    let scope = Discovery::start(addresses()).await?;
    let receiver = scope.daemon.browse(SERVICE).map_err(|_| UNAVAILABLE)?;
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut found = BTreeMap::new();
    while found.len() < LIMIT && Instant::now() < deadline {
        let Ok(event) = timeout_at(deadline, receiver.recv_async()).await else {
            break;
        };
        match event.map_err(|_| UNAVAILABLE)? {
            ServiceEvent::ServiceResolved(info) => {
                if info.get_primary_type() != SERVICE || info.get_property_val_str("v") != Some("1")
                {
                    continue;
                }
                let ips = info.get_addresses_v4();
                if let Some(ip) = ips.iter().find(|ip| ip.is_private()) {
                    if ips.len() == 1 && info.get_port() >= 1024 {
                        found.insert(
                            info.get_fullname().to_owned(),
                            SocketAddrV4::new(*ip, info.get_port()),
                        );
                    }
                }
            }
            ServiceEvent::ServiceRemoved(_, name) => {
                found.remove(&name);
            }
            _ => {}
        }
    }
    Ok(found
        .into_values()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|addr| Discovered {
            address: addr.to_string(),
            link: format!("{}{addr}", super::LINK),
        })
        .collect())
}

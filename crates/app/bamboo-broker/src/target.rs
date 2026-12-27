//! Operator-selected trust follows the broker endpoint on every dial.
use crate::{BrokerClient, BrokerError, BrokerResult};
use bamboo_subagent::AgentRef;
use std::path::Path;

/// A broker address and its optional PEM root file on the dialing machine.
/// A missing or invalid configured file never falls back to native roots.
#[derive(Clone, Copy)]
pub struct BrokerTarget<'a> {
    pub(crate) endpoint: &'a str,
    pub(crate) ca_cert: Option<&'a str>,
}

impl<'a> BrokerTarget<'a> {
    pub fn new(endpoint: &'a str, ca_cert: Option<&'a str>) -> Self {
        Self { endpoint, ca_cert }
    }

    pub(crate) async fn trust(self) -> BrokerResult<Option<(rustls::ClientConfig, [u8; 32])>> {
        let Some(path) = self.ca_cert else {
            return Ok(None);
        };
        if !self.endpoint.starts_with("wss://") {
            return Err(BrokerError::Tls(
                "tls_ca_cert requires a wss:// broker".into(),
            ));
        }
        let path = path.to_owned();
        tokio::task::spawn_blocking(move || {
            bamboo_subagent::transport::client_config_and_trust_id(Path::new(&path))
                .map(Some)
                .map_err(BrokerError::Tls)
        })
        .await
        .map_err(|_| BrokerError::Tls("broker CA loading failed".into()))?
    }

    pub async fn tls_config(self) -> BrokerResult<Option<rustls::ClientConfig>> {
        Ok(self.trust().await?.map(|(config, _)| config))
    }

    pub async fn connect(self, me: AgentRef, token: &str) -> BrokerResult<BrokerClient> {
        BrokerClient::connect_with_tls(self.endpoint, me, token, self.tls_config().await?).await
    }
}

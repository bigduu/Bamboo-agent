//! One invitation, one ephemeral TLS identity. A direct link pins the full
//! certificate digest. A discovery result contains only an address and
//! requires the user to copy a fingerprint from the inviting machine.
use std::{
    net::{Ipv4Addr, SocketAddrV4},
    sync::Arc,
    time::Duration,
};

use rustls::{
    pki_types::{CertificateDer, PrivatePkcs8KeyDer, ServerName},
    ClientConfig, RootCertStore, ServerConfig,
};
use serde::{de::DeserializeOwned, Serialize};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpSocket, TcpStream},
    time::timeout,
};
use tokio_rustls::{TlsAcceptor, TlsConnector, TlsStream};

mod lan;
pub(super) use lan::{addresses, discover};

#[derive(Serialize)]
pub(super) struct Discovered {
    pub(super) address: String,
    pub(super) link: String,
}

const LINK: &str = "bamboo://join/";
const SHORT_PIN: usize = 16;
const CERT_LIMIT: usize = 4096;
const FRAME_LIMIT: usize = 16 * 1024;
const IO_BUDGET: Duration = Duration::from_secs(5);
const BAD_LINK: &str = "Invalid Bamboo invitation";
const BAD_PIN: &str = "Check the invitation fingerprint on the Host";
const TLS_ERROR: &str = "Pairing TLS handshake failed";
const IO_ERROR: &str = "Pairing connection closed or invalid";
const TIMEOUT: &str = "Pairing connection timed out";

fn parse(link: &str) -> Result<(SocketAddrV4, Option<&str>), String> {
    let raw = link.strip_prefix(LINK).ok_or(BAD_LINK)?;
    let (address, pin) = match raw.split_once('#') {
        Some((address, pin)) if pin.len() == 64 && pin.bytes().all(|c| c.is_ascii_hexdigit()) => {
            (address, Some(pin))
        }
        Some(_) => return Err(BAD_LINK.into()),
        None => (raw, None),
    };
    let socket: SocketAddrV4 = address.parse().map_err(|_| BAD_LINK)?;
    if !socket.ip().is_private() || socket.port() < 1024 || socket.to_string() != address {
        return Err(BAD_LINK.into());
    }
    Ok((socket, pin))
}

pub(super) fn target(link: &str) -> Result<Ipv4Addr, String> {
    parse(link).map(|(addr, _)| *addr.ip())
}

fn expected_pin<'a>(full: Option<&'a str>, short: Option<&'a str>) -> Result<&'a str, String> {
    let short = short.map(str::trim).filter(|s| !s.is_empty());
    if let Some(pin) = short {
        if pin.len() != SHORT_PIN || !pin.bytes().all(|c| c.is_ascii_hexdigit()) {
            return Err(BAD_PIN.into());
        }
        if full.is_some_and(|digest| !digest[..SHORT_PIN].eq_ignore_ascii_case(pin)) {
            return Err(BAD_PIN.into());
        }
    }
    full.or(short).ok_or_else(|| BAD_PIN.into())
}

pub(super) struct Invitation {
    pub(super) link: String,
    pub(super) fingerprint: String,
    listener: TcpListener,
    certificate: CertificateDer<'static>,
    acceptor: TlsAcceptor,
    _announcement: Option<lan::Discovery>,
}

pub(super) async fn listen(address: Ipv4Addr, advertise: bool) -> Result<Invitation, String> {
    if !addresses().contains(&address) {
        return Err("Select a local private IPv4 address".into());
    }
    let mut invitation = bind(address)?;
    if advertise {
        let port = invitation
            .listener
            .local_addr()
            .map_err(|_| IO_ERROR)?
            .port();
        invitation._announcement = Some(lan::announce(address, port).await?);
    }
    Ok(invitation)
}

// Use the same ring-only rustls provider as the WSS broker.
#[allow(deprecated)]
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

fn bind(address: Ipv4Addr) -> Result<Invitation, String> {
    let socket = TcpSocket::new_v4().map_err(|_| IO_ERROR)?;
    socket.bind((address, 0).into()).map_err(|_| IO_ERROR)?;
    let listener = socket.listen(8).map_err(|_| IO_ERROR)?;
    let addr = listener.local_addr().map_err(|_| IO_ERROR)?;
    let identity =
        rcgen::generate_simple_self_signed(vec![address.to_string()]).map_err(|_| TLS_ERROR)?;
    let certificate = identity.cert.der().clone();
    let pin = hex::encode(Sha256::digest(&certificate));
    let key = PrivatePkcs8KeyDer::from(identity.signing_key.serialize_der());
    let config = ServerConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|_| TLS_ERROR)?
        .with_no_client_auth()
        .with_single_cert(vec![certificate.clone()], key.into())
        .map_err(|_| TLS_ERROR)?;
    Ok(Invitation {
        link: format!("{LINK}{addr}#{pin}"),
        fingerprint: pin[..SHORT_PIN].to_owned(),
        listener,
        certificate,
        acceptor: TlsAcceptor::from(Arc::new(config)),
        _announcement: None,
    })
}

impl Invitation {
    // The caller owns the invitation lifetime and serializes approvals.
    pub(super) async fn accept(&self) -> Result<Connection, String> {
        let (mut socket, peer) = self.listener.accept().await.map_err(|_| IO_ERROR)?;
        if !matches!(peer.ip(), std::net::IpAddr::V4(ip) if ip.is_private() || ip.is_loopback()) {
            return Err(IO_ERROR.into());
        }
        timeout(IO_BUDGET, async {
            // Only public DER is framed in cleartext. No application messages
            // pass until the client has pinned it and validated the TLS peer.
            write_frame(&mut socket, &self.certificate, CERT_LIMIT).await?;
            let tls = self.acceptor.accept(socket).await.map_err(|_| TLS_ERROR)?;
            Connection::new(tls.into())
        })
        .await
        .map_err(|_| TIMEOUT)?
    }
}

pub(super) async fn connect(link: &str, fingerprint: Option<&str>) -> Result<Connection, String> {
    let (address, full_pin) = parse(link)?;
    let expected = expected_pin(full_pin, fingerprint)?;
    timeout(IO_BUDGET, dial(address, expected))
        .await
        .map_err(|_| TIMEOUT)?
}

async fn dial(address: SocketAddrV4, pin: &str) -> Result<Connection, String> {
    let mut socket = TcpStream::connect(address).await.map_err(|_| IO_ERROR)?;
    let cert = CertificateDer::from(read_frame(&mut socket, CERT_LIMIT).await?);
    let actual = hex::encode(Sha256::digest(&cert));
    if !actual[..pin.len()].eq_ignore_ascii_case(pin) {
        return Err(BAD_PIN.into());
    }
    let mut roots = RootCertStore::empty();
    roots.add(cert.clone()).map_err(|_| TLS_ERROR)?;
    let config = ClientConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|_| TLS_ERROR)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let tls = TlsConnector::from(Arc::new(config))
        .connect(ServerName::IpAddress((*address.ip()).into()), socket)
        .await
        .map_err(|_| TLS_ERROR)?;
    if tls.get_ref().1.peer_certificates().and_then(|c| c.first()) != Some(&cert) {
        return Err(BAD_PIN.into());
    }
    Connection::new(tls.into())
}

pub(super) struct Connection {
    stream: TlsStream<TcpStream>,
    code: String,
}

impl Connection {
    fn new(stream: TlsStream<TcpStream>) -> Result<Self, String> {
        // A different TLS session, including a second attempt to use the
        // same invitation, has an independent confirmation code.
        const LABEL: &[u8] = b"EXPORTER-Bamboo-Swarm-pairing-v1";
        let bytes = match &stream {
            TlsStream::Client(s) => s.get_ref().1.export_keying_material([0; 4], LABEL, None),
            TlsStream::Server(s) => s.get_ref().1.export_keying_material([0; 4], LABEL, None),
        }
        .map_err(|_| TLS_ERROR)?;
        let code = format!("{:06}", u32::from_be_bytes(bytes) % 1_000_000);
        Ok(Self { stream, code })
    }

    pub(super) fn code(&self) -> String {
        self.code.clone()
    }

    pub(super) async fn send<T: Serialize>(&mut self, message: &T) -> Result<(), String> {
        let bytes = serde_json::to_vec(message).map_err(|_| IO_ERROR)?;
        timeout(
            IO_BUDGET,
            write_frame(&mut self.stream, &bytes, FRAME_LIMIT),
        )
        .await
        .map_err(|_| TIMEOUT)?
    }

    pub(super) async fn receive<T: DeserializeOwned>(&mut self) -> Result<T, String> {
        let bytes = read_frame(&mut self.stream, FRAME_LIMIT).await?;
        serde_json::from_slice(&bytes).map_err(|_| IO_ERROR.into())
    }
}

async fn read_frame(
    reader: &mut (impl AsyncReadExt + Unpin),
    limit: usize,
) -> Result<Vec<u8>, String> {
    let len = usize::from(reader.read_u16().await.map_err(|_| IO_ERROR)?);
    if len == 0 || len > limit {
        return Err(IO_ERROR.into());
    }
    let mut bytes = vec![0; len];
    reader.read_exact(&mut bytes).await.map_err(|_| IO_ERROR)?;
    Ok(bytes)
}

async fn write_frame(
    writer: &mut (impl AsyncWriteExt + Unpin),
    bytes: &[u8],
    limit: usize,
) -> Result<(), String> {
    if bytes.is_empty() || bytes.len() > limit {
        return Err(IO_ERROR.into());
    }
    writer
        .write_u16(bytes.len() as u16)
        .await
        .map_err(|_| IO_ERROR)?;
    writer.write_all(bytes).await.map_err(|_| IO_ERROR)?;
    writer.flush().await.map_err(|_| IO_ERROR.into())
}

#[cfg(test)]
mod tests;

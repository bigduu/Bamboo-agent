//! Discover the loopback address announced by this CLI Host after it binds.
use std::{
    io::{Read, Seek, SeekFrom},
    net::SocketAddr,
    path::Path,
};

pub(super) const DISCOVERY_READ_BYTES: u64 = 64 * 1024;

pub(super) fn announced_address(log: &[u8]) -> Option<SocketAddr> {
    String::from_utf8_lossy(log).lines().find_map(|line| {
        let (_, address) = line.split_once("Unified server running on http://")?;
        let address: SocketAddr = address.trim().parse().ok()?;
        (address.is_ipv4() && address.ip().is_loopback() && address.port() != 0).then_some(address)
    })
}

pub(super) struct ListenerDiscovery {
    offset: u64,
    pending: Vec<u8>,
    address: Option<SocketAddr>,
}

impl ListenerDiscovery {
    pub(super) fn new(offset: u64) -> Self {
        Self {
            offset,
            pending: Vec::new(),
            address: None,
        }
    }

    pub(super) fn read(&mut self, path: &Path) -> std::io::Result<Option<SocketAddr>> {
        self.read_with(path, announced_address)
    }

    pub(super) fn read_with(
        &mut self,
        path: &Path,
        parse: fn(&[u8]) -> Option<SocketAddr>,
    ) -> std::io::Result<Option<SocketAddr>> {
        if self.address.is_some() {
            return Ok(self.address);
        }
        let mut file = std::fs::File::open(path)?;
        if file.metadata()?.len() < self.offset {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "Host log was truncated during listener discovery",
            ));
        }
        file.seek(SeekFrom::Start(self.offset))?;
        let mut bytes = Vec::new();
        file.take(DISCOVERY_READ_BYTES).read_to_end(&mut bytes)?;
        self.offset += bytes.len() as u64;
        self.pending.extend_from_slice(&bytes);
        if let Some(end) = self.pending.iter().rposition(|byte| *byte == b'\n') {
            self.address = parse(&self.pending[..=end]);
            self.pending = self.pending[end + 1..].to_vec();
        }
        // Retain a split announcement/address, without buffering an arbitrary
        // long unrelated line. Accept addresses only after its newline arrives.
        if self.pending.len() > 256 {
            self.pending.drain(..self.pending.len() - 256);
        }
        Ok(self.address)
    }
}

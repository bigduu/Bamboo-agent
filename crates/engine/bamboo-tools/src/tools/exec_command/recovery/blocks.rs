//! Equality of aligned blocks is a byte-level observation. An insertion may
//! shift all subsequent blocks, and smaller output can be perfectly valid.
use serde::Serialize;
use sha2::{Digest, Sha256};

pub(super) const BLOCK_BYTES: usize = 4096;

// Only admitted revisions get an index. The journal bounds the total to
// BYTE_LIMIT / BLOCK_BYTES + RECORD_LIMIT digests, including partial tails.
#[derive(PartialEq, Eq)]
pub(super) struct Index {
    bytes: usize,
    blocks: Box<[[u8; 32]]>,
}

#[derive(Serialize)]
pub(super) struct Delta {
    before_bytes: usize,
    after_bytes: usize,
    retained: usize,
    changed: usize,
    removed: usize,
    added: usize,
}

impl Delta {
    pub(super) fn same_shape(&self, other: &Self) -> bool {
        self.changed == other.changed && self.removed == other.removed && self.added == other.added
    }

    pub(super) fn shrank(&self) -> bool {
        // A quarter or more lost in one revision merits a separate advisory.
        self.after_bytes * 4 <= self.before_bytes * 3
    }
}

impl Index {
    pub(super) fn read(data: &[u8]) -> Option<Self> {
        if data.len() > super::super::FILE_LIMIT {
            return None;
        }
        Some(Self {
            bytes: data.len(),
            blocks: data
                .chunks(BLOCK_BYTES)
                .map(|b| Sha256::digest(b).into())
                .collect(),
        })
    }

    pub(super) fn compare(&self, next: &Self) -> Option<Delta> {
        if self.bytes.max(next.bytes) < BLOCK_BYTES {
            return None;
        }
        let common = self.blocks.len().min(next.blocks.len());
        let retained = self
            .blocks
            .iter()
            .zip(next.blocks.iter())
            .filter(|(a, b)| a == b)
            .count();
        Some(Delta {
            before_bytes: self.bytes,
            after_bytes: next.bytes,
            retained,
            changed: common - retained,
            removed: self.blocks.len() - common,
            added: next.blocks.len() - common,
        })
    }
}

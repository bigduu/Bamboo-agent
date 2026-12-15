//! Validate host-selected project and section references on decode.

use std::{fmt, io};

use bamboo_domain::ProjectId;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{
    DurableMemoryDocument, DurableMemoryStatus, MemoryQueryItem, MemoryScope, MAX_MEMORY_ID_LEN,
};

/// Stable, host-provided identity within a Project. Lowercase IDs avoid aliases
/// on case-insensitive filesystems.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct SectionId(String);

impl SectionId {
    pub fn parse(value: impl Into<String>) -> Result<Self, InvalidSectionId> {
        Self::try_from(value.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for SectionId {
    type Error = InvalidSectionId;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if (1..=64).contains(&value.len())
            && value.bytes().all(|byte| {
                byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || matches!(byte, b'-' | b'_' | b':')
            })
        {
            Ok(Self(value))
        } else {
            Err(InvalidSectionId)
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidSectionId;

impl fmt::Display for InvalidSectionId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(
            "section_id must contain 1–64 lowercase ASCII letters, digits, '-', '_' or ':'",
        )
    }
}

impl std::error::Error for InvalidSectionId {}

const VERSION_PREFIX: &str = "jiandu-content-v1:sha256:";

/// An opaque reference the host may pin in its existing authoritative context.
///
/// Deserialization validates shape only. Receiving this value never grants
/// Project access. A host must authorize the Project separately before reads.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ProjectMemoryRef {
    project_id: ProjectId,
    memory_id: String,
    content_version: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireProjectMemoryRef {
    project_id: ProjectId,
    memory_id: String,
    content_version: String,
}

impl<'de> Deserialize<'de> for ProjectMemoryRef {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = WireProjectMemoryRef::deserialize(deserializer)?;
        Self::new(wire.project_id, wire.memory_id, wire.content_version)
            .map_err(serde::de::Error::custom)
    }
}

impl ProjectMemoryRef {
    pub fn new(
        project_id: ProjectId,
        memory_id: impl Into<String>,
        content_version: impl Into<String>,
    ) -> io::Result<Self> {
        let memory_id = memory_id.into();
        if validate_memory_id(&memory_id)? != memory_id {
            return Err(invalid("memory reference id must be canonical"));
        }
        let content_version = content_version.into();
        let valid = content_version
            .strip_prefix(VERSION_PREFIX)
            .is_some_and(|digest| {
                digest.len() == 64
                    && digest
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            });
        if !valid {
            return Err(invalid(
                "memory reference requires a v1 lowercase SHA-256 content version",
            ));
        }
        Ok(Self {
            project_id,
            memory_id,
            content_version,
        })
    }

    /// Capture a host-selected Project document for an explicit source-adoption
    /// step. This does not adopt the reference or confirm any claim in its body.
    ///
    /// v1 hashes a domain-separated JSON tuple of the complete typed frontmatter
    /// and body. Filesystem location is excluded; source/status/metadata changes
    /// invalidate the pin. Hosts must not treat a timestamp or Session ID alone
    /// as this version, or reuse this version as an event/ingestion watermark.
    pub fn from_document(document: &DurableMemoryDocument) -> io::Result<Self> {
        if document.frontmatter.scope != MemoryScope::Project {
            return Err(invalid("memory reference requires a Project document"));
        }
        let project_id = document
            .frontmatter
            .project_key
            .as_deref()
            .ok_or_else(|| invalid("Project document is missing its Project identity"))?;
        let project_id = ProjectId::parse(project_id)
            .map_err(|_| invalid("Project document has an invalid Project identity"))?;
        let bytes = serde_json::to_vec(&(&document.frontmatter, &document.body))
            .map_err(io::Error::other)?;
        let mut digest = Sha256::new();
        digest.update(b"jiandu-project-memory-content-v1\0");
        digest.update(bytes);
        Self::new(
            project_id,
            document.frontmatter.id.clone(),
            format!("{VERSION_PREFIX}{:x}", digest.finalize()),
        )
    }

    pub fn project_id(&self) -> &ProjectId {
        &self.project_id
    }

    pub fn memory_id(&self) -> &str {
        &self.memory_id
    }

    pub fn content_version(&self) -> &str {
        &self.content_version
    }

    /// A collision-free source-map key for this Project and memory identity.
    /// The key is a locator, not a path to open or an authorization token.
    pub fn source_key(&self) -> String {
        format!(
            "jiandu:project:{}:memory:{}",
            self.project_id, self.memory_id
        )
    }
}

/// Compact discovery only. No pagination cursor or event watermark is returned.
/// A result's summary is not pinned evidence; selected records need exact get.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProjectMemoryCandidates {
    pub items: Vec<MemoryQueryItem>,
    pub more_available: bool,
}

/// Resolution at one read, not a lease or permission to execute/accept/replay.
/// Missing, changed, inactive, and over-budget content never returns a body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum ProjectMemoryRead {
    VersionMatched {
        reference: ProjectMemoryRef,
        title: String,
        content: String,
        /// Always unknown: a content pin is not a verified claim or a legacy rating.
        confidence: Option<String>,
    },
    VersionMismatch {
        observed: ProjectMemoryRef,
    },
    Missing,
    Inactive {
        status: DurableMemoryStatus,
    },
    OverBudget {
        required_chars: usize,
        max_chars: usize,
    },
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn validate_memory_id(memory_id: &str) -> io::Result<&str> {
    let trimmed = memory_id.trim();
    if trimmed.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "memory id cannot be empty",
        ));
    }
    if trimmed.len() > MAX_MEMORY_ID_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "memory id too long (max {} bytes, got {})",
                MAX_MEMORY_ID_LEN,
                trimmed.len()
            ),
        ));
    }
    if !trimmed
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "memory id must contain only ASCII alphanumeric, dash, or underscore characters",
        ));
    }
    Ok(trimmed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn project_pin_retains_v1_encoding_across_plugin_boundary() {
        let mut doc: DurableMemoryDocument = serde_json::from_value(json!({
            "frontmatter": {
                "id":"item_1", "title":"item", "type":"reference",
                "scope":"project", "project_key":"project_A", "status":"active",
                "created_at":"2026-12-01T00:00:00Z", "updated_at":"2026-12-02T00:00:00Z",
                "created_by":{"kind":"user"}, "updated_by":{"kind":"agent"}
            },
            "body":"hello", "path":"old.md"
        }))
        .unwrap();
        let pin = ProjectMemoryRef::from_document(&doc).unwrap();
        assert_eq!(pin.content_version(), "jiandu-content-v1:sha256:c5b4ab893d789bef7ee4f2c2fba6afda0018492e8163d120600c7e8cabfb852b");
        doc.path = "renamed.md".into();
        assert_eq!(pin, ProjectMemoryRef::from_document(&doc).unwrap());
        doc.body.push('!');
        assert_ne!(pin, ProjectMemoryRef::from_document(&doc).unwrap());

        let mut wire = serde_json::to_value(&pin).unwrap();
        assert_eq!(
            serde_json::from_value::<ProjectMemoryRef>(wire.clone()).unwrap(),
            pin
        );
        for (field, invalid) in [
            ("project_id", "../other"),
            ("memory_id", " item_1"),
            ("content_version", "latest"),
        ] {
            let old = wire[field].take();
            wire[field] = json!(invalid);
            assert!(serde_json::from_value::<ProjectMemoryRef>(wire.clone()).is_err());
            wire[field] = old;
        }
    }
}

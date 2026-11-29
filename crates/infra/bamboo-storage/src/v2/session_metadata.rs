//! Presentation fields committed in the Session's own directory.
use super::*;
use bamboo_domain::SESSION_CATEGORY_METADATA_KEY;

pub(super) const FILE_NAME: &str = "metadata.json";
pub(super) const NOTIFICATION_HINT_FILE: &str = "material-notification-hint.json";

#[derive(Serialize, Deserialize)]
pub(super) struct Presentation {
    id: String,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    metadata_version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    base_metadata_version: Option<u64>,
    title: String,
    title_generated: bool,
    title_version: u64,
    pinned: bool,
    category: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    root_observation: Option<String>,
}

pub(super) fn encode(session: &Session, base_metadata_version: Option<u64>) -> io::Result<Vec<u8>> {
    Ok(serde_json::to_vec(&Presentation {
        id: session.id.clone(),
        created_at: session.created_at,
        updated_at: session.updated_at,
        metadata_version: session.metadata_version,
        base_metadata_version,
        title: session.title.clone(),
        title_generated: session.title_generated,
        title_version: session.title_version,
        pinned: session.pinned,
        category: session.category().map(str::to_owned),
        root_observation: session.metadata.get(ROOT_OBSERVATION).cloned(),
    })?)
}

pub(super) async fn write_initial(directory: &Path, session: &Session) -> io::Result<()> {
    durable_atomic_write(&directory.join(FILE_NAME), &encode(session, None)?).await
}

pub(super) async fn overlay(directory: &Path, session: &mut Session) -> io::Result<()> {
    let directory = directory.to_owned();
    if let Some(metadata) = tokio::task::spawn_blocking(move || read(&directory))
        .await
        .map_err(io::Error::other)??
    {
        metadata.apply(session)?;
    }
    Ok(())
}

pub(super) fn read(directory: &Path) -> io::Result<Option<Presentation>> {
    read_bytes(directory)?
        .map(|bytes| serde_json::from_slice(&bytes).map_err(Into::into))
        .transpose()
}

pub(super) fn read_bytes(directory: &Path) -> io::Result<Option<Vec<u8>>> {
    let path = directory.join(FILE_NAME);
    match std::fs::symlink_metadata(&path) {
        Ok(file) if file.is_file() => {}
        Ok(_) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Session metadata must be a regular file",
            ));
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    }
    std::fs::read(path).map(Some)
}

impl Presentation {
    pub fn apply(&self, session: &mut Session) -> io::Result<()> {
        // An initial copy of the fields is not evidence of a version advance.
        // Only a guarded presentation commit can supersede the canonical pair.
        let Some(base) = self.base_metadata_version else {
            return Ok(());
        };
        if self.id != session.id || self.created_at != session.created_at {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Session metadata identity does not match its canonical files",
            ));
        }
        if session.metadata_version < base || self.metadata_version <= base {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Session metadata revision does not match its canonical history",
            ));
        }
        if self.metadata_version <= session.metadata_version {
            return Ok(());
        }
        session.updated_at = session.updated_at.max(self.updated_at);
        session.metadata_version = self.metadata_version;
        session.title.clone_from(&self.title);
        session.title_generated = self.title_generated;
        session.title_version = self.title_version;
        session.pinned = self.pinned;
        if let Some(observation) = &self.root_observation {
            session
                .metadata
                .insert(ROOT_OBSERVATION.into(), observation.clone());
        }
        if let Some(category) = &self.category {
            session
                .metadata
                .insert(SESSION_CATEGORY_METADATA_KEY.into(), category.clone());
        } else {
            session.metadata.remove(SESSION_CATEGORY_METADATA_KEY);
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct NotificationHint {
    pub created_at: DateTime<Utc>,
    #[serde(flatten)]
    pub status: NotificationHintStatus,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub(super) enum NotificationHintStatus {
    Pending { receipt_id: String },
    Retired { hint: String },
}

impl NotificationHint {
    pub fn project(self, session: &Session, canonical: Option<String>) -> Option<String> {
        match self.status {
            NotificationHintStatus::Pending { receipt_id }
                if !session
                    .runtime_metadata
                    .as_ref()
                    .and_then(|runtime| runtime.supervised_root_outcomes.as_ref())
                    .is_some_and(|outcomes| {
                        outcomes.facts.iter().any(|fact| {
                            fact.inputs
                                .iter()
                                .any(|input| input.receipt_id.as_str() == receipt_id)
                        })
                    }) =>
            {
                Some(receipt_id)
            }
            NotificationHintStatus::Retired { hint }
                if canonical.as_deref() == Some(hint.as_str()) =>
            {
                None
            }
            _ => canonical,
        }
    }

    pub async fn read(directory: &Path) -> io::Result<Option<Self>> {
        let path = directory.join(NOTIFICATION_HINT_FILE);
        match fs::symlink_metadata(&path).await {
            Ok(file) if file.is_file() => Ok(Some(serde_json::from_slice(&fs::read(path).await?)?)),
            Ok(_) => Err(other_io_error(
                "Session notification hint must be a regular file",
            )),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub async fn write(&self, directory: &Path) -> io::Result<()> {
        durable_atomic_write(
            &directory.join(NOTIFICATION_HINT_FILE),
            &serde_json::to_vec(self)?,
        )
        .await
    }
}

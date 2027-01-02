//! An explicitly allocated private ACP store. The native session remains
//! authoritative; checkpoints contain only the binding and a history cursor.
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use agent_client_protocol::v1::schema::{self, SessionId};
use agent_client_protocol::Error;
use bamboo_agent_core::{SessionKind, TokenUsage};
use bamboo_domain::{ProviderModelRef, SessionPermissionMode};
use bamboo_tools::permission::PermissionMode;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{invalid, workspace::Workspace, Endpoint};

pub(super) struct Directory {
    root: PathBuf,
    _owner: File,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Checkpoint {
    id: Uuid,
    root: PathBuf,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    read_roots: Vec<(PathBuf, u64, u64)>,
    pub native: Uuid,
    pub usage: Option<TokenUsage>,
    cursor: Cursor,
}

impl Checkpoint {
    pub(super) fn target(&self) -> &ProviderModelRef {
        &self.cursor.target
    }
}

// Follow-ups inherit the native session's routing and permissions. A new
// client must not accidentally resume a more privileged or different model.
#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Cursor {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    project_id: Option<bamboo_domain::ProjectId>,
    last_message: String,
    target: ProviderModelRef,
    permission: PermissionMode,
    session_mode: SessionPermissionMode,
}

fn unsafe_dir() -> io::Error {
    io::Error::other("supply a dedicated, existing private directory outside the Bamboo home")
}

fn overlaps(a: &Path, b: &Path) -> bool {
    a.starts_with(b) || b.starts_with(a)
}

// Settings and explicitly requested export directories may not exist yet.
fn resolved_path(path: &Path) -> io::Result<PathBuf> {
    match path.canonicalize() {
        Ok(path) => Ok(path),
        Err(error) if error.kind() == io::ErrorKind::NotFound && !path.is_symlink() => {
            let name = path.file_name().ok_or_else(unsafe_dir)?;
            Ok(resolved_path(path.parent().ok_or_else(unsafe_dir)?)?.join(name))
        }
        Err(error) => Err(error),
    }
}

fn check_entry(meta: &fs::Metadata) -> io::Result<()> {
    if !meta.is_dir() && !meta.is_file() {
        return Err(unsafe_dir());
    }
    #[cfg(windows)]
    if std::os::windows::fs::MetadataExt::file_attributes(meta) & 0x400 != 0 {
        // FILE_ATTRIBUTE_REPARSE_POINT includes directory junctions.
        return Err(unsafe_dir());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.uid() != unsafe { libc::geteuid() } || (meta.is_file() && meta.nlink() != 1) {
            return Err(unsafe_dir());
        }
    }
    Ok(())
}

impl Directory {
    pub(super) fn open(path: &Path, settings: &Path, args: &super::AcpArgs) -> io::Result<Self> {
        if !args.isolated || !path.is_absolute() {
            return Err(unsafe_dir());
        }
        let root = path.canonicalize()?;
        let leaf = path
            .parent()
            .ok_or_else(unsafe_dir)?
            .join(path.file_name().ok_or_else(unsafe_dir)?);
        let meta = leaf.symlink_metadata()?;
        check_entry(&meta)?;
        if !meta.is_dir() || root.parent().is_none() {
            return Err(unsafe_dir());
        }
        #[cfg(unix)]
        if std::os::unix::fs::MetadataExt::mode(&meta) & 0o777 != 0o700 {
            return Err(unsafe_dir());
        }
        let settings = resolved_path(&std::path::absolute(settings)?)?;
        if overlaps(&root, &settings) {
            return Err(unsafe_dir());
        }
        if let Some(home) = dirs::home_dir() {
            if root == home.canonicalize()?
                || overlaps(&root, &resolved_path(&home.join(".bamboo"))?)
            {
                return Err(unsafe_dir());
            }
        }
        for output in args
            .artifacts_dir
            .iter()
            .chain(&args.recovery_dir)
            .chain(&args.recovery_root)
        {
            if overlaps(&root, &resolved_path(&std::path::absolute(output)?)?) {
                return Err(io::Error::other(
                    "keep recovery and artifacts separate from private ACP storage",
                ));
            }
        }
        let identity = serde_json::to_vec(&("bamboo-acp-v1", &root, settings))?;
        let fresh = root.read_dir()?.next().is_none();
        let marker = root.join(".bamboo-acp-v1");
        if !fresh {
            let meta = marker.symlink_metadata()?;
            check_entry(&meta)?;
            if !meta.is_file() {
                return Err(unsafe_dir());
            }
        }
        let mut options = OpenOptions::new();
        options.read(true).write(true).create_new(fresh);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        let mut owner = options.open(&marker)?;
        owner
            .try_lock()
            .map_err(|_| io::Error::other("directory already in use"))?;
        let runtime = root.join("runtime");
        if fresh {
            let mut builder = fs::DirBuilder::new();
            #[cfg(unix)]
            std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
            builder.create(&runtime)?;
            owner.write_all(&identity)?;
            owner.sync_all()?;
        } else {
            let mut saved = Vec::new();
            (&owner)
                .take(identity.len() as u64 + 1)
                .read_to_end(&mut saved)?;
            if saved != identity {
                return Err(unsafe_dir());
            }
            // A retained store can outlive the scheduler. Refuse redirected
            // data before opening even the session indexes or recovery logs.
            let inspect = || -> io::Result<()> {
                if !runtime.symlink_metadata()?.is_dir() || !marker.symlink_metadata()?.is_file() {
                    return Err(unsafe_dir());
                }
                for entry in walkdir::WalkDir::new(&root) {
                    check_entry(&entry?.path().symlink_metadata()?)?;
                }
                Ok(())
            };
            // A transient SQLite file may disappear between enumeration
            // and stat. Require a complete pass, never skip a failed entry.
            match inspect() {
                Err(error) if error.kind() == io::ErrorKind::NotFound => inspect()?,
                result => result?,
            }
        }
        Ok(Self {
            root,
            _owner: owner,
        })
    }

    pub(super) fn runtime(&self) -> PathBuf {
        self.root.join("runtime")
    }

    pub(super) fn check_workspace(&self, root: &Path) -> Result<(), Error> {
        if overlaps(root, &self.root) {
            return Err(invalid("ACP workspace overlaps private session storage"));
        }
        Ok(())
    }

    fn path(&self, id: Uuid) -> PathBuf {
        self.root.join(format!("{id}.json"))
    }

    // Revoke the previous checkpoint before the native store can receive
    // another turn. An interrupted write must not leave a stale resume grant.
    pub(super) fn begin(&self, id: &SessionId) -> Result<(), Error> {
        let id = parse_handle(id)?;
        match fs::remove_file(self.path(id)) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(_) => Err(Error::internal_error()),
        }
    }

    pub(super) async fn save(
        &self,
        endpoint: &Endpoint,
        id: &SessionId,
        workspace: &Workspace,
        native: &str,
        usage: Option<TokenUsage>,
        target: &ProviderModelRef,
    ) -> Result<(), Error> {
        let id = parse_handle(id)?;
        let native = Uuid::parse_str(native).map_err(|_| Error::internal_error())?;
        workspace.validate(endpoint)?;
        let cursor = cursor(endpoint, native, &workspace.execution, target)
            .await
            .ok_or_else(Error::internal_error)?;
        let checkpoint = Checkpoint {
            id,
            root: workspace.root.clone(),
            read_roots: workspace.identities(),
            native,
            usage,
            cursor,
        };
        self.publish(&checkpoint)
            .map_err(|_| Error::internal_error())
    }

    fn publish(&self, checkpoint: &Checkpoint) -> io::Result<()> {
        let mut file = tempfile::NamedTempFile::new_in(&self.root)?;
        serde_json::to_writer(&mut file, checkpoint)?;
        file.as_file().sync_all()?;
        file.persist(self.path(checkpoint.id))?;
        Ok(())
    }

    pub(super) async fn load(
        &self,
        endpoint: &Endpoint,
        id: &SessionId,
        workspace: &Workspace,
    ) -> Result<Checkpoint, Error> {
        let root = &workspace.root;
        let missing = || Error::from(schema::Error::session_not_found(id.clone()));
        let key = parse_handle(id)?;
        let path = self.path(key);
        let meta = path.symlink_metadata().map_err(|_| missing())?;
        if !meta.is_file() || meta.len() > 64 * 1024 || check_entry(&meta).is_err() {
            return Err(missing());
        }
        let checkpoint: Checkpoint =
            serde_json::from_reader(File::open(path).map_err(|_| missing())?)
                .map_err(|_| missing())?;
        if key != checkpoint.id
            || checkpoint.root != *root
            || checkpoint.read_roots != workspace.identities()
            || !endpoint.model_available(checkpoint.target()).await
            || cursor(
                endpoint,
                checkpoint.native,
                &workspace.execution,
                checkpoint.target(),
            )
            .await
            .as_ref()
                != Some(&checkpoint.cursor)
        {
            return Err(missing());
        }
        Ok(checkpoint)
    }
}

fn parse_handle(id: &SessionId) -> Result<Uuid, Error> {
    Uuid::parse_str(&id.0)
        .ok()
        .filter(|value| value.to_string() == id.0.as_ref())
        .ok_or_else(|| schema::Error::session_not_found(id.clone()).into())
}

async fn cursor(
    endpoint: &Endpoint,
    native: Uuid,
    root: &Path,
    target: &ProviderModelRef,
) -> Option<Cursor> {
    let key = native.to_string();
    let saved = endpoint.state.storage.load_session(&key).await.ok()??;
    if saved.id != key
        || saved.root_session_id != key
        || saved.kind != SessionKind::Root
        || saved.parent_session_id.is_some()
        || saved.has_pending_question()
    {
        return None;
    }
    if !super::workspace::matches_saved(&saved, endpoint.args.project_id.as_ref(), root) {
        return None;
    }
    let permission = match endpoint.args.permission_mode.as_deref() {
        Some(option) => super::super::parse_permission_mode(option).ok()?,
        None => endpoint
            .state
            .permission_checker
            .permission_config()
            .map(|config| config.mode())
            .unwrap_or_default(),
    };
    if saved.model_ref.as_ref() != Some(target) {
        return None;
    }
    // Even a text follow-up can resend earlier attachments. A matching model
    // ID alone is insufficient if Vision was withdrawn between connections.
    if !endpoint.images
        && saved.messages.iter().any(|message| {
            message.role == bamboo_domain::Role::User
                && message
                    .content_parts
                    .iter()
                    .flatten()
                    .any(|part| matches!(part, bamboo_domain::MessagePart::ImageUrl { .. }))
        })
    {
        return None;
    }
    Some(Cursor {
        project_id: endpoint.args.project_id.clone(),
        last_message: saved.messages.last()?.id.clone(),
        target: target.clone(),
        permission,
        session_mode: saved.runtime_permission_mode(),
    })
}

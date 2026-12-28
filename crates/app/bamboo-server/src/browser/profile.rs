//! Stable private browser profiles. HTTP and model arguments never select paths.

use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

use super::BrowserError;

const CLEAN_RECOVERY: &str = "browser-clean-recovery-v1";
pub(super) const WRITER_UNCONFIRMED: &str = "browser writer exit unconfirmed";
const CLOSE_PENDING: &str = ".bamboo-profile-close-pending";
pub(super) const LAUNCH_ACTIVE: &str = ".bamboo-profile-launch-active-v1";
const LAUNCH_MAGIC: &str = "BAMBOO_BROWSER_LAUNCH_V1\n";
const CLOSED_MAGIC: &str = "BAMBOO_BROWSER_CLOSED_V1\n";
const WRITER_EXIT_UNCONFIRMED: &str = ".bamboo-profile-writer-exit-unconfirmed";
const LEASES: &str = ".bamboo-profile-leases";
const RESET_GATE: &str = ".bamboo-profile-reset.lock";
// Owned by Bodhi, independently of the reconnectable Node launch generation.
// Only the native owner may confirm CefShutdown or prove a subsequent boot.
const CEF_WRITER: &str = ".bodhi-cef-writer-v1";
const RETIRED: &[u8] = b"BAMBOO_BROWSER_RETIRED_V1\n";
// Not a Session ID. Shared account state has a separate lifecycle from chats.
const SHARED_ACCOUNT: &str = "bamboo-browser-shared-account-v1\0";

#[cfg(all(test, unix))]
thread_local! {
    static DIRECTORY_SYNC_FAILURE: std::cell::RefCell<Option<PathBuf>> = const {
        std::cell::RefCell::new(None)
    };
    static DIRECTORY_SYNC_PROBE: std::cell::RefCell<Option<(PathBuf, Box<dyn FnOnce()>)>> = const {
        std::cell::RefCell::new(None)
    };
}

#[cfg(all(test, unix))]
#[path = "profile/removal_fork_tests.rs"]
mod removal_fork_tests;

pub(super) struct Lease {
    pub(super) path: PathBuf,
    // Control fences/locks above remain outside quota. The actual browser
    // profile and scratch are selected by this native bounded-storage owner.
    pub(super) storage: Option<std::sync::Arc<super::storage::Launch>>,
    launch_generation: Option<String>,
    // Fields drop in order. Release storage before the locks and reset gate.
    _lock: ProfileLock,
    // Never unlink this lock with the profile: queued openers may already hold
    // a descriptor to its inode. Open and deletion use the same stable lock.
    _lifecycle_lock: ProfileLock,
    // Shared through actual host reaping; reset holds the same inode exclusively.
    _reset_gate: ProfileLock,
}

/// Serializes a canonical chat's generations without creating a site-data
/// directory. Its stable inode also carries the terminal deletion fence.
pub(super) struct ChatLease {
    _lifecycle_lock: ProfileLock,
    _reset_gate: ProfileLock,
}

pub(super) fn acquire_chat(root: &Path, session_id: &str) -> Result<ChatLease, BrowserError> {
    if session_id.contains('\0') {
        return Err(unavailable());
    }
    let root = root_directory(root, true)?.ok_or_else(unavailable)?;
    let reset_gate = admission_gate(&root, false)?;
    let lifecycle_lock = lifecycle_lock(&root, session_id)?;
    if is_retired(&lifecycle_lock.0)? {
        return Err(BrowserError::NotOpen);
    }
    Ok(ChatLease {
        _lifecycle_lock: lifecycle_lock,
        _reset_gate: reset_gate,
    })
}

const ISOLATED: &str = "browser-isolated-v1";

pub(super) struct IsolatedRoot {
    pub(super) profiles: PathBuf,
    _slot: ProfileLock,
}

/// One fixed storage budget and one writer per account, including other Hosts.
pub(super) fn isolated_root(root: &Path) -> Result<IsolatedRoot, BrowserError> {
    let primary = root_directory(root, true)?.ok_or_else(unavailable)?;
    let data = primary.parent().ok_or_else(unavailable)?.join(ISOLATED);
    private_directory(&data)?;
    sync_directory(data.parent().ok_or_else(unavailable)?)?;
    let slot = lock_file(&data.join(".slot.lock")).map_err(|_| BrowserError::Busy)?;
    Ok(IsolatedRoot {
        profiles: data.join("browser-profiles"),
        _slot: slot,
    })
}

pub(super) fn acquire_shared(root: &Path) -> Result<Lease, BrowserError> {
    acquire_key(root, &shared_key(), false)
}

pub(super) fn acquire_recoverable_shared(root: &Path) -> Result<Lease, BrowserError> {
    acquire_key(root, &shared_key(), true)
}

// Only the explicit clean mode may use this second, fixed-size APFS volume.
// Its control, launch evidence, profile and scratch are all independent. Never
// retry recursively if this volume is itself fenced. The caller holds the
// canonical chat lease (and hence the shared reset gate) during admission.
pub(super) fn acquire_bounded(
    root: &Path,
    mode: super::BrowserProfileMode,
) -> Result<(Lease, bool), BrowserError> {
    match acquire_recoverable_shared(root) {
        Ok(lease) => Ok((lease, false)),
        Err(BrowserError::Unavailable(reason))
            if reason == WRITER_UNCONFIRMED && mode == super::BrowserProfileMode::Clean =>
        {
            let root = root_directory(root, false)?.ok_or_else(unavailable)?;
            let data = root.parent().ok_or_else(unavailable)?.join(CLEAN_RECOVERY);
            private_directory(&data)?;
            sync_directory(data.parent().ok_or_else(unavailable)?)?;
            let lease = acquire_recoverable_shared(&data.join("browser-profiles"))?;
            Ok((lease, true))
        }
        Err(error) => Err(error),
    }
}

pub(super) fn shared_key() -> String {
    key(SHARED_ACCOUNT)
}

#[cfg(test)]
pub(super) fn shared_directory(root: &Path) -> Result<PathBuf, BrowserError> {
    directory_key(root, &key(SHARED_ACCOUNT))
}

impl Lease {
    /// Persist before spawning any native writer. A crash must not release a
    /// profile merely because this process's flock descriptors disappeared.
    pub(super) fn begin_launch(&mut self) -> Result<&str, BrowserError> {
        use std::io::Write;
        if self.launch_generation.is_some() {
            return Err(unavailable());
        }
        let generation = uuid::Uuid::new_v4().to_string();
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        let mut marker = options
            .open(self.path.join(LAUNCH_ACTIVE))
            .map_err(|_| unavailable())?;
        marker
            .write_all(format!("{LAUNCH_MAGIC}{generation}\n").as_bytes())
            .and_then(|()| marker.sync_all())
            .map_err(|_| unavailable())?;
        sync_directory(&self.path)?;
        self.launch_generation = Some(generation);
        Ok(self.launch_generation.as_deref().unwrap())
    }

    /// This marker survives release of process-local descriptors. Native
    /// writer exit cannot be inferred from the Node process's wait status.
    pub(super) fn quarantine_writers(&self) -> Result<(), BrowserError> {
        self.begin_close()?;
        let marker = self.path.join(WRITER_EXIT_UNCONFIRMED);
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        match options.open(&marker) {
            Ok(file) => file.sync_all().map_err(|_| unavailable())?,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                let metadata = std::fs::symlink_metadata(&marker).map_err(|_| unavailable())?;
                if !metadata.is_file() || metadata.file_type().is_symlink() {
                    return Err(unavailable());
                }
                let mut options = std::fs::OpenOptions::new();
                options.read(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    options.custom_flags(libc::O_NOFOLLOW);
                }
                options
                    .open(&marker)
                    .and_then(|file| file.sync_all())
                    .map_err(|_| unavailable())?;
            }
            Err(_) => return Err(unavailable()),
        }
        sync_directory(&self.path)
    }

    // A forced fallback must never replay the checkpoint from before logout.
    // Keep the marker on any unconfirmed close; do not delete site data.
    pub(super) fn begin_close(&self) -> Result<(), BrowserError> {
        let marker = self.path.join(CLOSE_PENDING);
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        match options.open(&marker) {
            Ok(file) => file.sync_all().map_err(|_| unavailable()),
            // The same leased host may resume closing after caller cancellation.
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                let mut options = std::fs::OpenOptions::new();
                options.read(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    options.custom_flags(libc::O_NOFOLLOW);
                }
                options
                    .open(marker)
                    .and_then(|file| file.sync_all())
                    .map_err(|_| unavailable())
            }
            Err(_) => Err(unavailable()),
        }?;
        sync_directory(&self.path)
    }

    pub(super) fn finish_close(&self) -> Result<(), BrowserError> {
        // Called by the launch owner after its native close/group barrier.
        let marker = read_launch_marker(&self.path)?;
        if let Some(marker) = &marker {
            let generation = self.launch_generation.as_ref().ok_or_else(unavailable)?;
            if marker != &format!("{LAUNCH_MAGIC}{generation}\n")
                && !closed_launch(marker).is_some_and(|(closed, _)| closed == generation)
            {
                return Err(unavailable());
            }
        }
        clear_confirmed_close(&self.path, marker.is_some())
    }
}

fn read_launch_marker(path: &Path) -> Result<Option<String>, BrowserError> {
    use std::io::Read;
    #[cfg(not(unix))]
    match std::fs::symlink_metadata(path.join(LAUNCH_ACTIVE)) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Ok(metadata) if metadata.is_file() && !metadata.file_type().is_symlink() => {}
        _ => return Err(unavailable()),
    }
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let marker = match options.open(path.join(LAUNCH_ACTIVE)) {
        Ok(marker) => marker,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(unavailable()),
    };
    let metadata = marker.metadata().map_err(|_| unavailable())?;
    if !metadata.is_file() || metadata.len() > 128 {
        return Err(unavailable());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        if metadata.uid() != unsafe { libc::geteuid() }
            || metadata.permissions().mode() & 0o777 != 0o600
            || metadata.nlink() != 1
        {
            return Err(unavailable());
        }
    }
    let mut contents = String::new();
    marker
        .take(129)
        .read_to_string(&mut contents)
        .map_err(|_| unavailable())?;
    if contents.len() > 128 {
        return Err(unavailable());
    }
    Ok(Some(contents))
}

fn closed_launch(marker: &str) -> Option<(&str, i32)> {
    let (generation, evidence) = marker.strip_prefix(LAUNCH_MAGIC)?.split_once('\n')?;
    let id = uuid::Uuid::parse_str(generation).ok()?;
    if id.get_version_num() != 4
        || id.get_variant() != uuid::Variant::RFC4122
        || id.hyphenated().to_string() != generation
    {
        return None;
    }
    let group_text = evidence.strip_prefix(CLOSED_MAGIC)?.strip_suffix('\n')?;
    let group = group_text.parse::<i32>().ok()?;
    (group > 1 && group.to_string() == group_text).then_some((generation, group))
}

fn clear_confirmed_close(path: &Path, has_launch: bool) -> Result<(), BrowserError> {
    match std::fs::remove_file(path.join(CLOSE_PENDING)) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(unavailable()),
    }?;
    if has_launch {
        // Keep the launch evidence replayable until pending-close removal is
        // durable. A second crash between the unlinks can retry recovery.
        sync_directory(path)?;
        std::fs::remove_file(path.join(LAUNCH_ACTIVE)).map_err(|_| unavailable())?;
    }
    sync_directory(path)
}

fn recover_closed_launch(path: &Path) -> Result<(), BrowserError> {
    // These checks run under the stable reset/account locks, before preparing
    // or opening storage. Explicit quarantine always takes precedence.
    if !matches!(
        std::fs::symlink_metadata(path.join(WRITER_EXIT_UNCONFIRMED)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound
    ) {
        return Ok(());
    }
    let Ok(Some(marker)) = read_launch_marker(path) else {
        return Ok(());
    };
    let Some((_, group)) = closed_launch(&marker) else {
        return Ok(());
    };
    // The prior host durably recorded a successful close of the captured
    // native writer. Independently require its managed group to be gone.
    if super::managed_group_exit_confirmed(true, Some(group)) {
        clear_confirmed_close(path, true)?;
    }
    Ok(())
}

#[cfg(unix)]
pub(super) fn sync_directory(path: &Path) -> Result<(), BrowserError> {
    use std::os::unix::fs::OpenOptionsExt;
    #[cfg(test)]
    if let Some(probe) = DIRECTORY_SYNC_PROBE.with(|slot| {
        let mut slot = slot.borrow_mut();
        if slot.as_ref().is_some_and(|(target, _)| target == path) {
            slot.take().map(|(_, probe)| probe)
        } else {
            None
        }
    }) {
        probe();
    }
    #[cfg(test)]
    if DIRECTORY_SYNC_FAILURE.with(|target| target.borrow().as_deref() == Some(path)) {
        return Err(unavailable());
    }
    // A file fsync does not persist creation/removal of its directory entry.
    // Never confirm the fence (or its removal) if this barrier fails.
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)
        .and_then(|directory| directory.sync_all())
        .map_err(|_| unavailable())
}

#[cfg(not(unix))]
pub(super) fn sync_directory(_: &Path) -> Result<(), BrowserError> {
    Ok(())
}

fn unavailable() -> BrowserError {
    BrowserError::Unavailable("browser profile directory unavailable".into())
}

fn private_directory(path: &Path) -> Result<(), BrowserError> {
    #[cfg(unix)]
    let result = {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new().mode(0o700).create(path)
    };
    #[cfg(not(unix))]
    let result = std::fs::create_dir(path);
    match result {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(_) => return Err(unavailable()),
    }
    validate_private_directory(path)
}

fn validate_private_directory(path: &Path) -> Result<(), BrowserError> {
    let metadata = std::fs::symlink_metadata(path).map_err(|_| unavailable())?;
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return Err(unavailable());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        if metadata.permissions().mode() & 0o077 != 0
            || metadata.uid() != unsafe { libc::geteuid() }
        {
            return Err(unavailable());
        }
    }
    Ok(())
}

fn root_directory(root: &Path, create: bool) -> Result<Option<PathBuf>, BrowserError> {
    let parent = root.parent().ok_or_else(unavailable)?;
    let parent = match std::fs::canonicalize(parent) {
        Ok(parent) => parent,
        Err(error) if !create && error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(unavailable()),
    };
    let root = parent.join(root.file_name().ok_or_else(unavailable)?);
    if create {
        private_directory(&root)?;
    } else {
        match std::fs::symlink_metadata(&root) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(unavailable()),
            Ok(_) => validate_private_directory(&root)?,
        }
    }
    Ok(Some(root))
}

fn key(session_id: &str) -> String {
    Sha256::digest(session_id.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[cfg(test)]
pub(super) fn directory(root: &Path, session_id: &str) -> Result<PathBuf, BrowserError> {
    if session_id.contains('\0') {
        return Err(unavailable());
    }
    directory_key(root, &key(session_id))
}

fn directory_key(root: &Path, profile_key: &str) -> Result<PathBuf, BrowserError> {
    let root = root_directory(root, true)?.ok_or_else(unavailable)?;
    let profile = root.join(profile_key);
    private_directory(&profile)?;
    sync_directory(&root)?;
    std::fs::canonicalize(profile).map_err(|_| unavailable())
}

fn open_lock_file(lock_path: &Path) -> Result<std::fs::File, BrowserError> {
    if let Ok(metadata) = std::fs::symlink_metadata(lock_path) {
        if !metadata.is_file() || metadata.file_type().is_symlink() {
            return Err(unavailable());
        }
    }
    let mut options = std::fs::OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    let lock = options.open(lock_path).map_err(|_| unavailable())?;
    Ok(lock)
}

fn lock_file(lock_path: &Path) -> Result<ProfileLock, BrowserError> {
    let lock = open_lock_file(lock_path)?;
    fs2::FileExt::try_lock_exclusive(&lock).map_err(|_| unavailable())?;
    Ok(ProfileLock(lock))
}

// Closing a descriptor does not release a flock while a concurrent fork
// still holds its open file description. Wrap each successful acquisition
// immediately so validation failures also end the owner's lock.
struct ProfileLock(std::fs::File);

impl Drop for ProfileLock {
    fn drop(&mut self) {
        let _ = fs2::FileExt::unlock(&self.0);
    }
}

fn admission_gate(root: &Path, exclusive: bool) -> Result<ProfileLock, BrowserError> {
    let gate = open_lock_file(&root.join(RESET_GATE))?;
    if exclusive {
        fs2::FileExt::try_lock_exclusive(&gate).map_err(|_| unavailable())?;
    } else {
        fs2::FileExt::try_lock_shared(&gate).map_err(|_| unavailable())?;
    }
    let gate = ProfileLock(gate);
    gate.0.sync_all().map_err(|_| unavailable())?;
    sync_directory(root)?;
    sync_directory(root.parent().ok_or_else(unavailable)?)?;
    Ok(gate)
}

pub(super) struct ResetGate {
    primary: VolumeGate,
    recovery: Option<VolumeGate>,
    isolated: Option<VolumeGate>,
}

struct VolumeGate {
    root: PathBuf,
    storage: std::sync::Mutex<Option<super::storage::reset::Owner>>,
    // Drop last so even an unfinished storage owner is gone before admission.
    _admission: ProfileLock,
}

impl ResetGate {
    pub(super) fn finish_storage(&self) -> Result<(), BrowserError> {
        for extra in self.recovery.iter().chain(self.isolated.iter()) {
            purge_all(&extra.root)?;
        }
        for volume in self
            .recovery
            .iter()
            .chain(self.isolated.iter())
            .chain(std::iter::once(&self.primary))
        {
            let mut storage = volume.storage.lock().unwrap();
            if let Some(owner) = storage.as_mut() {
                owner.finish()?;
                *storage = None;
            }
        }
        Ok(())
    }
}

pub(super) fn begin_reset(root: &Path) -> Result<ResetGate, BrowserError> {
    let mut primary = lock_volume(root)?;
    let mut recovery = recovery_root(&primary.root)?
        .as_deref()
        .map(lock_volume)
        .transpose()?;
    let mut isolated = extra_root(&primary.root, ISOLATED)?
        .as_deref()
        .map(lock_volume)
        .transpose()?;
    // Check all writer domains before starting any reset journal.
    for volume in std::iter::once(&mut primary)
        .chain(recovery.iter_mut())
        .chain(isolated.iter_mut())
    {
        *volume.storage.get_mut().unwrap() = super::storage::reset::Owner::prepare(&volume.root)?;
    }
    Ok(ResetGate {
        primary,
        recovery,
        isolated,
    })
}

fn recovery_root(primary: &Path) -> Result<Option<PathBuf>, BrowserError> {
    extra_root(primary, CLEAN_RECOVERY)
}

fn extra_root(primary: &Path, name: &str) -> Result<Option<PathBuf>, BrowserError> {
    let data = primary.parent().ok_or_else(unavailable)?.join(name);
    match std::fs::symlink_metadata(&data) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(unavailable()),
        Ok(_) => {
            validate_private_directory(&data)?;
            Ok(Some(data.join("browser-profiles")))
        }
    }
}

/// A restarted desktop has no in-memory records of its predecessor's writers.
/// Check all admission gates and their durable fences without starting a
/// reset, preparing storage, or creating an unused profile root.
#[cfg(target_os = "macos")]
pub(super) fn verify_writer_shutdown(root: &Path) -> Result<(), BrowserError> {
    let lock_existing = |path: &Path| {
        root_directory(path, false)?
            .as_deref()
            .map(lock_volume)
            .transpose()
    };
    let _primary = lock_existing(root)?;
    for name in [CLEAN_RECOVERY, ISOLATED] {
        if let Some(secondary) = extra_root(root, name)? {
            let _secondary = lock_existing(&secondary)?;
        }
    }
    Ok(())
}

fn lock_volume(root: &Path) -> Result<VolumeGate, BrowserError> {
    let root = root_directory(root, true)?.ok_or_else(unavailable)?;
    let gate = admission_gate(&root, true)?;
    // Refuse before any canonical wipe, including a restart that lost the old
    // process's locks. This never clears an unknown writer's durable fence.
    for entry in std::fs::read_dir(&root).map_err(|_| unavailable())? {
        let entry = entry.map_err(|_| unavailable())?;
        if entry.file_name() == CEF_WRITER {
            return Err(BrowserError::Unavailable(WRITER_UNCONFIRMED.into()));
        }
        if entry.file_name() == LEASES || entry.file_name() == RESET_GATE {
            continue;
        }
        let name = entry.file_name();
        if !name.to_str().is_some_and(valid_key) {
            return Err(unavailable());
        }
        validate_private_directory(&entry.path())?;
        reject_unconfirmed_writers(&entry.path())?;
    }
    Ok(VolumeGate {
        _admission: gate,
        root,
        storage: std::sync::Mutex::new(None),
    })
}

fn reject_unconfirmed_writers(path: &Path) -> Result<(), BrowserError> {
    match std::fs::symlink_metadata(path.join(LAUNCH_ACTIVE)) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        _ => return Err(BrowserError::Unavailable(WRITER_UNCONFIRMED.into())),
    }
    match std::fs::symlink_metadata(path.join(WRITER_EXIT_UNCONFIRMED)) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        // Existing, malformed, linked or unreadable markers all fail closed.
        _ => Err(BrowserError::Unavailable(WRITER_UNCONFIRMED.into())),
    }
}

fn lifecycle_lock(root: &Path, session_id: &str) -> Result<ProfileLock, BrowserError> {
    lifecycle_lock_key(root, &key(session_id))
}

fn lifecycle_lock_key(root: &Path, profile_key: &str) -> Result<ProfileLock, BrowserError> {
    let locks = root.join(LEASES);
    private_directory(&locks)?;
    lock_file(&locks.join(format!("{profile_key}.lock")))
}

/// Metadata-only cleanup evidence. A missing ID must not mint a stable lock.
pub(super) fn has_evidence(root: &Path, session_id: &str) -> Result<bool, BrowserError> {
    let Some(root) = root_directory(root, false)? else {
        return Ok(false);
    };
    let path = root.join(key(session_id));
    match std::fs::symlink_metadata(&path) {
        Ok(_) => {
            validate_private_directory(&path)?;
            return Ok(true);
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return Err(unavailable()),
    }
    let leases = root.join(LEASES);
    match std::fs::symlink_metadata(&leases) {
        Ok(_) => validate_private_directory(&leases)?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(_) => return Err(unavailable()),
    }
    match std::fs::symlink_metadata(leases.join(format!("{}.lock", key(session_id)))) {
        Ok(meta) if meta.is_file() && !meta.file_type().is_symlink() => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        _ => Err(unavailable()),
    }
}

fn is_retired(lock: &std::fs::File) -> Result<bool, BrowserError> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = lock;
    file.seek(SeekFrom::Start(0)).map_err(|_| unavailable())?;
    let mut bytes = Vec::new();
    file.take((RETIRED.len() + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| unavailable())?;
    match bytes.as_slice() {
        [] => Ok(false),
        bytes if bytes == RETIRED => Ok(true),
        // Partial writes and unknown nonempty formats never reopen a profile.
        _ => Err(unavailable()),
    }
}

pub(super) fn acquire(root: &Path, session_id: &str) -> Result<Lease, BrowserError> {
    if session_id.contains('\0') {
        return Err(unavailable());
    }
    acquire_key(root, &key(session_id), false)
}

fn acquire_key(root: &Path, profile_key: &str, recover: bool) -> Result<Lease, BrowserError> {
    let root = root_directory(root, true)?.ok_or_else(unavailable)?;
    let reset_gate = admission_gate(&root, false)?;
    let lifecycle_lock = lifecycle_lock_key(&root, profile_key)?;
    if is_retired(&lifecycle_lock.0)? {
        return Err(BrowserError::NotOpen);
    }
    let path = directory_key(&root, profile_key)?;
    let lock = lock_file(&path.join(".bamboo-profile.lock"))?;
    if recover {
        recover_closed_launch(&path)?;
    }
    reject_unconfirmed_writers(&path)?;
    match std::fs::symlink_metadata(path.join(CLOSE_PENDING)) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        _ => return Err(unavailable()),
    }
    Ok(Lease {
        path,
        storage: None,
        launch_generation: None,
        _lock: lock,
        _lifecycle_lock: lifecycle_lock,
        _reset_gate: reset_gate,
    })
}

/// Purge only the derived chat directory, with no live owner. A pending-close
/// marker prevents replay, not deletion. Never create a missing profile here.
#[cfg(test)]
pub(super) fn remove(root: &Path, session_id: &str) -> Result<(), BrowserError> {
    remove_notifying(root, session_id, || {})
}

pub(super) fn remove_notifying(
    root: &Path,
    session_id: &str,
    retirement_persisted: impl FnOnce(),
) -> Result<(), BrowserError> {
    if session_id.contains('\0') {
        return Err(unavailable());
    }
    remove_key_notifying(root, &key(session_id), retirement_persisted)
}

fn valid_key(profile_key: &str) -> bool {
    profile_key.len() == 64
        && profile_key
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn remove_key_notifying(
    root: &Path,
    profile_key: &str,
    retirement_persisted: impl FnOnce(),
) -> Result<(), BrowserError> {
    use std::io::{Seek, SeekFrom, Write};
    if !valid_key(profile_key) {
        return Err(unavailable());
    }
    let root = root_directory(root, true)?.ok_or_else(unavailable)?;
    let path = root.join(profile_key);
    let lifecycle_lock = lifecycle_lock_key(&root, profile_key)?;
    // Hold the original inode before observing absence or writing the marker.
    // Existing/opening owners and preopened descriptors must still contend.
    let present = match std::fs::symlink_metadata(&path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(_) => return Err(unavailable()),
        Ok(_) => {
            validate_private_directory(&path)?;
            reject_unconfirmed_writers(&path)?;
            true
        }
    };
    let mut file = &lifecycle_lock.0;
    file.seek(SeekFrom::Start(0)).map_err(|_| unavailable())?;
    // Never unlink, rename or clear the lease inode. A partial marker is also
    // fail-closed; authorized cleanup can complete it on the same inode.
    file.write_all(RETIRED).map_err(|_| unavailable())?;
    file.sync_all().map_err(|_| unavailable())?;
    sync_directory(&root.join(LEASES))?;
    if present {
        let _profile_lock = lock_file(&path.join(".bamboo-profile.lock"))?;
        std::fs::remove_dir_all(path).map_err(|_| unavailable())?;
    }
    // Include the containing entries if this known terminal Session never
    // opened Chromium and its profile/lease containers were just created.
    sync_directory(&root)?;
    sync_directory(root.parent().ok_or_else(unavailable)?)?;
    retirement_persisted();
    Ok(())
}

/// Greenfield reset covers actual profile/lease keys, including closed and
/// orphaned state. Never treat a filename as a Session ID and hash it twice.
/// Preserve every stable lease inode for old/preopened descriptors.
pub(super) fn purge_all(root: &Path) -> Result<(), BrowserError> {
    let Some(root) = root_directory(root, false)? else {
        return Ok(());
    };
    let mut keys = std::collections::BTreeSet::new();
    for entry in std::fs::read_dir(&root).map_err(|_| unavailable())? {
        let entry = entry.map_err(|_| unavailable())?;
        if entry.file_name() == RESET_GATE {
            let kind = entry.file_type().map_err(|_| unavailable())?;
            if !kind.is_file() || kind.is_symlink() {
                return Err(unavailable());
            }
        } else if entry.file_name() == LEASES {
            validate_private_directory(&entry.path())?;
            for lease in std::fs::read_dir(entry.path()).map_err(|_| unavailable())? {
                let lease = lease.map_err(|_| unavailable())?;
                let name = lease.file_name();
                let profile_key = name
                    .to_str()
                    .and_then(|s| s.strip_suffix(".lock"))
                    .ok_or_else(unavailable)?;
                let kind = lease.file_type().map_err(|_| unavailable())?;
                if !valid_key(profile_key) || !kind.is_file() || kind.is_symlink() {
                    return Err(unavailable());
                }
                keys.insert(profile_key.to_string());
            }
        } else {
            let name = entry.file_name();
            let profile_key = name.to_str().ok_or_else(unavailable)?;
            if !valid_key(profile_key) {
                return Err(unavailable());
            }
            validate_private_directory(&entry.path())?;
            keys.insert(profile_key.to_string());
        }
    }
    for profile_key in keys {
        if profile_key == key(SHARED_ACCOUNT) {
            // The reset gate has excluded every owner. Keep the stable lock
            // inode empty: an account reset is not a permanently deleted chat.
            let _lifecycle_lock = lifecycle_lock_key(&root, &profile_key)?;
            let path = root.join(&profile_key);
            match std::fs::symlink_metadata(&path) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return Err(unavailable()),
                Ok(_) => {
                    validate_private_directory(&path)?;
                    reject_unconfirmed_writers(&path)?;
                    let _profile_lock = lock_file(&path.join(".bamboo-profile.lock"))?;
                    std::fs::remove_dir_all(&path).map_err(|_| unavailable())?;
                    sync_directory(&root)?;
                }
            }
        } else {
            remove_key_notifying(&root, &profile_key, || {})?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "macos")]
    #[test]
    fn native_exit_refuses_live_leases_and_persisted_fences_on_either_volume() {
        for clean in [false, true] {
            let home = tempfile::tempdir().unwrap();
            let root = home.path().join("browser-profiles");
            let data = home.path().join(CLEAN_RECOVERY);
            let active = if clean {
                private_directory(&data).unwrap();
                data.join("browser-profiles")
            } else {
                root.clone()
            };
            let lease = acquire_shared(&active).unwrap();
            assert!(verify_writer_shutdown(&root).is_err());
            drop(lease);
            verify_writer_shutdown(&root).unwrap();
            let mut lease = acquire_shared(&active).unwrap();
            lease.begin_launch().unwrap();
            lease.quarantine_writers().unwrap();
            let path = lease.path.clone();
            drop(lease);
            assert!(verify_writer_shutdown(&root).is_err());
            assert!(path.join(LAUNCH_ACTIVE).is_file());
            assert!(path.join(WRITER_EXIT_UNCONFIRMED).is_file());
            assert!(!home.path().join("browser-storage-v1").exists());
            assert!(!data.join("browser-storage-v1").exists());
        }
    }

    #[cfg(unix)]
    #[test]
    fn only_explicit_clean_can_use_a_separate_bounded_volume_after_writer_quarantine() {
        use super::super::BrowserProfileMode::{Clean, Shared};

        let home = tempfile::tempdir().unwrap();
        let root = home.path().join("profiles");
        let recovery = home.path().join(CLEAN_RECOVERY);
        let (mut account, alternate) = acquire_bounded(&root, Clean).unwrap();
        assert!(!alternate);
        let generation = account.begin_launch().unwrap().to_owned();
        account.quarantine_writers().unwrap();
        let control = account.path.clone();
        // A live owner or other lock failure is not a recovery signal.
        assert!(acquire_bounded(&root, Clean).is_err());
        drop(account);
        assert!(acquire_bounded(&root, Shared).is_err());
        assert!(!recovery.exists());

        let (mut clean, alternate) = acquire_bounded(&root, Clean).unwrap();
        assert!(alternate);
        assert!(clean.path.starts_with(recovery.canonicalize().unwrap()));
        assert!(begin_reset(&root).is_err());
        assert!(acquire_bounded(&root, Shared).is_err());
        assert!(acquire_bounded(&root, Clean).is_err());
        clean.begin_launch().unwrap();
        clean.quarantine_writers().unwrap();
        drop(clean);
        // A second uncertain writer must not allocate a third volume.
        assert!(acquire_bounded(&root, Clean).is_err());
        assert!(!recovery.join(CLEAN_RECOVERY).exists());
        assert!(control.join(WRITER_EXIT_UNCONFIRMED).is_file());
        assert!(control.join(CLOSE_PENDING).is_file());
        assert_eq!(
            read_launch_marker(&control).unwrap().unwrap(),
            format!("{LAUNCH_MAGIC}{generation}\n")
        );
    }

    #[cfg(unix)]
    #[test]
    fn reset_excludes_live_recovery_owners_and_purges_their_closed_controls() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path().join("profiles");
        let data = home.path().join(CLEAN_RECOVERY);
        private_directory(&data).unwrap();
        let recovery = data.join("browser-profiles");
        let lease = acquire_shared(&recovery).unwrap();
        let control = lease.path.clone();
        assert!(begin_reset(&root).is_err());
        drop(lease);
        let gate = begin_reset(&root).unwrap();
        assert!(acquire_shared(&recovery).is_err());
        gate.finish_storage().unwrap();
        assert!(!control.exists());
        drop(gate);
        assert!(acquire_shared(&recovery).is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn recovery_never_follows_a_link_to_another_account() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path().join("profiles");
        let account = acquire_shared(&root).unwrap();
        account.quarantine_writers().unwrap();
        drop(account);
        let other = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(other.path(), home.path().join(CLEAN_RECOVERY)).unwrap();
        assert!(acquire_bounded(&root, super::super::BrowserProfileMode::Clean).is_err());
        assert_eq!(std::fs::read_dir(other.path()).unwrap().count(), 0);
    }

    #[cfg(unix)]
    #[test]
    fn dropped_profile_lease_releases_inherited_descriptors_and_preserves_sibling() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("profiles");
        let lease = acquire(&root, "chat-a").unwrap();
        let sibling = acquire(&root, "chat-b").unwrap();
        // A concurrent fork retains these open file descriptions until exec.
        let inherited = [
            lease._lock.0.try_clone().unwrap(),
            lease._lifecycle_lock.0.try_clone().unwrap(),
            lease._reset_gate.0.try_clone().unwrap(),
        ];
        drop(lease);
        drop(acquire(&root, "chat-a").expect("the original owner has released its profile"));
        assert!(acquire(&root, "chat-b").is_err());
        assert!(begin_reset(&root).is_err());
        drop(sibling);
        assert!(begin_reset(&root).is_ok());
        drop(inherited);
    }

    #[test]
    fn host_reconnect_does_not_clear_an_external_cef_writer_or_permit_reset() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("profiles");
        let lease = acquire_shared(&root).unwrap();
        let marker = root.join(CEF_WRITER);
        std::fs::write(&marker, b"test boot").unwrap();
        drop(lease);
        // A replacement Host may reconnect to the same desktop. Its own
        // clean exit cannot vouch for the separately owned profile writer.
        drop(acquire_recoverable_shared(&root).unwrap());
        assert!(matches!(
            begin_reset(&root),
            Err(BrowserError::Unavailable(reason)) if reason == WRITER_UNCONFIRMED
        ));
        assert_eq!(std::fs::read(&marker).unwrap(), b"test boot");
        std::fs::remove_file(marker).unwrap();
        assert!(begin_reset(&root).is_ok());
    }

    #[test]
    fn active_launch_survives_lost_locks_and_blocks_reopen_delete_and_reset() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("profiles");
        let mut lease = acquire_shared(&root).unwrap();
        let generation = lease.begin_launch().unwrap().to_owned();
        let path = lease.path.clone();
        assert_eq!(
            std::fs::read_to_string(path.join(LAUNCH_ACTIVE)).unwrap(),
            format!("{LAUNCH_MAGIC}{generation}\n")
        );
        drop(lease); // Models process-local lock loss, not a clean writer exit.
        assert!(acquire_shared(&root).is_err());
        assert!(acquire_recoverable_shared(&root).is_err());
        assert!(remove_key_notifying(&root, &shared_key(), || panic!("not retired")).is_err());
        assert!(begin_reset(&root).is_err());
        assert!(path.join(LAUNCH_ACTIVE).is_file());
    }

    #[cfg(unix)]
    #[test]
    fn restart_recovers_a_recorded_close_only_after_its_group_exits() {
        use std::os::unix::process::CommandExt;
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("profiles");
        let mut lease = acquire_shared(&root).unwrap();
        let path = lease.path.clone();
        let generation = lease.begin_launch().unwrap().to_owned();
        lease.begin_close().unwrap();
        let marker = path.join(LAUNCH_ACTIVE);
        let mut old_host = std::process::Command::new("/bin/sleep")
            .arg("30")
            .process_group(0)
            .spawn()
            .unwrap();
        let evidence = format!(
            "{LAUNCH_MAGIC}{generation}\n{CLOSED_MAGIC}{}\n",
            old_host.id()
        );
        std::fs::write(&marker, &evidence).unwrap();
        drop(lease);

        let while_host_alive = acquire_recoverable_shared(&root);
        old_host.kill().unwrap();
        old_host.wait().unwrap();
        assert!(while_host_alive.is_err());
        assert_eq!(std::fs::read_to_string(&marker).unwrap(), evidence);
        assert!(begin_reset(&root).is_err());

        // The durable quarantine is stronger than a recorded close.
        let quarantine = path.join(WRITER_EXIT_UNCONFIRMED);
        std::fs::File::create(&quarantine).unwrap();
        assert!(acquire_recoverable_shared(&root).is_err());
        std::fs::remove_file(quarantine).unwrap();

        let recovered = acquire_recoverable_shared(&root).unwrap();
        assert!(!marker.exists());
        assert!(!path.join(CLOSE_PENDING).exists());
        drop(recovered);
        assert!(acquire_shared(&root).is_ok());
    }

    #[test]
    fn incomplete_or_invalid_close_evidence_keeps_the_launch_fence() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("profiles");
        let mut lease = acquire_shared(&root).unwrap();
        let generation = lease.begin_launch().unwrap().to_owned();
        let marker = lease.path.join(LAUNCH_ACTIVE);
        drop(lease);
        for suffix in [
            "BAMBOO_BROWSER_CLOSED_V1\n123",
            "BAMBOO_BROWSER_CLOSED_V1\n-1\n",
            "BAMBOO_BROWSER_CLOSED_V1\n00123\n",
            "BAMBOO_BROWSER_CLOSED_V1\n123\nextra",
        ] {
            let evidence = format!("{LAUNCH_MAGIC}{generation}\n{suffix}");
            std::fs::write(&marker, &evidence).unwrap();
            assert!(acquire_recoverable_shared(&root).is_err());
            assert_eq!(std::fs::read_to_string(&marker).unwrap(), evidence);
        }
    }

    #[test]
    fn only_the_same_lease_can_clear_its_exact_launch_generation() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("profiles");
        let mut lease = acquire_shared(&root).unwrap();
        let generation = lease.begin_launch().unwrap().to_owned();
        assert!(lease.begin_launch().is_err());
        let marker = lease.path.join(LAUNCH_ACTIVE);
        std::fs::write(&marker, b"unknown generation\n").unwrap();
        assert!(lease.finish_close().is_err());
        assert!(marker.exists());
        std::fs::write(&marker, format!("{LAUNCH_MAGIC}{generation}\n")).unwrap();
        lease.finish_close().unwrap();
        lease.finish_close().unwrap(); // A directory-barrier retry is idempotent.
        assert!(!marker.exists());
        drop(lease);
        assert!(acquire_shared(&root).is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn failed_launch_directory_barrier_preserves_a_fence_for_the_next_process() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("profiles");
        let mut lease = acquire_shared(&root).unwrap();
        let path = lease.path.clone();
        DIRECTORY_SYNC_FAILURE.with(|target| *target.borrow_mut() = Some(path.clone()));
        let result = lease.begin_launch();
        DIRECTORY_SYNC_FAILURE.with(|target| *target.borrow_mut() = None);
        assert!(result.is_err());
        drop(lease);
        assert!(path.join(LAUNCH_ACTIVE).is_file());
        assert!(acquire_shared(&root).is_err());
        assert!(begin_reset(&root).is_err());
    }

    #[test]
    fn shared_account_namespace_survives_chat_retirement_and_rejects_reserved_ids() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("profiles");
        let owner = acquire_shared(&root).unwrap();
        let sentinel = owner.path.join("synthetic-account-data");
        std::fs::write(&sentinel, b"synthetic account state").unwrap();
        assert_eq!(shared_directory(&root).unwrap(), owner.path);
        let chat = acquire_chat(&root, "canonical-chat").unwrap();
        assert!(remove_notifying(&root, "canonical-chat", || {}).is_err());
        // A fork can keep this file description alive after the chat closes.
        #[cfg(unix)]
        let _inherited = chat._lifecycle_lock.0.try_clone().unwrap();
        drop(chat);
        remove_notifying(&root, "canonical-chat", || {}).unwrap();
        assert!(matches!(
            acquire_chat(&root, "canonical-chat"),
            Err(BrowserError::NotOpen)
        ));
        assert!(remove_notifying(&root, SHARED_ACCOUNT, || {}).is_err());
        assert!(acquire_chat(&root, SHARED_ACCOUNT).is_err());
        assert_eq!(std::fs::read(sentinel).unwrap(), b"synthetic account state");
    }

    #[test]
    fn explicit_account_reset_keeps_the_key_reopenable_and_the_stable_lock() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("profiles");
        let owner = acquire_shared(&root).unwrap();
        let path = owner.path.clone();
        let stable = root.join(LEASES).join(format!(
            "{}.lock",
            path.file_name().unwrap().to_str().unwrap()
        ));
        let before = std::fs::metadata(&stable).unwrap();
        drop(owner);
        let reset = begin_reset(&root).unwrap();
        purge_all(&root).unwrap();
        assert!(!path.exists());
        drop(reset);
        let reopened = acquire_shared(&root).unwrap();
        assert_eq!(reopened.path, path);
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let after = std::fs::metadata(stable).unwrap();
            assert_eq!((before.dev(), before.ino()), (after.dev(), after.ino()));
        }
        #[cfg(not(unix))]
        let _ = before;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_clean_physical_exit_keeps_its_lease_until_the_directory_barrier_recovers() {
        struct ClearFault;
        impl Drop for ClearFault {
            fn drop(&mut self) {
                DIRECTORY_SYNC_FAILURE.with(|fault| *fault.borrow_mut() = None);
            }
        }
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("profiles");
        let lease = acquire_shared(&root).unwrap();
        let path = lease.path.clone();
        let mut command = tokio::process::Command::new("/bin/cat");
        command
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .kill_on_drop(true)
            .process_group(0);
        let manager = super::super::BrowserManager::with_fixture_profile_root(root.clone());
        let session = super::super::BrowserSession::from_child_tracked(
            command.spawn().unwrap(),
            None,
            &manager.lifecycle,
        )
        .unwrap();
        *session.profile_lease.lock().unwrap() = Some(lease);
        session
            .begin_retirement("synthetic directory barrier")
            .unwrap();
        let fault = ClearFault;
        DIRECTORY_SYNC_FAILURE.with(|target| *target.borrow_mut() = Some(path));
        session.terminate("synthetic directory barrier").await;
        assert!(session.reaped.load(std::sync::atomic::Ordering::Acquire));
        assert!(!session
            .close_confirmed
            .load(std::sync::atomic::Ordering::Acquire));
        assert!(
            session.profile_lease.lock().unwrap().is_some(),
            "unlink without its directory barrier released the lease"
        );
        assert!(!*session.cleanup.done.borrow());
        assert!(acquire_shared(&root).is_err());
        // A manager must not wait on this deliberately unsettled cleanup
        // notification after its bounded stop already reported failure.
        manager
            .sessions
            .lock()
            .await
            .insert("synthetic-barrier-owner".into(), session.clone());
        let shutdown =
            tokio::time::timeout(std::time::Duration::from_millis(500), manager.shutdown()).await;
        drop(fault);
        session
            .terminate("synthetic directory barrier recovered")
            .await;
        assert!(session
            .close_confirmed
            .load(std::sync::atomic::Ordering::Acquire));
        assert!(session.profile_lease.lock().unwrap().is_none());
        assert!(*session.cleanup.done.borrow());
        // Drain the same owner on RED too, before reporting the timeout.
        manager.shutdown().await;
        assert!(
            shutdown.is_ok(),
            "shutdown waited forever for a failed directory barrier"
        );
        assert!(acquire_shared(&root).is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn profile_creation_and_reuse_require_the_parent_directory_barrier() {
        struct ClearFault;
        impl Drop for ClearFault {
            fn drop(&mut self) {
                DIRECTORY_SYNC_FAILURE.with(|target| *target.borrow_mut() = None);
            }
        }
        let temporary = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(temporary.path())
            .unwrap()
            .join("profiles");
        private_directory(&root).unwrap();
        let sibling = root.join("synthetic-unrelated-state");
        std::fs::write(&sibling, b"preserve existing data").unwrap();
        let fault = ClearFault;
        DIRECTORY_SYNC_FAILURE.with(|target| *target.borrow_mut() = Some(root.clone()));
        let created = directory(&root, "profile-parent-barrier");
        let reused = directory(&root, "profile-parent-barrier");
        drop(fault);
        assert!(root.join(key("profile-parent-barrier")).is_dir());
        assert_eq!(std::fs::read(sibling).unwrap(), b"preserve existing data");
        assert!(
            created.is_err(),
            "profile creation returned before its parent directory barrier"
        );
        assert!(
            reused.is_err(),
            "profile reuse must confirm the parent after an earlier failed barrier"
        );
        assert!(directory(&root, "profile-parent-barrier").is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn close_fence_creation_and_reuse_require_the_directory_barrier() {
        use std::os::unix::fs::PermissionsExt;
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("profiles");
        let lease = acquire(&root, "chat").unwrap();
        // Write/search permits creating and syncing the marker itself, but
        // opening its containing directory for the durability barrier fails.
        std::fs::set_permissions(&lease.path, std::fs::Permissions::from_mode(0o300)).unwrap();
        let created = lease.begin_close();
        let marker_exists = lease.path.join(CLOSE_PENDING).is_file();
        let reused = lease.begin_close();
        std::fs::set_permissions(&lease.path, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(
            marker_exists,
            "fixture must create the marker before the barrier fails"
        );
        assert!(
            created.is_err(),
            "file fsync alone cannot confirm a durable close fence"
        );
        assert!(
            reused.is_err(),
            "an existing marker still needs its directory barrier"
        );
        lease.begin_close().unwrap();
        lease.finish_close().unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn close_fence_removal_and_absence_require_the_directory_barrier() {
        use std::os::unix::fs::PermissionsExt;
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("profiles");
        let lease = acquire(&root, "chat").unwrap();
        lease.begin_close().unwrap();
        std::fs::set_permissions(&lease.path, std::fs::Permissions::from_mode(0o300)).unwrap();
        let removed = lease.finish_close();
        let marker_absent = !lease.path.join(CLOSE_PENDING).exists();
        let absent = lease.finish_close();
        std::fs::set_permissions(&lease.path, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(
            marker_absent,
            "fixture must unlink the marker before the barrier fails"
        );
        assert!(
            removed.is_err(),
            "unlink alone cannot confirm a durable clean close"
        );
        assert!(
            absent.is_err(),
            "retry must also confirm the directory entry is durable"
        );
        lease.finish_close().unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn profile_removal_and_absence_require_the_parent_directory_barrier() {
        use std::os::unix::fs::PermissionsExt;
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("profiles");
        let lease = acquire(&root, "chat").unwrap();
        let path = lease.path.clone();
        std::fs::write(path.join("Cookies"), b"synthetic state").unwrap();
        drop(lease);
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o300)).unwrap();
        let removed = remove(&root, "chat");
        let profile_absent = !path.exists();
        let absent = remove(&root, "chat");
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(
            profile_absent,
            "fixture must remove the profile before the barrier fails"
        );
        assert!(
            removed.is_err(),
            "profile unlink alone cannot confirm durable removal"
        );
        assert!(
            absent.is_err(),
            "retry must still sync the parent of an absent profile"
        );
        remove(&root, "chat").unwrap();
    }

    #[test]
    fn same_chat_reuses_its_profile_and_other_chats_are_separate() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("browser-profiles");
        let a = directory(&root, "chat-a").unwrap();
        assert_eq!(a, directory(&root, "chat-a").unwrap());
        assert_ne!(a, directory(&root, "chat-b").unwrap());
        let hostile = directory(&root, "../../another-profile").unwrap();
        let canonical_root = std::fs::canonicalize(&root).unwrap();
        assert_eq!(hostile.parent(), Some(canonical_root.as_path()));
        assert_eq!(hostile.file_name().unwrap().len(), 64);
    }

    #[cfg(unix)]
    #[test]
    fn profile_root_symlink_is_rejected_without_touching_its_target() {
        let temporary = tempfile::tempdir().unwrap();
        let target = temporary.path().join("outside");
        std::fs::create_dir(&target).unwrap();
        let root = temporary.path().join("browser-profiles");
        std::os::unix::fs::symlink(&target, &root).unwrap();
        assert!(directory(&root, "chat").is_err());
        assert_eq!(std::fs::read_dir(&target).unwrap().count(), 0);
    }

    #[test]
    fn one_profile_has_one_live_owner_and_other_profiles_remain_available() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("browser-profiles");
        let owner = acquire(&root, "chat-a").unwrap();
        assert!(acquire(&root, "chat-a").is_err());
        let other = acquire(&root, "chat-b").unwrap();
        assert_ne!(owner.path, other.path);
        drop(owner);
        assert!(acquire(&root, "chat-a").is_ok());
    }
}

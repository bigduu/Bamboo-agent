//! Explicit storage leases; no engine consumer opts in through this module.
use super::*;
use bamboo_domain::{
    SessionInboxAdministrationPrincipal, SessionInboxConsumerId, SessionInboxDeadLetterInspection,
    SessionInboxFailureOutcome, SessionInboxFailureReport, SessionInboxLeaseInspection,
    SessionInboxLeaseRequest, SessionInboxLeaseToken, SessionInboxOwnedClaim, SessionInboxReceipt,
    SessionInboxWakeCandidate, SessionInboxWakeReadiness, SessionMcpTaskCompletion,
    SessionMessageId,
};
use chrono::DateTime;
use serde::{Deserialize, Serialize};

pub(super) const LEASE_KEY: &str = "session_inbox_lease";
const OWNED_KIND: &str = "session_envelope_owned_v3";
const DEAD_LETTER_DIR: &str = "dead";
const MAX_EXPLICIT_FAILURES: u32 = 3;
const ACTOR_INPUT_LEASE: chrono::Duration = chrono::Duration::seconds(5);

#[derive(Clone, Copy)]
pub(super) enum CoordinatorGrant {
    Activate(SessionActivationPolicy),
    DeferChildOutcome { allow_new: bool },
}

#[derive(Clone)]
pub(super) enum InputFilter {
    Ordinary,
    ScopedControl,
    Interjection,
    WorkDispatch(SessionMessageId),
    WorkPeer(String),
}

impl InputFilter {
    fn accepts(
        &self,
        envelope: &SessionMessageEnvelope,
        body: &serde_json::Value,
        intent: Option<&SessionInboxActivationIntent>,
    ) -> bool {
        match self {
            Self::Ordinary => !bamboo_domain::is_scoped_loop_control(envelope),
            Self::ScopedControl => bamboo_domain::is_scoped_loop_control(envelope),
            Self::Interjection => envelope.is_round_guidance(),
            Self::WorkDispatch(expected) => {
                &envelope.id == expected
                    && intent
                        .and_then(SessionInboxActivationIntent::supervised_root_origin)
                        .is_some_and(|origin| origin.matches_input_envelope(envelope))
            }
            Self::WorkPeer(binding) => {
                envelope.kind == bamboo_domain::SessionMessageKind::PeerMessage
                    && envelope.thread_id.is_some()
                    && intent.is_some_and(|intent| {
                        intent.is_queue_only() && intent.expected_run_id().is_none()
                    })
                    && body
                        .get(WORK_PEER_BINDING)
                        .and_then(serde_json::Value::as_str)
                        == Some(binding.as_str())
            }
        }
    }
}

pub(crate) struct LockedInput {
    pub(crate) envelope: SessionMessageEnvelope,
    pub(crate) intent: Option<SessionInboxActivationIntent>,
    pub(crate) message_policy: Option<SessionActivationPolicy>,
    pub(crate) work_peer_binding: Option<String>,
}

pub(super) enum LeaseTiming<'a> {
    Absolute(&'a SessionInboxLeaseRequest),
    ActorInput {
        consumer: &'a SessionInboxConsumerId,
        selected: Option<&'a mut Option<SessionInboxReceipt>>,
    },
}

pub(super) fn lease_job_error(
    error: std::io::Error,
    describe: impl FnOnce(std::io::Error) -> String,
) -> SessionInboxError {
    if SessionInboxError::is_owned_lease_expired(&error) {
        SessionInboxError::OwnedLeaseExpired
    } else {
        SessionInboxError::Storage(describe(error))
    }
}

/// Tombstone comparisons are bounded by the same order of magnitude as
/// transports themselves, so a replay check can never read unbounded evidence.
const MAX_CANCEL_BYTES: usize = 8 * 1024 * 1024;
const RETRY_BASE_MILLIS: u64 = 30_000;
const RETRY_MAX_MILLIS: u64 = 300_000;

/// Stable per-envelope jitter spreads retries without depending on process
/// hash seeds or changing the deadline when a failed claim is inspected again.
pub(super) fn retry_delay(
    id: &SessionMessageId,
    generation: u64,
    failure_count: u32,
) -> chrono::Duration {
    let power = failure_count.saturating_sub(1).min(16);
    let exponential = RETRY_BASE_MILLIS
        .saturating_mul(1_u64 << power)
        .min(RETRY_MAX_MILLIS);
    let jitter_limit = (exponential / 4).min(RETRY_MAX_MILLIS - exponential);
    let mut digest = Sha256::new();
    digest.update(b"session-inbox-owned-retry-v1");
    digest.update(id.as_str().as_bytes());
    digest.update(generation.to_be_bytes());
    digest.update(failure_count.to_be_bytes());
    let bytes = digest.finalize();
    let jitter =
        u64::from_be_bytes(bytes[..8].try_into().expect("SHA-256 prefix")) % (jitter_limit + 1);
    chrono::Duration::milliseconds((exponential + jitter) as i64)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StoredLease {
    version: u32,
    token: SessionInboxLeaseToken,
    policy: SessionActivationPolicy,
    #[serde(default)]
    failure_count: u32,
    /// Missing on pre-dead-letter v3 transports; their epoch counted only
    /// expiration reclaims, so the legacy value is epoch - 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reclaim_count: Option<u64>,
    #[serde(default)]
    manual_retry_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_error_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retry_after: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dead_lettered_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retry_requested_at: Option<DateTime<Utc>>,
}

impl StoredLease {
    #[cfg(any(test, feature = "test-utils"))]
    pub(super) fn effective_policy_for_testing(&self) -> SessionActivationPolicy {
        self.policy
    }

    #[cfg(feature = "test-utils")]
    pub(super) fn expires_at_for_testing(&self) -> DateTime<Utc> {
        self.token.expires_at
    }

    /// Structural evidence only. Retirement does not mint or renew a lease.
    pub(super) fn matches_transport_name(&self, generation: u64, name: &str) -> bool {
        FileSessionInbox::owned_name(generation, &self.token) == name
            && self.policy == SessionActivationPolicy::RespectSpecificWait
    }

    fn reclaim_count(&self) -> u64 {
        self.reclaim_count.unwrap_or(self.token.epoch - 1)
    }

    pub(super) fn from_value(value: &serde_json::Value) -> Result<Option<Self>, SessionInboxError> {
        let Some(raw) = value.get(LEASE_KEY) else {
            return Ok(None);
        };
        let lease: Self =
            serde_json::from_value(raw.clone()).map_err(|_| invalid("invalid Inbox lease"))?;
        lease.validate()?;
        Ok(Some(lease))
    }

    /// Parse directly from the physical JSON so duplicate nested keys cannot
    /// be folded into a `Value` before the lease is checked.
    pub(super) fn from_raw(raw: &serde_json::value::RawValue) -> Result<Self, SessionInboxError> {
        let lease: Self =
            serde_json::from_str(raw.get()).map_err(|_| invalid("invalid Inbox lease"))?;
        lease.validate()?;
        Ok(lease)
    }

    fn validate(&self) -> Result<(), SessionInboxError> {
        if self.version != 1
            || self.token.epoch == 0
            || self.token.consumer.as_str().is_empty()
            || self.token.consumer.as_str().len() > 128
            || uuid::Uuid::parse_str(&self.token.incarnation).is_err()
            || self.failure_count > MAX_EXPLICIT_FAILURES
            || self
                .reclaim_count
                .is_some_and(|count| count >= self.token.epoch)
            || self.manual_retry_count >= self.token.epoch
            || self.last_error_code.as_ref().is_some_and(|code| {
                code.is_empty()
                    || code.len() > 64
                    || !code.bytes().all(|byte| {
                        byte.is_ascii_lowercase()
                            || byte.is_ascii_digit()
                            || matches!(byte, b'_' | b'-' | b'.')
                    })
            })
            || (self.failure_count > 0 && self.last_error_code.is_none())
            || (self.retry_after.is_some() && self.dead_lettered_at.is_some())
            || (self.retry_requested_at.is_some() && self.dead_lettered_at.is_none())
        {
            return Err(invalid("invalid Inbox lease"));
        }
        Ok(())
    }

    fn same_identity(&self, token: &SessionInboxLeaseToken) -> bool {
        self.token.consumer == token.consumer
            && self.token.epoch == token.epoch
            && self.token.incarnation == token.incarnation
            && self.token.expires_at == token.expires_at
    }

    pub(super) fn same_optional_identity(left: Option<&Self>, right: Option<&Self>) -> bool {
        match (left, right) {
            (None, None) => true,
            (Some(left), Some(right)) => {
                left.same_identity(&right.token) && left.policy == right.policy
            }
            _ => false,
        }
    }
}

fn invalid(message: &str) -> SessionInboxError {
    SessionInboxError::InvalidClaim(message.into())
}

// Field order releases Inbox FD, process, then the complete original authority
// (reverse sorted Sessions, Task and lifecycle for Supervisor followups).
pub(crate) enum InboxAuthority {
    Lifecycle {
        _guard: crate::v2::SessionLifecycleReadGuard,
    },
    Actor {
        _guard: Arc<crate::v2::ActorInputGuards>,
    },
    Root {
        _guard: Arc<crate::v2::DefaultWriterPhysicalGuards>,
    },
    TaskRetry {
        _guard: Arc<crate::v2::DefaultWriterPhysicalGuards>,
    },
    Supervisor {
        _guard: crate::v2::SupervisorFollowupGuard,
    },
    CurrentSupervisor {
        _guard: Box<crate::v2::CurrentUserTargetGuard>,
    },
    SupervisedRootOutcome {
        _guard: Arc<crate::v2::CurrentUserTargetGuard>,
        inbox_dir: PathBuf,
    },
    Peer {
        _guard: crate::v2::PeerDeliveryGuard,
    },
    Observer {
        _guard: Arc<crate::v2::ObserverNoticeAuthority>,
    },
    ObserverRootOutcomeRead {
        _guard: Arc<crate::v2::ObserverRootOutcomeAuthority>,
        inbox_dir: PathBuf,
    },
    ObserverSupervisorReceipt {
        _guard: Arc<crate::v2::ObserverNoticeAuthority>,
        inbox_dir: PathBuf,
    },
    HostScoped {
        // Boxed like `CurrentSupervisor` above: these guard sets are far larger
        // than the other variants and would otherwise size every enum value.
        _guard: Box<crate::v2::host_session_scope::HostScopedDeliveryGuards>,
    },
    ProjectNotice {
        _guard: Box<crate::v2::ProjectPeerDeliveryGuard>,
    },
    ProjectPeer {
        _guard: Box<crate::v2::ProjectPeerDeliveryGuard>,
    },
    HostCreation {
        _guard: Box<crate::v2::host_root_create::HostCreatedRootDeliveryGuards>,
    },
    Unscoped {
        _guard: crate::v2::host_session_scope::LegacySessionDeliveryGuards,
    },
}
struct OwnedScope {
    _process: OwnedMutexGuard<()>,
    _authority: InboxAuthority,
}
struct OwnedGuards {
    _file: FileOperationLock,
    // Retained handle to the canonical Inbox directory. Field order releases the
    // lock, then the Inbox FD, then the process and original authority.
    dir: super::anchor::InboxAnchor,
    _scope: Arc<OwnedScope>,
}

#[cfg(test)]
pub(super) type FilesystemHook = Arc<dyn Fn(&str, &Path) -> std::io::Result<()> + Send + Sync>;

type RuntimeRetainer =
    Arc<dyn Fn() -> std::io::Result<Arc<dyn bamboo_domain::SessionRunDeliveryGuard>> + Send + Sync>;

// Each invocation starts without a lease. Only the guarded Actor proof fills
// it, so checks of the same effect can share the observation. A later job or
// final rename always starts a fresh validation.
type FilesystemCheck = Arc<dyn Fn(&mut Option<DateTime<Utc>>) -> std::io::Result<()> + Send + Sync>;

fn require_actor_deadline(deadline: Option<DateTime<Utc>>) -> std::io::Result<DateTime<Utc>> {
    deadline.ok_or_else(|| std::io::Error::other("Actor Inbox operation lacks its guarded lease"))
}

/// Private mutation capability: constructed only from the actual acquired guards.
#[derive(Clone)]
pub(crate) struct OwnedFilesystem {
    guards: Arc<OwnedGuards>,
    check: Option<FilesystemCheck>,
    runtime: Option<(RuntimeRetainer, bamboo_domain::ScopedLoopControlBinding)>,
    #[cfg(test)]
    hook: Option<FilesystemHook>,
}

impl OwnedFilesystem {
    pub(crate) async fn job<T: Send + 'static>(
        &self,
        event: &'static str,
        path: &Path,
        job: impl FnOnce(&Self, &Path) -> std::io::Result<T> + Send + 'static,
    ) -> std::io::Result<T> {
        self.job_with_actor_deadline(event, path, move |filesystem, path, _| {
            job(filesystem, path)
        })
        .await
    }

    async fn job_with_actor_deadline<T: Send + 'static>(
        &self,
        event: &'static str,
        path: &Path,
        job: impl FnOnce(&Self, &Path, Option<DateTime<Utc>>) -> std::io::Result<T> + Send + 'static,
    ) -> std::io::Result<T> {
        let mut filesystem = self.clone();
        let path = path.to_owned();
        tokio::task::spawn_blocking(move || {
            // This capture outlives cancellation of the async transaction itself.
            if let Some((retain, binding)) = filesystem.runtime.clone() {
                let guard = retain()?;
                filesystem = filesystem.with_check(Arc::new(move || {
                    if guard.matches(
                        &binding.target_session_id,
                        binding.target_created_at,
                        &binding.owner_run_id,
                    ) {
                        Ok(())
                    } else {
                        Err(std::io::Error::other(
                            "scoped Loop owner stopped before Inbox publication",
                        ))
                    }
                }));
            }
            let _guards = &filesystem.guards;
            filesystem.observe(event, &path)?;
            let deadline = filesystem.validate()?;
            job(&filesystem, &path, deadline)
        })
        .await
        .map_err(std::io::Error::other)?
    }

    fn observe(&self, _event: &str, _path: &Path) -> std::io::Result<()> {
        #[cfg(test)]
        if let Some(hook) = &self.hook {
            hook(_event, _path)?;
        }
        Ok(())
    }

    pub(crate) fn with_check(
        self,
        check: Arc<dyn Fn() -> std::io::Result<()> + Send + Sync>,
    ) -> Self {
        self.with_validation(move |_| check())
    }

    pub(crate) fn with_actor_lease_proof(
        self,
        read: impl Fn() -> std::io::Result<DateTime<Utc>> + Send + Sync + 'static,
    ) -> Self {
        self.with_validation(move |deadline| {
            *deadline = Some(read()?);
            Ok(())
        })
    }

    pub(crate) fn with_verified_actor_lease(
        self,
        check: impl Fn(DateTime<Utc>) -> std::io::Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.with_validation(move |deadline| check(require_actor_deadline(*deadline)?))
    }

    fn with_validation(
        mut self,
        check: impl Fn(&mut Option<DateTime<Utc>>) -> std::io::Result<()> + Send + Sync + 'static,
    ) -> Self {
        let previous = self.check.take();
        self.check = Some(Arc::new(move |deadline| {
            if let Some(previous) = &previous {
                previous(deadline)?;
            }
            check(deadline)
        }));
        self
    }

    pub(crate) fn with_runtime_retainer(
        mut self,
        retain: RuntimeRetainer,
        binding: bamboo_domain::ScopedLoopControlBinding,
    ) -> Self {
        self.runtime = Some((retain, binding));
        self
    }

    fn validate(&self) -> std::io::Result<Option<DateTime<Utc>>> {
        let mut deadline = None;
        if let Some(check) = &self.check {
            check(&mut deadline)?;
        }
        Ok(deadline)
    }

    /// The retained canonical Inbox handle. Every mutation below is relative to
    /// it, so a replaced name can never redirect a write outside the Inbox.
    fn anchor(&self) -> &super::anchor::InboxAnchor {
        &self.guards.dir
    }

    pub(super) async fn has_staged_child_wait_expiry(
        &self,
        dir: &Path,
        expected: InboxMessage,
        admitted: PathBuf,
        max_bytes: usize,
    ) -> std::io::Result<bool> {
        let name = FileSessionInbox::pending_transport_name(&expected);
        let pending = dir.join("new").join(&name);
        let claimed = dir.join("cur").join(name);
        self.job(
            "prove-staged-child-wait-expiry",
            &pending,
            move |filesystem, path| {
                let anchor = filesystem.anchor();
                let bytes = match anchor.read_existing(path, max_bytes) {
                    Ok(Some(bytes)) => bytes,
                    Ok(None) => return Ok(false),
                    Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
                    Err(error) => return Err(error),
                };
                require_unique_json(&bytes)
                    .map_err(|error| std::io::Error::new(ErrorKind::InvalidData, error))?;
                if serde_json::from_slice::<InboxMessage>(&bytes)? != expected {
                    return Ok(false);
                }
                for path in [&claimed, &admitted] {
                    match anchor.entry_exists(path) {
                        Ok(true) => return Ok(false),
                        Ok(false) => {}
                        Err(error) if error.kind() == ErrorKind::NotFound => {}
                        Err(error) => return Err(error),
                    }
                }
                Ok(true)
            },
        )
        .await
    }

    pub(super) async fn read_worker_file(
        &self,
        path: &Path,
        limit: usize,
    ) -> std::io::Result<Vec<u8>> {
        self.job("worker-receipt-read", path, move |filesystem, path| {
            filesystem
                .anchor()
                .read_existing(path, limit)?
                .ok_or_else(|| ErrorKind::NotFound.into())
        })
        .await
    }

    pub(super) async fn worker_generation(&self, dir: &Path) -> Result<u64, SessionInboxError> {
        // A decimal u64 fits in 20 bytes. Bound the read even if the file
        // grows after stat and hold the original Inbox anchor throughout.
        match self.read_worker_file(&dir.join(GENERATION_FILE), 64).await {
            Ok(bytes) => std::str::from_utf8(&bytes)
                .ok()
                .and_then(|raw| raw.trim().parse::<u64>().ok())
                .ok_or_else(|| {
                    SessionInboxError::Storage("Invalid Worker Inbox generation".into())
                }),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(0),
            Err(error) => Err(SessionInboxError::Storage(error.to_string())),
        }
    }

    pub(super) async fn read_legacy_ack(&self, path: &Path) -> std::io::Result<Vec<u8>> {
        self.job("legacy-ack-read", path, |filesystem, path| {
            filesystem.anchor().read_legacy_ack(path)
        })
        .await
    }

    pub(super) async fn create_dir(&self, path: &Path) -> std::io::Result<()> {
        self.job("mkdir", path, |filesystem, path| {
            filesystem.anchor().create_dir_all(path)
        })
        .await
    }

    pub(super) async fn write(&self, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
        let bytes = bytes.to_vec();
        self.job("write", path, move |filesystem, path| {
            use std::io::Write;
            let anchor = filesystem.anchor();
            // Hidden temp sibling, matching `deliver()`'s `.{name}.tmp.{uuid}`
            // style so naive directory scanners skip it. Assembling the name
            // from `file_name` (rather than `with_extension`) keeps the temp in
            // the target's directory even for `subdir/name.json` paths.
            let parent = path
                .parent()
                .ok_or_else(|| std::io::Error::other("write path has no parent directory"))?;
            let file_name = path
                .file_name()
                .ok_or_else(|| std::io::Error::other("write path has no file name"))?;
            let temp = parent.join(format!(
                ".{}.tmp.{}",
                file_name.to_string_lossy(),
                uuid::Uuid::new_v4()
            ));
            // Every step through the anchored rename shares the cleanup below: a
            // failed observation, validation, or rename must not leave the
            // exclusive temp behind. `after_replace` runs post-commit, so a late
            // observation error reports without touching published bytes.
            let result = (|| {
                let mut file = anchor.create_exclusive(&temp)?;
                filesystem.observe("write_temp", path)?;
                file.write_all(&bytes)?;
                file.sync_all()?;
                filesystem.observe("replace", path)?;
                filesystem.validate()?;
                anchor.rename(&temp, path)
            })();
            if let Err(error) = result {
                // Keep the primary error and the existing best-effort cleanup contract.
                #[cfg(test)]
                let _ = filesystem.observe("write_cleanup", path);
                let _ = anchor.remove_file(&temp);
                return Err(error);
            }
            filesystem.observe("after_replace", path)
        })
        .await
    }

    pub(super) async fn remove(&self, path: &Path) -> std::io::Result<()> {
        self.job("remove", path, |filesystem, path| {
            filesystem.anchor().remove_file(path)
        })
        .await
    }

    pub(super) async fn deliver(
        &self,
        dir: &Path,
        wrapper: &InboxMessage,
        gate: Option<&bamboo_domain::AdmissionGate>,
        expected: Option<ExpectedRunAdmission>,
        generation: u64,
    ) -> Result<(bamboo_domain::AdmissionCommit<MsgId>, bool), SessionInboxError> {
        let wrapper = wrapper.clone();
        let gate = gate.cloned();
        self.job("maildir", dir, move |filesystem, dir| {
            // Local to this started job: async cancellation cannot drop the
            // exact owner while the final rename is still able to commit.
            let retained =
                std::cell::RefCell::new(None::<Arc<dyn bamboo_domain::SessionRunDeliveryGuard>>);
            let conflict = std::cell::RefCell::new(None::<SessionInboxError>);
            // Same observer contract as the Maildir writer, but publication
            // below stays relative to the retained Inbox handle.
            let observe = |phase: &str, path: &Path| -> std::io::Result<()> {
                filesystem.observe(phase, path)?;
                if phase == "maildir_replace" {
                    if let Some(expected) = &expected {
                        match expected.retain() {
                            Ok(guard) => *retained.borrow_mut() = Some(guard),
                            Err(error) => {
                                *conflict.borrow_mut() = Some(error);
                                return Err(std::io::Error::other(
                                    "expected run admission rejected",
                                ));
                            }
                        }
                        filesystem.observe("expected_run_matched", path)?;
                        if retained.borrow().as_ref().is_none_or(|guard| {
                            !guard.matches(
                                &expected.target_session_id,
                                expected.target_created_at,
                                &expected.expected_run_id,
                            )
                        }) {
                            *conflict.borrow_mut() = Some(SessionInboxError::invalid_claim(
                                "Loop owner stopped before delivery publication",
                            ));
                            return Err(std::io::Error::other("expected run publication stopped"));
                        }
                    }
                }
                Ok(())
            };
            let bytes = match serde_json::to_vec_pretty(&wrapper) {
                Ok(bytes) => bytes,
                Err(error) => return Ok(Err(SessionInboxError::Storage(error.to_string()))),
            };
            // The same 20-digit time prefix, hidden temp name and implicit
            // queue creation as the Maildir writer.
            let name = FileSessionInbox::pending_transport_name(&wrapper);
            let queue = dir.join("new");
            let path = queue.join(&name);
            let temp = queue.join(format!(".{name}.tmp.{}", uuid::Uuid::new_v4()));
            let anchor = filesystem.anchor();
            let result = (|| {
                anchor.create_dir_all(&queue)?;
                if gate
                    .as_ref()
                    .is_some_and(bamboo_domain::AdmissionGate::is_cancelled)
                {
                    return Ok(bamboo_domain::AdmissionCommit::Cancelled);
                }
                {
                    use std::io::Write;
                    let mut file = anchor.create_exclusive(&temp)?;
                    file.write_all(&bytes)?;
                    file.sync_all()?;
                }
                observe("maildir_replace", &path)?;
                let rename = || anchor.rename(&temp, &path);
                match gate.as_ref() {
                    Some(gate) => gate.commit(rename),
                    None => rename().map(bamboo_domain::AdmissionCommit::Committed),
                }
            })();
            // Observation and residue removal cannot replace a primary error.
            let _ = observe("maildir_cleanup", &path);
            let _ = anchor.remove_file(&temp);
            if let Some(error) = conflict.into_inner() {
                return Ok(Err(error));
            }
            let committed = match result {
                Ok(bamboo_domain::AdmissionCommit::Committed(())) => {
                    bamboo_domain::AdmissionCommit::Committed(wrapper.id.clone())
                }
                Ok(bamboo_domain::AdmissionCommit::AlreadyCommitted) => {
                    bamboo_domain::AdmissionCommit::AlreadyCommitted
                }
                Ok(bamboo_domain::AdmissionCommit::Cancelled) => {
                    bamboo_domain::AdmissionCommit::Cancelled
                }
                Err(error) => return Ok(Err(SessionInboxError::Storage(error.to_string()))),
            };
            let notified = matches!(&committed, bamboo_domain::AdmissionCommit::Committed(_))
                && retained
                    .borrow()
                    .as_ref()
                    .is_some_and(|guard| guard.notify_committed_delivery(generation));
            // The retained guard and original filesystem/authority guards all
            // remain live until this synchronous job returns.
            Ok(Ok((committed, notified)))
        })
        .await?
    }

    pub(super) async fn cancel(&self, dir: &Path, path: &Path, name: &str) -> std::io::Result<()> {
        let cancelled = dir.join("cancelled");
        let to = cancelled.join(name);
        self.job("cancel", path, move |filesystem, path| {
            let anchor = filesystem.anchor();
            anchor.create_dir_all(&cancelled)?;
            anchor.rename(path, &to)
        })
        .await
    }

    /// Same cancelled tombstone, while preserving any existing evidence.
    /// Caller and this job retain the original exclusive Inbox operation lock.
    /// A tombstone that already holds exactly the bytes we are about to move is
    /// the same cancellation replaying: keep the original evidence, drop the
    /// duplicate source from the active queue, and treat it as an idempotent
    /// success. Any other existing tombstone is a foreign
    /// forensic collision and must still fail closed, or the caller would ACK a
    /// Stop whose tail was never retired.
    pub(crate) async fn cancel_if_absent(
        &self,
        dir: &Path,
        path: &Path,
        name: &str,
    ) -> std::io::Result<()> {
        let cancelled = dir.join("cancelled");
        let to = cancelled.join(name);
        self.job("cancel", path, move |filesystem, path| {
            let anchor = filesystem.anchor();
            anchor.create_dir_all(&cancelled)?;
            // An existing tombstone still wins over a fresh move, preserving
            // its original evidence. It is only an idempotent success when it
            // already holds the exact bytes of the transport being cancelled.
            if anchor.entry_exists(&to)? {
                let existing = anchor.read_existing(&to, MAX_CANCEL_BYTES)?;
                let source = anchor.read_existing(path, MAX_CANCEL_BYTES)?;
                if existing.is_some() && existing == source {
                    // The tombstone already holds exactly these bytes, so this
                    // cancellation is replaying. Drop the duplicate transport
                    // from the active queue before reporting success: callers
                    // stop accounting for it once retirement succeeds, so
                    // leaving it behind would let the queue fill with entries
                    // no later retirement could ever clear.
                    match anchor.remove_file(path) {
                        Ok(()) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => return Err(e),
                    }
                    return Ok(());
                }
                return Err(std::io::Error::new(
                    std::io::ErrorKind::AlreadyExists,
                    "scoped Loop cancellation tombstone already exists",
                ));
            }
            anchor.rename(path, &to)
        })
        .await
    }

    pub(super) async fn rotate(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        let to = to.to_owned();
        self.job("rotate", from, move |filesystem, from| {
            filesystem.anchor().rename(from, &to)
        })
        .await
    }

    pub(super) async fn quarantine(
        &self,
        dir: &Path,
        path: &Path,
        reason: &str,
    ) -> Result<(), SessionInboxError> {
        let name = path
            .file_name()
            .ok_or_else(|| invalid("claim has no filename"))?;
        let corrupt = dir.join("corrupt");
        let to = corrupt.join(name);
        let reason = reason.to_owned();
        self.job("quarantine", path, move |filesystem, from| {
            let anchor = filesystem.anchor();
            anchor.create_dir_all(&corrupt)?;
            match anchor.rename(from, &to) {
                Ok(()) => {
                    tracing::warn!(path = %to.display(), reason, "quarantined malformed typed session inbox envelope");
                    Ok(())
                }
                Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
                Err(error) => Err(error),
            }
        }).await.map_err(|error| SessionInboxError::Storage(error.to_string()))
    }
}

/// The exact owned lease cannot be dispatched without its actual mutation scope.
pub(super) enum AckAuthority<'a> {
    /// Public legacy ACK uses the lifecycle authority and the same retained
    /// Inbox for the mode check, claim, and admitted receipt.
    Legacy(&'a OwnedFilesystem),
    ScopedLegacy(&'a OwnedFilesystem),
    Owned {
        lease: &'a StoredLease,
        filesystem: &'a OwnedFilesystem,
        post_receipt_cleanup: Option<&'a OwnedFilesystem>,
    },
}
impl AckAuthority<'_> {
    pub(super) fn lease(&self) -> Option<&StoredLease> {
        match self {
            Self::Legacy(_) | Self::ScopedLegacy(_) => None,
            Self::Owned { lease, .. } => Some(lease),
        }
    }
    pub(super) async fn read(&self, path: &Path) -> std::io::Result<Vec<u8>> {
        match self {
            Self::Legacy(filesystem) => filesystem.read_legacy_ack(path).await,
            Self::ScopedLegacy(_) | Self::Owned { .. } => tokio::fs::read(path).await,
        }
    }
    pub(super) async fn create_dir(&self, path: &Path) -> std::io::Result<()> {
        match self {
            Self::Legacy(filesystem)
            | Self::ScopedLegacy(filesystem)
            | Self::Owned { filesystem, .. } => filesystem.create_dir(path).await,
        }
    }
    pub(super) async fn write(&self, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
        match self {
            Self::Legacy(filesystem)
            | Self::ScopedLegacy(filesystem)
            | Self::Owned { filesystem, .. } => filesystem.write(path, bytes).await,
        }
    }
    pub(super) async fn remove_committed_claim(&self, path: &Path) -> std::io::Result<()> {
        match self {
            Self::Legacy(filesystem) | Self::ScopedLegacy(filesystem) => {
                filesystem.remove(path).await
            }
            Self::Owned {
                filesystem,
                post_receipt_cleanup,
                ..
            } => {
                post_receipt_cleanup
                    .unwrap_or(filesystem)
                    .remove(path)
                    .await
            }
        }
    }
}

#[cfg(test)]
pub(super) struct ScopeDrop(pub(super) Option<Arc<std::sync::atomic::AtomicBool>>);
#[cfg(test)]
impl Drop for ScopeDrop {
    fn drop(&mut self) {
        if let Some(dropped) = &self.0 {
            dropped.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

/// Dropping the caller's JoinHandle leaves this job running with its locks.
/// Runtime shutdown may stop later phases; each started filesystem job owns its locks.
pub(super) async fn complete_owned<T: Send + 'static>(
    job: impl std::future::Future<Output = Result<T, SessionInboxError>> + Send + 'static,
) -> Result<T, SessionInboxError> {
    tokio::spawn(job)
        .await
        .map_err(|_| invalid("owned Inbox transaction outcome unconfirmed"))?
}

impl FileSessionInbox {
    /// Called after acquiring the lifecycle and Inbox guards. A deleted and
    /// recreated Session with the same id must not inherit an old retry grant.
    async fn authorize_administration(
        &self,
        target: &str,
        principal: &SessionInboxAdministrationPrincipal,
    ) -> Result<(), SessionInboxError> {
        let current = self
            .sessions
            .load_session_unlocked(target)
            .await?
            .ok_or_else(|| SessionInboxError::TargetNotFound(target.to_owned()))?;
        if current.id != target || !principal.authorizes(&current) {
            return Err(invalid(
                "Inbox administration target or Session lifetime mismatch",
            ));
        }
        Ok(())
    }

    async fn recover_dead_letter_rotations(
        &self,
        dir: &Path,
        target: &str,
        filesystem: &OwnedFilesystem,
    ) -> Result<(), SessionInboxError> {
        for (generation, name, path) in Self::owned_queue_entries(dir, "cur", filesystem).await? {
            let (wrapper, stored) = self.read_owned_transport(&path).await?;
            let Some(stored) = stored else {
                continue;
            };
            if stored.dead_lettered_at.is_none() || stored.retry_requested_at.is_some() {
                continue;
            }
            let claim = Self::owned_claim(wrapper, generation, name.clone(), stored, target)?;
            if Self::admitted_receipt(dir, &claim.claim.envelope)
                .await?
                .is_some()
            {
                return Err(invalid(
                    "dead-letter marker conflicts with terminal receipt",
                ));
            }
            let dead_dir = dir.join(DEAD_LETTER_DIR);
            filesystem.create_dir(&dead_dir).await?;
            let destination = dead_dir.join(name);
            if tokio::fs::try_exists(&destination).await? {
                return Err(invalid("Inbox dead-letter incarnation already exists"));
            }
            filesystem.rotate(&path, &destination).await?;
        }
        Ok(())
    }

    pub(super) async fn owned_filesystem(
        &self,
        target: &str,
    ) -> Result<(PathBuf, OwnedFilesystem), SessionInboxError> {
        if let Some(owner) = &self.root_owner {
            return self
                .sessions
                .root_owned_inbox_filesystem(self, target, owner)
                .await
                .map_err(|error| SessionInboxError::Storage(error.to_string()));
        }
        if let Some(owner) = &self.child_owner {
            return self
                .sessions
                .child_owned_inbox_filesystem(self, target, owner)
                .await
                .map_err(|error| SessionInboxError::Storage(error.to_string()));
        }
        let lifecycle = self.lock_lifecycle().await?;
        self.filesystem_with_authority(target, InboxAuthority::Lifecycle { _guard: lifecycle })
            .await
    }

    /// Hint/expiry reads and the physical writer must use the same retained
    /// canonical address. A rebuildable global index cannot retarget a guard.
    pub(super) async fn inbox_dir_with_authority(
        &self,
        target: &str,
        authority: &InboxAuthority,
    ) -> Result<PathBuf, SessionInboxError> {
        match authority {
            InboxAuthority::Peer { _guard } => Ok(_guard.inbox_dir.clone()),
            InboxAuthority::Observer { _guard } => Ok(_guard.inbox_dir.clone()),
            InboxAuthority::ObserverRootOutcomeRead { inbox_dir, .. } => Ok(inbox_dir.clone()),
            InboxAuthority::ObserverSupervisorReceipt { inbox_dir, .. } => Ok(inbox_dir.clone()),
            InboxAuthority::HostScoped { _guard } => Ok(_guard.inbox_dir.clone()),
            InboxAuthority::ProjectNotice { _guard } | InboxAuthority::ProjectPeer { _guard } => {
                Ok(_guard.inbox_dir.clone())
            }
            InboxAuthority::HostCreation { _guard } => Ok(_guard.inbox_dir.clone()),
            InboxAuthority::Unscoped { _guard } => Ok(_guard.inbox_dir.clone()),
            InboxAuthority::CurrentSupervisor { _guard } => Ok(_guard.inbox_dir.clone()),
            InboxAuthority::SupervisedRootOutcome { inbox_dir, .. } => Ok(inbox_dir.clone()),
            _ => self.inbox_dir(target).await,
        }
    }

    pub(crate) async fn filesystem_with_authority(
        &self,
        target: &str,
        authority: InboxAuthority,
    ) -> Result<(PathBuf, OwnedFilesystem), SessionInboxError> {
        let wait = match &authority {
            InboxAuthority::SupervisedRootOutcome { _guard, .. } => _guard.lock_wait,
            _ => crate::v2::SessionLockWait::Wait,
        };
        let dir = self.inbox_dir_with_authority(target, &authority).await?;
        let process = match wait {
            crate::v2::SessionLockWait::Wait => self.lock_process(&dir).await,
            crate::v2::SessionLockWait::Try => self
                .process_lock(&dir)
                .try_lock_owned()
                .map_err(|_| SessionInboxError::Storage("Inbox proof I/O is busy".into()))?,
        };
        let scope = Arc::new(OwnedScope {
            _process: process,
            _authority: authority,
        });
        let path = dir.clone();
        #[cfg(test)]
        let hook = self.owned_fs_hook.clone();
        let guards = tokio::task::spawn_blocking(move || {
            // Acquisition itself owns the already-acquired L/process scope.
            let _scope = &scope;
            #[cfg(test)]
            if let Some(hook) = &hook {
                hook("acquire", &path)?;
            }
            // Retain the canonical Inbox directory and open its advisory lock
            // relative to that handle. A link at either name now fails closed
            // instead of creating or locking an object outside the Inbox.
            let anchor = super::anchor::InboxAnchor::acquire(&path)?;
            let file = anchor.open_lock(OPERATION_LOCK_FILE)?;
            wait.lock_exclusive(&file)?;
            Ok::<_, std::io::Error>(Arc::new(OwnedGuards {
                _file: FileOperationLock(file),
                dir: anchor,
                _scope: scope,
            }))
        })
        .await
        .map_err(|error| {
            SessionInboxError::Storage(format!("join owned inbox lock task: {error}"))
        })?
        .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        Ok((
            dir,
            OwnedFilesystem {
                guards,
                check: None,
                runtime: None,
                #[cfg(test)]
                hook: self.owned_fs_hook.clone(),
            },
        ))
    }

    async fn watermark_version(dir: &Path, file: &str) -> Result<u32, SessionInboxError> {
        Self::watermark_version_retaining(dir, file, None).await
    }

    pub(super) async fn watermark_version_retaining(
        dir: &Path,
        file: &str,
        filesystem: Option<&OwnedFilesystem>,
    ) -> Result<u32, SessionInboxError> {
        let path = dir.join(file);
        let read = match filesystem {
            Some(filesystem) => filesystem.read_legacy_ack(&path).await.and_then(|bytes| {
                String::from_utf8(bytes).map_err(|_| {
                    std::io::Error::new(
                        ErrorKind::InvalidData,
                        "stream did not contain valid UTF-8",
                    )
                })
            }),
            None => tokio::fs::read_to_string(path).await,
        };
        match read {
            Ok(raw) => {
                if raw.trim().parse::<u64>().is_ok() {
                    return Ok(0);
                }
                let value: VersionedActivationWatermark =
                    serde_json::from_str(&raw).map_err(|_| invalid("invalid Inbox watermark"))?;
                if !matches!(value.version, 2 | 3) {
                    return Err(invalid("unsupported Inbox watermark version"));
                }
                if file == ACTIVATION_GENERATION_FILE
                    && value.version == 3
                    && value.interrupt_snapshot.is_none()
                {
                    return Err(invalid("owned watermark lacks interrupt snapshot"));
                }
                Ok(value.version)
            }
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(0),
            // The legacy two-publication fault boundary may deliberately make
            // ACT a directory. Preserve its preceding INT publication; actual
            // ACT reads still fail, and INT3 below forbids owned downgrade.
            Err(error)
                if file == ACTIVATION_GENERATION_FILE
                    && error.kind() == ErrorKind::IsADirectory =>
            {
                Ok(0)
            }
            Err(error) => Err(SessionInboxError::Storage(error.to_string())),
        }
    }

    pub(super) async fn owned_enabled(dir: &Path) -> Result<bool, SessionInboxError> {
        Self::owned_enabled_retaining(dir, None).await
    }

    pub(super) async fn owned_enabled_retaining(
        dir: &Path,
        filesystem: Option<&OwnedFilesystem>,
    ) -> Result<bool, SessionInboxError> {
        let activation =
            Self::watermark_version_retaining(dir, ACTIVATION_GENERATION_FILE, filesystem).await?;
        let interrupt =
            Self::watermark_version_retaining(dir, INTERRUPT_GENERATION_FILE, filesystem).await?;
        if interrupt == 3 && activation != 3 {
            return Err(invalid("owned activation watermark downgraded"));
        }
        Ok(activation == 3)
    }

    pub(super) async fn activation_interrupt_snapshot(
        dir: &Path,
    ) -> Result<Option<u64>, SessionInboxError> {
        if Self::watermark_version(dir, ACTIVATION_GENERATION_FILE).await? != 3 {
            return Ok(None);
        }
        let bytes = tokio::fs::read(dir.join(ACTIVATION_GENERATION_FILE)).await?;
        let header: VersionedActivationWatermark =
            serde_json::from_slice(&bytes).map_err(|_| invalid("invalid owned watermark"))?;
        header
            .interrupt_snapshot
            .map(Some)
            .ok_or_else(|| invalid("owned watermark lacks interrupt snapshot"))
    }

    async fn ensure_owned_format(
        &self,
        dir: &Path,
        filesystem: &OwnedFilesystem,
    ) -> Result<(), SessionInboxError> {
        let enabled = Self::owned_enabled(dir).await?;
        if enabled && Self::watermark_version(dir, INTERRUPT_GENERATION_FILE).await? == 3 {
            return Ok(());
        }
        if !enabled {
            for queue in ["cur", "new"] {
                for (_, _, path) in Self::owned_queue_entries(dir, queue, filesystem).await? {
                    let (_, lease) = self.read_owned_transport(&path).await?;
                    if lease.is_some() {
                        return Err(invalid("owned lease requires v3 watermarks"));
                    }
                }
            }
        }
        let (generation, _) = Self::read_activation_watermark(dir).await?;
        let interrupt = Self::read_interrupt_generation(dir).await?;
        // Commit both authorities in ACT3 first. During the upgrade window,
        // only its snapshot supplies interrupt authority; an old Interrupt
        // writer may change the legacy integer but cannot change this proof.
        for (file, generation) in [
            (ACTIVATION_GENERATION_FILE, generation),
            (INTERRUPT_GENERATION_FILE, interrupt),
        ] {
            let bytes = serde_json::to_vec(&VersionedActivationWatermark {
                version: 3,
                generation,
                interrupt_snapshot: (file == ACTIVATION_GENERATION_FILE).then_some(interrupt),
            })
            .map_err(|_| invalid("encode Inbox watermark"))?;
            filesystem.write(&dir.join(file), &bytes).await?;
            #[cfg(test)]
            if file == ACTIVATION_GENERATION_FILE && self.owned_after_header_failure {
                return Err(invalid("injected Inbox header upgrade failure"));
            }
        }
        Ok(())
    }

    pub(super) async fn write_interrupt_watermark(
        dir: &Path,
        generation: u64,
        filesystem: &OwnedFilesystem,
    ) -> Result<(), SessionInboxError> {
        let bytes = if Self::owned_enabled(dir).await? {
            serde_json::to_vec(&VersionedActivationWatermark {
                version: 3,
                generation,
                interrupt_snapshot: None,
            })
            .map_err(|_| invalid("encode Inbox watermark"))?
        } else {
            generation.to_string().into_bytes()
        };
        filesystem
            .write(&dir.join(INTERRUPT_GENERATION_FILE), &bytes)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))
    }

    pub(super) fn decode_owned_wrapper(
        bytes: &[u8],
    ) -> Result<(InboxMessage, Option<StoredLease>), SessionInboxError> {
        let mut value: serde_json::Value =
            serde_json::from_slice(bytes).map_err(|_| invalid("invalid Inbox wrapper"))?;
        let lease = StoredLease::from_value(&value)?;
        let owned = value.get("kind").and_then(serde_json::Value::as_str) == Some(OWNED_KIND);
        if owned != lease.is_some() {
            return Err(invalid("Inbox wrapper lease format mismatch"));
        }
        if owned {
            value["kind"] = serde_json::json!("session_envelope");
        }
        let wrapper =
            serde_json::from_value(value).map_err(|_| invalid("invalid Inbox wrapper"))?;
        Ok((wrapper, lease))
    }

    pub(super) async fn read_owned_transport(
        &self,
        path: &Path,
    ) -> Result<(InboxMessage, Option<StoredLease>), SessionInboxError> {
        let file = tokio::fs::File::open(path).await?;
        let limit = self.max_transport_bytes();
        if file.metadata().await?.len() > limit as u64 {
            return Err(invalid("Inbox lease transport exceeds byte limit"));
        }
        let mut bytes = Vec::new();
        file.take(limit as u64 + 1).read_to_end(&mut bytes).await?;
        if bytes.len() > limit {
            return Err(invalid("Inbox lease transport exceeds byte limit"));
        }
        Self::decode_owned_wrapper(&bytes)
    }

    pub(super) async fn ready_discussion_mention(
        &self,
        session: &bamboo_domain::Session,
        limit: usize,
    ) -> Result<bool, SessionInboxError> {
        let Some(owner) = self.root_owner.as_ref() else {
            return Ok(false);
        };
        if owner.created_at != session.created_at || owner.fence.actor_id != session.id {
            return Ok(false);
        }
        let run = owner.fence.run_id.as_str();
        let (dir, filesystem) = self.owned_filesystem(&session.id).await?;
        let mut entries = Self::queue_entries(&dir, "cur", &filesystem, false).await?;
        entries.extend(Self::queue_entries(&dir, "new", &filesystem, false).await?);
        entries.sort_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1)));
        if entries.is_empty() {
            return Ok(false);
        }
        let prefix = Self::read_activation_generation(&dir).await?;
        let mut budget = crate::ChildOutcomeBudget::from_inbox(self);
        let now = Utc::now();
        // Bound even the lookahead. Older entries consume slots conservatively;
        // a mention never selects itself ahead of the ordinary batch.
        for (generation, _, path) in entries.into_iter().take(limit) {
            let (wrapper, lease) = self.read_owned_transport(&path).await?;
            let intent = Self::activation_intent(&wrapper.body)?;
            if intent.as_ref().is_some_and(|i| !i.admits_run(Some(run)))
                || !Self::eligible(
                    generation,
                    prefix,
                    Self::message_activation_intent(&wrapper.body)?,
                )
                || lease.as_ref().is_some_and(|l| {
                    l.retry_after.is_some_and(|t| t > now)
                        || (l.retry_requested_at.is_none()
                            && (l.dead_lettered_at.is_some() || l.token.expires_at > now))
                })
            {
                continue;
            }
            let envelope = Self::wake_envelope(&wrapper, &session.id)?;
            if !InputFilter::Ordinary.accepts(&envelope, &wrapper.body, intent.as_ref())
                || envelope.waits_for_successor_of_run(run)
                || Self::admitted_receipt(&dir, &envelope).await?.is_some()
            {
                continue;
            }
            let replay = session
                .messages
                .iter()
                .any(|m| bamboo_domain::is_matching_session_message(m, &envelope));
            let Some(bytes) = budget
                .admission_bytes(&envelope, replay)
                .map_err(|_| invalid("invalid Inbox outcome"))?
            else {
                break;
            };
            budget.record_committed(bytes);
            if !replay
                && envelope.is_discussion_mention()
                && intent.and_then(|i| i.delivery())
                    == Some(SessionMessageDeliveryIntent::TriggerTurn)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(super) async fn pending_child_outcomes_impl(
        &self,
        target: &str,
        child: &str,
    ) -> Result<Vec<SessionMessageEnvelope>, SessionInboxError> {
        let (dir, filesystem) = self.owned_filesystem(target).await?;
        let (_, versioned) = Self::read_activation_watermark(&dir).await?;
        let mut entries = Self::queue_entries(&dir, "new", &filesystem, false).await?;
        entries.extend(Self::queue_entries(&dir, "cur", &filesystem, false).await?);
        entries.sort_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1)));
        let mut result = Vec::new();
        for (generation, _, path) in entries {
            let (wrapper, lease) = self.read_owned_transport(&path).await?;
            if wrapper.kind != InboxKind::SessionEnvelope
                || (lease.is_some() && !Self::owned_enabled(&dir).await?)
            {
                return Err(invalid("invalid Inbox child lookup transport"));
            }
            // This read-only search supplies reuse evidence, not admission.
            // An unrelated invalid body cannot supply that evidence and must
            // remain untouched for the normal consumer's corruption handling.
            let Ok(envelope) =
                serde_json::from_value::<SessionMessageEnvelope>(wrapper.body.clone())
            else {
                continue;
            };
            if envelope.validate().is_err() {
                continue;
            }
            let intent = Self::activation_intent(&wrapper.body)?;
            if Self::message_activation_intent(&wrapper.body)?.is_some() && !versioned {
                return Err(invalid("activation intent requires its v2 watermark"));
            }
            if envelope.target_session_id != target {
                return Err(invalid("Inbox target mismatch"));
            }
            if !matches!(&envelope.body, bamboo_domain::SessionMessageBody::ChildOutcome(outcome)
                if outcome.child_session_id == child)
            {
                continue;
            }
            if let Some(receipt) = Self::admitted_receipt(&dir, &envelope).await? {
                if receipt.delivery.generation != generation
                    || receipt.intent != intent
                    || !StoredLease::same_optional_identity(receipt.lease.as_ref(), lease.as_ref())
                {
                    return Err(invalid("Inbox terminal lease mismatch"));
                }
                continue;
            }
            result.push(envelope);
        }
        Ok(result)
    }

    fn validate_explicit_message_promotion(
        intent: Option<SessionInboxActivationIntent>,
        policy: SessionActivationPolicy,
    ) -> Result<(), SessionInboxError> {
        if intent.is_some_and(|intent| {
            intent.delivery().is_some()
                && (intent.is_queue_only()
                    || policy == SessionActivationPolicy::InterruptSpecificWait)
        }) {
            return Err(invalid("explicit peer delivery intent cannot be promoted"));
        }
        Ok(())
    }

    pub(super) async fn set_coordinator_grant(
        &self,
        target: &str,
        receipt: &SessionInboxReceipt,
        grant: CoordinatorGrant,
    ) -> Result<bool, SessionInboxError> {
        let inbox = self.clone();
        let target = target.to_owned();
        let receipt = receipt.clone();
        complete_owned(async move {
            inbox
                .set_coordinator_grant_impl(&target, &receipt, grant)
                .await
        })
        .await
    }

    async fn set_coordinator_grant_impl(
        &self,
        target: &str,
        receipt: &SessionInboxReceipt,
        grant: CoordinatorGrant,
    ) -> Result<bool, SessionInboxError> {
        #[cfg(test)]
        let _scope_drop = ScopeDrop(self.owned_scope_drop.clone());
        let (dir, filesystem) = self.owned_filesystem(target).await?;
        if receipt.generation == 0 {
            return Err(invalid(
                "message activation requires a delivered generation",
            ));
        }
        // A permanent receipt wins even when cur still exists after an ACK
        // crash. Promotion must never create work over that terminal proof.
        match tokio::fs::read(Self::admitted_path(&dir, &receipt.id)).await {
            Ok(bytes) => {
                let terminal: serde_json::Value = serde_json::from_slice(&bytes)
                    .map_err(|_| invalid("invalid Inbox admitted receipt"))?;
                if terminal["id"].as_str() != Some(receipt.id.as_str())
                    || terminal["generation"].as_u64() != Some(receipt.generation)
                {
                    return Err(invalid("message activation receipt identity mismatch"));
                }
                let CoordinatorGrant::Activate(policy) = grant else {
                    return Ok(false);
                };
                Self::validate_explicit_message_promotion(
                    Self::activation_intent(&terminal)?,
                    policy,
                )?;
                return Ok(true);
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(SessionInboxError::Storage(error.to_string())),
        }
        for queue in ["new", "cur"] {
            let entries = Self::owned_queue_entries(&dir, queue, &filesystem).await?;
            let count = entries.len();
            for (generation, _, path) in entries {
                if generation != receipt.generation {
                    continue;
                }
                let (mut wrapper, lease) = self.read_owned_transport(&path).await?;
                if wrapper.kind != InboxKind::SessionEnvelope
                    || (lease.is_some() && !Self::owned_enabled(&dir).await?)
                {
                    return Err(invalid("invalid Inbox activation transport"));
                }
                let envelope: SessionMessageEnvelope = serde_json::from_value(wrapper.body.clone())
                    .map_err(|_| invalid("invalid Inbox activation envelope"))?;
                envelope
                    .validate()
                    .map_err(|_| invalid("invalid Inbox activation envelope"))?;
                if envelope.id != receipt.id || envelope.target_session_id != target {
                    continue;
                }
                let current = Self::message_activation_intent(&wrapper.body)?;
                let (prefix, versioned) = Self::read_activation_watermark(&dir).await?;
                if current.is_some() && !versioned {
                    return Err(invalid("activation intent requires its v2 watermark"));
                }
                // Only the coordinator's own staged success can use a mutable
                // queue-only grant. An original delivery intent is immutable.
                let staged_child = wrapper.body.get(ACTIVATION_INTENT_KEY).is_none()
                    && matches!(&envelope.source, SessionMessageSource::Runtime { subsystem }
                        if subsystem == "child_completion_coordinator")
                    && matches!(&envelope.body, bamboo_domain::SessionMessageBody::ChildOutcome(outcome)
                        if outcome.status == "completed" && outcome.error.is_none());
                let deferred = SessionInboxActivationIntent::with_delivery(
                    SessionMessageDeliveryIntent::QueueOnly,
                );
                let next = match grant {
                    CoordinatorGrant::DeferChildOutcome { allow_new } => {
                        if !staged_child {
                            return Ok(false);
                        }
                        if let Some(current) = current {
                            return Ok(current == deferred);
                        }
                        // A later prefix cannot promote an existing queue-only
                        // grant. Conversely a new grant must not hide a wake
                        // already authorized by the prefix.
                        if !allow_new || generation <= prefix || queue != "new" {
                            return Ok(false);
                        }
                        // A run should be able to drain the deferred backlog in
                        // one claim. Preserve older grants but wake normally at
                        // the next batch or storage boundary, whichever is first.
                        let limit = self.limits.max_claim_batch.min(self.limits.max_backlog);
                        if count >= limit
                            || Self::owned_queue_entries(&dir, "cur", &filesystem)
                                .await?
                                .len()
                                >= limit - count
                        {
                            return Ok(false);
                        }
                        deferred
                    }
                    CoordinatorGrant::Activate(policy) => {
                        if let Some(current) =
                            current.filter(|intent| !staged_child || *intent != deferred)
                        {
                            let existing = current.policy()?;
                            Self::validate_explicit_message_promotion(Some(current), policy)?;
                            if existing == policy
                                || existing == SessionActivationPolicy::InterruptSpecificWait
                            {
                                return Ok(true);
                            }
                        }
                        SessionInboxActivationIntent::new(policy)
                    }
                };
                wrapper
                    .body
                    .as_object_mut()
                    .ok_or_else(|| invalid("invalid Inbox activation envelope"))?
                    .insert(
                        COORDINATOR_INTENT_KEY.into(),
                        serde_json::to_value(next)
                            .map_err(|_| invalid("encode Inbox activation intent"))?,
                    );
                if !versioned {
                    // Fence legacy readers before a per-message permission is
                    // published. Preserve the existing prefix exactly.
                    Self::write_activation_watermark(&dir, prefix, true, &filesystem).await?;
                }
                // Keep an existing lease's policy and identity pinned. A live
                // consumer's original claim/ACK remains valid after promotion.
                match lease {
                    Some(lease) => {
                        self.write_owned_transport(&path, &wrapper, &lease, &filesystem)
                            .await
                    }
                    None => {
                        let bytes = serde_json::to_vec_pretty(&wrapper)
                            .map_err(|_| invalid("encode Inbox activation transport"))?;
                        if bytes.len() > self.max_transport_bytes() {
                            return Err(invalid("Inbox activation transport exceeds byte limit"));
                        }
                        filesystem
                            .write(&path, &bytes)
                            .await
                            .map_err(|error| SessionInboxError::Storage(error.to_string()))
                    }
                }?;
                return Ok(true);
            }
        }
        Err(invalid(
            "message activation receipt is not pending or admitted",
        ))
    }

    async fn write_owned_transport(
        &self,
        path: &Path,
        wrapper: &InboxMessage,
        lease: &StoredLease,
        filesystem: &OwnedFilesystem,
    ) -> Result<(), SessionInboxError> {
        let mut value =
            serde_json::to_value(wrapper).map_err(|_| invalid("encode Inbox wrapper"))?;
        value["kind"] = serde_json::json!(OWNED_KIND);
        value[LEASE_KEY] =
            serde_json::to_value(lease).map_err(|_| invalid("encode Inbox lease"))?;
        let bytes = serde_json::to_vec_pretty(&value).map_err(|_| invalid("encode Inbox lease"))?;
        if bytes.len() > self.max_transport_bytes() {
            return Err(invalid("Inbox lease transport exceeds byte limit"));
        }
        filesystem
            .write(path, &bytes)
            .await
            .map_err(|error| lease_job_error(error, |error| error.to_string()))
    }

    fn owned_name(generation: u64, token: &SessionInboxLeaseToken) -> String {
        format!(
            "{generation:020}-owned-{}-{}.json",
            token.epoch, token.incarnation
        )
    }

    fn owned_claim(
        wrapper: InboxMessage,
        generation: u64,
        claim_id: String,
        lease: StoredLease,
        target: &str,
    ) -> Result<SessionInboxOwnedClaim, SessionInboxError> {
        if wrapper.kind != InboxKind::SessionEnvelope {
            return Err(invalid("unexpected Inbox kind"));
        }
        let envelope: SessionMessageEnvelope =
            serde_json::from_value(wrapper.body).map_err(|_| invalid("invalid Inbox envelope"))?;
        envelope
            .validate()
            .map_err(|_| invalid("invalid Inbox envelope"))?;
        if envelope.target_session_id != target {
            return Err(invalid("Inbox target mismatch"));
        }
        Ok(SessionInboxOwnedClaim {
            claim: SessionInboxClaim {
                envelope,
                generation,
                activation_policy: lease.policy,
                claim_id,
            },
            lease: lease.token,
        })
    }

    async fn actor_input_lease_request(
        &self,
        dir: &Path,
        filesystem: &OwnedFilesystem,
        consumer: &SessionInboxConsumerId,
    ) -> Result<SessionInboxLeaseRequest, SessionInboxError> {
        if self.root_owner.is_none() && self.child_owner.is_none() {
            return Err(invalid("Actor Inbox owner missing"));
        }
        let consumer = consumer.clone();
        filesystem
            .job_with_actor_deadline("begin-actor-input-lease", dir, move |_, _, deadline| {
                let actor_deadline = require_actor_deadline(deadline)?;
                let now = Utc::now();
                Ok(SessionInboxLeaseRequest {
                    consumer,
                    now,
                    duration: (actor_deadline - now).min(ACTOR_INPUT_LEASE),
                })
            })
            .await
            .map_err(|error| lease_job_error(error, |error| error.to_string()))
    }

    pub(crate) fn bound_to_root(
        &self,
        owner: &bamboo_domain::RootActorRuntimeWrite,
        sessions: &Path,
    ) -> bool {
        self.sessions.root_sessions_directory() == sessions
            && self.child_owner.is_none()
            && self.root_owner.as_ref().is_some_and(|bound| {
                bound.fence == owner.fence
                    && bound.created_at == owner.created_at
                    && bound.conversation_generation == owner.conversation_generation
            })
    }

    // Read-only empty observation. The caller retains the matching Actor
    // guard. Any contention, uncertain format, pending rotation or unrecognized
    // entry goes to the full owned-claim path after all guards are released.
    pub(crate) fn try_empty_root_input(&self) -> bool {
        self.empty_root_under_lock().unwrap_or(false)
    }

    fn empty_root_under_lock(&self) -> std::io::Result<bool> {
        let Some(owner) = self.root_owner.as_ref() else {
            return Ok(false);
        };
        let dir = self
            .sessions
            .root_sessions_directory()
            .join(&owner.fence.actor_id)
            .join(INBOX_DIR);
        let Ok(_process) = self.process_lock(&dir).try_lock_owned() else {
            return Ok(false);
        };
        if !std::fs::symlink_metadata(&dir)?.is_dir()
            || !std::fs::symlink_metadata(dir.join(OPERATION_LOCK_FILE))?.is_file()
        {
            return Ok(false);
        }
        let anchor = anchor::InboxAnchor::acquire(&dir)?;
        let file = anchor.open_lock(OPERATION_LOCK_FILE)?;
        FileExt::try_lock_exclusive(&file)?;
        let _file = FileOperationLock(file);
        for name in [ACTIVATION_GENERATION_FILE, INTERRUPT_GENERATION_FILE] {
            let Some(bytes) = anchor.read_existing(&dir.join(name), 4096)? else {
                return Ok(false);
            };
            let header: VersionedActivationWatermark = serde_json::from_slice(&bytes)?;
            if header.version != 3
                || (name == ACTIVATION_GENERATION_FILE && header.interrupt_snapshot.is_none())
            {
                return Ok(false);
            }
        }
        for queue in ["new", "cur", "corrupt", DEAD_LETTER_DIR] {
            let path = dir.join(queue);
            if !std::fs::symlink_metadata(&path)?.is_dir() {
                return Ok(false);
            }
            if matches!(queue, "new" | "cur")
                && std::fs::read_dir(path)?.next().transpose()?.is_some()
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(super) async fn claim_owned_impl(
        &self,
        target: &str,
        limit: usize,
        run: Option<&str>,
        timing: LeaseTiming<'_>,
        receipt: Option<&SessionInboxReceipt>,
        filter: InputFilter,
    ) -> Result<Vec<SessionInboxOwnedClaim>, SessionInboxError> {
        if receipt.is_some_and(|receipt| receipt.generation == 0) {
            return Err(invalid("Inbox receipt generation must be nonzero"));
        }
        if receipt.is_some()
            && self
                .root_owner
                .as_ref()
                .is_some_and(|owner| run != Some(owner.fence.run_id.as_str()))
        {
            return Err(invalid(
                "Root Inbox run differs from its execution capability",
            ));
        }
        if self
            .child_owner
            .as_ref()
            .is_some_and(|owner| run != Some(owner.fence.run_id.as_str()))
        {
            return Err(invalid(
                "Child Inbox run differs from its execution capability",
            ));
        }
        let absolute = match &timing {
            LeaseTiming::Absolute(request) => Some((*request, request.expires_at()?)),
            LeaseTiming::ActorInput { .. } => None,
        };
        #[cfg(test)]
        let _scope_drop = ScopeDrop(self.owned_scope_drop.clone());
        let (dir, filesystem) = self.owned_filesystem(target).await?;
        let (filesystem, absolute_request) = if let Some((request, deadline)) = absolute {
            let filesystem = self.root_lease_filesystem(filesystem, deadline)?;
            let mut request = request.clone();
            if self.root_owner.is_some() || self.child_owner.is_some() {
                request.now = Utc::now();
                if deadline <= request.now {
                    // No queue operation has started under this request.
                    return Err(SessionInboxError::ClaimLeaseExpired);
                }
                request.duration = deadline - request.now;
            }
            (filesystem, Some(request))
        } else {
            (filesystem, None)
        };
        for queue in ["new", "cur", "corrupt", DEAD_LETTER_DIR] {
            filesystem.create_dir(&dir.join(queue)).await?;
        }
        self.ensure_owned_format(&dir, &filesystem).await?;
        self.recover_dead_letter_rotations(&dir, target, &filesystem)
            .await?;
        let prefix = Self::read_activation_generation(&dir).await?;
        let interrupt = Self::read_interrupt_generation(&dir).await?;
        let mut entries = Self::owned_queue_entries(&dir, "cur", &filesystem).await?;
        entries.extend(Self::owned_queue_entries(&dir, "new", &filesystem).await?);
        entries.sort_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1)));
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let (request, mut selected) = match timing {
            LeaseTiming::Absolute(_) => (absolute_request.expect("validated absolute lease"), None),
            LeaseTiming::ActorInput { consumer, selected } => {
                // All canonical writer and Inbox guards, including the
                // cross-process lock, are held before the lease clock starts.
                (
                    self.actor_input_lease_request(&dir, &filesystem, consumer)
                        .await?,
                    selected,
                )
            }
        };
        let expires_at = request.expires_at()?;
        let mut result = Vec::new();
        for (generation, _, path) in entries {
            if result.len() >= limit.min(self.limits.max_claim_batch) {
                break;
            }
            // Select while retaining the exact same lifecycle/Actor, process
            // and filesystem guards as the lease CAS. No inspection result
            // authorizes a later generic claim or cleanup of a sibling.
            if receipt.is_some_and(|receipt| receipt.generation != generation) {
                continue;
            }
            let (wrapper, stored) = self.read_owned_transport(&path).await?;
            let intent = Self::activation_intent(&wrapper.body)?;
            if self.root_owner.is_none()
                && intent
                    .as_ref()
                    .and_then(SessionInboxActivationIntent::root_chat_mode)
                    .is_some()
            {
                continue;
            }
            let activation = Self::message_activation_intent(&wrapper.body)?;
            if intent
                .as_ref()
                .is_some_and(|intent| !intent.admits_run(run))
            {
                continue;
            }
            if !Self::eligible(generation, prefix, activation.clone()) {
                continue;
            }
            let envelope: SessionMessageEnvelope = serde_json::from_value(wrapper.body.clone())
                .map_err(|_| invalid("invalid Inbox envelope"))?;
            envelope
                .validate()
                .map_err(|_| invalid("invalid Inbox envelope"))?;
            if envelope.target_session_id != target {
                return Err(invalid("Inbox target mismatch"));
            }
            if receipt.is_some_and(|receipt| receipt.id != envelope.id) {
                continue;
            }
            if envelope.is_child_wait_expiry_notice()
                && (receipt.is_none()
                    || self.root_owner.is_none()
                    || intent.is_some()
                    || activation.as_ref().and_then(|intent| intent.policy().ok())
                        != Some(SessionActivationPolicy::RespectSpecificWait)
                    || envelope.child_wait_expiry().is_none())
            {
                continue;
            }
            if !filter.accepts(&envelope, &wrapper.body, intent.as_ref()) {
                continue;
            }
            // Receipt publication is terminal even if a process stopped before
            // removing cur. Never mint a successor over this admitted input.
            if let Some(receipt) = Self::admitted_receipt(&dir, &envelope).await? {
                if receipt.delivery.generation != generation
                    || receipt.intent != intent
                    || !StoredLease::same_optional_identity(receipt.lease.as_ref(), stored.as_ref())
                {
                    return Err(invalid("Inbox terminal lease mismatch"));
                }
                let terminal_filesystem = if let Some(owner) = &self.root_owner {
                    let proof = self.sessions.root_inbox_terminal_check(owner, &envelope);
                    filesystem.clone().with_check(proof)
                } else if let Some(owner) = &self.child_owner {
                    filesystem
                        .clone()
                        .with_check(self.sessions.child_inbox_terminal_check(owner, &envelope))
                } else {
                    filesystem.clone()
                };
                terminal_filesystem.remove(&path).await?;
                continue;
            }
            if let Some(handle) = envelope.background_exec_completion_handle() {
                let Some((_, actor_required)) = self
                    .background_exec_target(&dir, &filesystem, &path, &envelope, handle, generation)
                    .await?
                else {
                    continue;
                };
                // A Root can consume its background result only as the exact
                // selected continuation. A newer active Run's batch may not
                // claim it as ordinary input.
                if actor_required && receipt.is_none() {
                    continue;
                }
                if activation.as_ref().and_then(|intent| intent.policy().ok())
                    != Some(SessionActivationPolicy::RespectSpecificWait)
                {
                    continue;
                }
            }
            if let Some(completion) = envelope.mcp_task_completion() {
                if self.root_owner.is_none()
                    || self
                        .mcp_task_target(&dir, &filesystem, &path, target, &completion)
                        .await?
                        .is_none()
                {
                    continue;
                }
            }
            if let Some(lease) = stored.as_ref() {
                if lease.dead_lettered_at.is_some() && lease.retry_requested_at.is_none() {
                    return Err(invalid("dead-letter marker outside claimed queue"));
                }
                if lease.retry_requested_at.is_some()
                    && path.parent() != Some(dir.join("new").as_path())
                {
                    return Err(invalid("Inbox manual retry outside pending queue"));
                }
                if lease
                    .retry_after
                    .is_some_and(|deadline| deadline > request.now)
                {
                    continue;
                }
            }
            if run.is_some_and(|run| envelope.waits_for_successor_of_run(run)) {
                continue;
            }
            let lease = match stored {
                Some(lease)
                    if lease.retry_requested_at.is_none()
                        && lease.token.expires_at > request.now =>
                {
                    if lease.token.consumer != request.consumer {
                        continue;
                    }
                    lease
                }
                previous => StoredLease {
                    version: 1,
                    policy: match previous.as_ref() {
                        Some(lease) => lease.policy,
                        None => Self::effective_activation_policy(
                            generation, prefix, interrupt, activation,
                        )?,
                    },
                    token: SessionInboxLeaseToken {
                        consumer: request.consumer.clone(),
                        epoch: previous
                            .as_ref()
                            .map_or(Some(1), |lease| lease.token.epoch.checked_add(1))
                            .ok_or_else(|| invalid("Inbox lease epoch exhausted"))?,
                        expires_at,
                        incarnation: uuid::Uuid::new_v4().to_string(),
                    },
                    failure_count: previous.as_ref().map_or(0, |lease| {
                        if lease.retry_requested_at.is_some() {
                            0
                        } else {
                            lease.failure_count
                        }
                    }),
                    reclaim_count: Some(match previous.as_ref() {
                        Some(lease)
                            if lease.retry_requested_at.is_none()
                                && lease.retry_after.is_none() =>
                        {
                            lease
                                .reclaim_count()
                                .checked_add(1)
                                .ok_or_else(|| invalid("Inbox reclaim counter exhausted"))?
                        }
                        Some(lease) => lease.reclaim_count(),
                        None => 0,
                    }),
                    manual_retry_count: match previous.as_ref() {
                        Some(lease) if lease.retry_requested_at.is_some() => lease
                            .manual_retry_count
                            .checked_add(1)
                            .ok_or_else(|| invalid("Inbox manual retry counter exhausted"))?,
                        Some(lease) => lease.manual_retry_count,
                        None => 0,
                    },
                    last_error_code: previous.as_ref().and_then(|lease| {
                        if lease.retry_requested_at.is_some() {
                            None
                        } else {
                            lease.last_error_code.clone()
                        }
                    }),
                    retry_after: None,
                    dead_lettered_at: None,
                    retry_requested_at: None,
                },
            };
            let name = Self::owned_name(generation, &lease.token);
            let canonical = dir.join("cur").join(&name);
            if let Some(selected) = selected.as_deref_mut() {
                *selected = Some(SessionInboxReceipt {
                    id: envelope.id,
                    generation,
                });
            }
            let lease_filesystem =
                self.root_lease_filesystem(filesystem.clone(), lease.token.expires_at)?;
            // The unknown kind first fences an old already-held ACK at the
            // old path. Rename then fences it at the path boundary as well.
            self.write_owned_transport(&path, &wrapper, &lease, &lease_filesystem)
                .await?;
            #[cfg(test)]
            if self.owned_after_write_failure {
                return Err(invalid("injected Inbox lease rename failure"));
            }
            if path != canonical {
                #[cfg(feature = "test-utils")]
                self.wait_for_root_lease_expiry_for_testing(
                    Some(&lease),
                    RootLeasePhase::ClaimMove,
                )
                .await;
                if tokio::fs::try_exists(&canonical).await? {
                    return Err(invalid("Inbox lease incarnation already exists"));
                }
                lease_filesystem
                    .rotate(&path, &canonical)
                    .await
                    .map_err(|error| lease_job_error(error, |error| error.to_string()))?;
            }
            result.push(Self::owned_claim(wrapper, generation, name, lease, target)?);
        }
        Ok(result)
    }

    // Called only inside a complete std job that owns the actual joint guard.
    // Existing v3 decoder/caps and lease identity remain the authority.
    pub(crate) fn locked_input_claim(
        &self,
        dir: &Path,
        target: &str,
        claim: &SessionInboxOwnedClaim,
        now: DateTime<Utc>,
    ) -> Result<(SessionMessageEnvelope, Option<SessionInboxActivationIntent>), SessionInboxError>
    {
        self.locked_owned_claim(dir, target, claim, now, false)
    }

    pub(crate) fn locked_owned_claim(
        &self,
        dir: &Path,
        target: &str,
        claim: &SessionInboxOwnedClaim,
        now: DateTime<Utc>,
        allow_terminal: bool,
    ) -> Result<(SessionMessageEnvelope, Option<SessionInboxActivationIntent>), SessionInboxError>
    {
        self.locked_owned_claim_with_message_policy(dir, target, claim, now, allow_terminal)
            .map(|input| (input.envelope, input.intent))
    }

    pub(crate) fn locked_owned_claim_with_message_policy(
        &self,
        dir: &Path,
        target: &str,
        claim: &SessionInboxOwnedClaim,
        now: DateTime<Utc>,
        allow_terminal: bool,
    ) -> Result<LockedInput, SessionInboxError> {
        use std::io::Read;
        let storage = |error: std::io::Error| SessionInboxError::Storage(error.to_string());
        let read = |path: &Path| -> Result<Vec<u8>, SessionInboxError> {
            let file = File::open(path).map_err(storage)?;
            let limit = self.max_transport_bytes();
            if !file.metadata().map_err(storage)?.is_file() {
                return Err(invalid("invalid owned input file"));
            }
            let mut bytes = Vec::new();
            file.take(limit as u64 + 1)
                .read_to_end(&mut bytes)
                .map_err(storage)?;
            if bytes.len() > limit {
                return Err(invalid("Inbox lease transport exceeds byte limit"));
            }
            Ok(bytes)
        };
        Self::validate_claim_name(&claim.claim.claim_id)?;
        let activation: VersionedActivationWatermark =
            serde_json::from_slice(&read(&dir.join(ACTIVATION_GENERATION_FILE))?)
                .map_err(|_| invalid("invalid owned activation watermark"))?;
        let interrupt: VersionedActivationWatermark =
            serde_json::from_slice(&read(&dir.join(INTERRUPT_GENERATION_FILE))?)
                .map_err(|_| invalid("invalid owned interrupt watermark"))?;
        if activation.version != 3
            || activation.interrupt_snapshot.is_none()
            || interrupt.version != 3
        {
            return Err(invalid("owned input requires v3 watermarks"));
        }
        let (wrapper, stored) =
            Self::decode_owned_wrapper(&read(&dir.join("cur").join(&claim.claim.claim_id))?)?;
        let stored = stored.ok_or_else(|| invalid("Inbox lease missing"))?;
        let intent = Self::activation_intent(&wrapper.body)?;
        let activation_intent = Self::message_activation_intent(&wrapper.body)?;
        let message_policy = activation_intent
            .as_ref()
            .map(|intent| intent.policy())
            .transpose()?;
        if !stored.same_identity(&claim.lease)
            || stored.policy != claim.claim.activation_policy
            || Self::owned_name(claim.claim.generation, &stored.token) != claim.claim.claim_id
            || !Self::eligible(
                claim.claim.generation,
                activation.generation,
                activation_intent,
            )
        {
            return Err(invalid("Inbox claim lost or ineligible"));
        }
        if stored.token.expires_at <= now {
            return Err(SessionInboxError::OwnedLeaseExpired);
        }
        let work_peer_binding = wrapper
            .body
            .get(WORK_PEER_BINDING)
            .map(|value| {
                value
                    .as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| invalid("invalid Work peer binding"))
            })
            .transpose()?;
        let actual = Self::owned_claim(
            wrapper,
            claim.claim.generation,
            claim.claim.claim_id.clone(),
            stored,
            target,
        )?;
        if actual.claim != claim.claim {
            return Err(invalid("Inbox claim mismatch"));
        }
        match std::fs::symlink_metadata(Self::admitted_path(dir, &actual.claim.envelope.id)) {
            Ok(_) if !allow_terminal => return Err(invalid("Inbox claim is already terminal")),
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(SessionInboxError::Storage(error.to_string())),
        }
        Ok(LockedInput {
            envelope: actual.claim.envelope,
            intent,
            message_policy,
            work_peer_binding,
        })
    }

    async fn current_owned(
        &self,
        dir: &Path,
        target: &str,
        claim: &SessionInboxOwnedClaim,
        now: DateTime<Utc>,
    ) -> Result<(InboxMessage, StoredLease), SessionInboxError> {
        Self::validate_claim_name(&claim.claim.claim_id)?;
        if claim.claim.envelope.target_session_id != target {
            return Err(invalid("Inbox target mismatch"));
        }
        if !Self::owned_enabled(dir).await? {
            return Err(invalid("owned lease requires v3 watermarks"));
        }
        let (wrapper, stored) = self
            .read_owned_transport(&dir.join("cur").join(&claim.claim.claim_id))
            .await?;
        let stored = stored.ok_or_else(|| invalid("Inbox lease missing"))?;
        if !stored.same_identity(&claim.lease)
            || stored.policy != claim.claim.activation_policy
            || Self::owned_name(claim.claim.generation, &stored.token) != claim.claim.claim_id
        {
            return Err(invalid("Inbox lease lost"));
        }
        if stored.token.expires_at <= now {
            return Err(SessionInboxError::OwnedLeaseExpired);
        }
        let actual = Self::owned_claim(
            wrapper.clone(),
            claim.claim.generation,
            claim.claim.claim_id.clone(),
            stored.clone(),
            target,
        )?;
        if actual.claim != claim.claim {
            return Err(invalid("Inbox claim mismatch"));
        }
        Ok((wrapper, stored))
    }

    pub(super) async fn renew_owned_impl(
        &self,
        target: &str,
        claim: &SessionInboxOwnedClaim,
        request: &SessionInboxLeaseRequest,
    ) -> Result<SessionInboxOwnedClaim, SessionInboxError> {
        let expires_at = request.expires_at()?;
        if request.consumer != claim.lease.consumer {
            return Err(invalid("Inbox lease consumer mismatch"));
        }
        #[cfg(test)]
        let _scope_drop = ScopeDrop(self.owned_scope_drop.clone());
        let (dir, filesystem) = self.owned_filesystem(target).await?;
        let filesystem = self.root_lease_filesystem(filesystem, expires_at)?;
        let filesystem = if self.root_owner.is_some() || self.child_owner.is_some() {
            self.exact_claim_filesystem(filesystem, &dir, target, claim, false)
        } else {
            filesystem
        };
        let now = if self.root_owner.is_some() || self.child_owner.is_some() {
            Utc::now()
        } else {
            request.now
        };
        let (wrapper, mut stored) = self.current_owned(&dir, target, claim, now).await?;
        #[cfg(test)]
        if let Some((entered, release)) = &self.owned_renew_pause {
            entered.notify_one();
            release.notified().await;
        }
        stored.token.expires_at = stored.token.expires_at.max(expires_at);
        let filesystem = self.root_lease_filesystem(filesystem, stored.token.expires_at)?;
        self.write_owned_transport(
            &dir.join("cur").join(&claim.claim.claim_id),
            &wrapper,
            &stored,
            &filesystem,
        )
        .await?;
        Self::owned_claim(
            wrapper,
            claim.claim.generation,
            claim.claim.claim_id.clone(),
            stored,
            target,
        )
    }

    pub(super) async fn ack_owned_impl(
        &self,
        target: &str,
        claim: &SessionInboxOwnedClaim,
        now: DateTime<Utc>,
    ) -> Result<(), SessionInboxError> {
        if bamboo_domain::is_scoped_loop_control(&claim.claim.envelope) {
            return Err(invalid("Loop controls require checkpoint-before-ACK"));
        }
        Self::validate_claim_name(&claim.claim.claim_id)?;
        if claim.claim.envelope.target_session_id != target {
            return Err(invalid("Inbox target mismatch"));
        }
        #[cfg(test)]
        let _scope_drop = ScopeDrop(self.owned_scope_drop.clone());
        let (dir, filesystem) = self.owned_filesystem(target).await?;
        // Check the terminal proof first; an exact ACK retry remains terminal
        // even after the lease would expire. A stale epoch cannot borrow it.
        if let Some(receipt) = Self::admitted_receipt(&dir, &claim.claim.envelope).await? {
            if receipt.delivery.generation != claim.claim.generation
                || receipt.lease.as_ref().is_none_or(|lease| {
                    !lease.same_identity(&claim.lease)
                        || lease.policy != claim.claim.activation_policy
                })
                || Self::owned_name(claim.claim.generation, &claim.lease) != claim.claim.claim_id
            {
                return Err(invalid("Inbox terminal lease mismatch"));
            }
            let lease = receipt.lease.as_ref().expect("validated terminal lease");
            return self
                .ack_unlocked(
                    &dir,
                    target,
                    &claim.claim,
                    AckAuthority::Owned {
                        lease,
                        filesystem: &filesystem,
                        post_receipt_cleanup: None,
                    },
                )
                .await;
        }
        let filesystem = if let Some(owner) = &self.root_owner {
            filesystem.with_check(
                self.sessions
                    .root_inbox_terminal_check(owner, &claim.claim.envelope),
            )
        } else if let Some(owner) = &self.child_owner {
            filesystem.with_check(
                self.sessions
                    .child_inbox_terminal_check(owner, &claim.claim.envelope),
            )
        } else {
            filesystem
        };
        self.ack_owned_with_filesystem(&dir, target, claim, now, filesystem, None)
            .await
    }

    pub(crate) async fn ack_owned_with_filesystem(
        &self,
        dir: &Path,
        target: &str,
        claim: &SessionInboxOwnedClaim,
        now: DateTime<Utc>,
        filesystem: OwnedFilesystem,
        post_receipt_cleanup: Option<&OwnedFilesystem>,
    ) -> Result<(), SessionInboxError> {
        let filesystem = if self.root_owner.is_some() || self.child_owner.is_some() {
            self.exact_claim_filesystem(filesystem, dir, target, claim, true)
        } else {
            filesystem
        };
        let now = if self.root_owner.is_some() || self.child_owner.is_some() {
            Utc::now()
        } else {
            now
        };
        let (_, stored) = self.current_owned(dir, target, claim, now).await?;
        #[cfg(test)]
        if let Some((entered, release)) = &self.owned_ack_pause {
            entered.notify_one();
            release.notified().await;
        }
        self.ack_unlocked(
            dir,
            target,
            &claim.claim,
            AckAuthority::Owned {
                lease: &stored,
                filesystem: &filesystem,
                post_receipt_cleanup,
            },
        )
        .await
    }

    fn root_lease_filesystem(
        &self,
        filesystem: OwnedFilesystem,
        deadline: DateTime<Utc>,
    ) -> Result<OwnedFilesystem, SessionInboxError> {
        Ok(if self.root_owner.is_some() {
            filesystem.with_verified_actor_lease(move |current| {
                SessionStoreV2::validate_root_inbox_deadline(current, deadline)
            })
        } else if let Some(owner) = &self.child_owner {
            filesystem.with_check(self.sessions.child_inbox_lease_check(owner, deadline))
        } else {
            filesystem
        })
    }

    fn exact_claim_filesystem(
        &self,
        filesystem: OwnedFilesystem,
        dir: &Path,
        target: &str,
        claim: &SessionInboxOwnedClaim,
        allow_terminal: bool,
    ) -> OwnedFilesystem {
        let inbox = self.clone();
        let dir = dir.to_owned();
        let target = target.to_owned();
        let claim = claim.clone();
        filesystem.with_check(Arc::new(move || {
            inbox
                .locked_owned_claim(&dir, &target, &claim, Utc::now(), allow_terminal)
                .map(|_| ())
                .map_err(std::io::Error::other)
        }))
    }

    pub(super) async fn release_owned_impl(
        &self,
        target: &str,
        claim: &SessionInboxOwnedClaim,
    ) -> Result<(), SessionInboxError> {
        let (dir, filesystem) = self.owned_filesystem(target).await?;
        let filesystem = self.exact_claim_filesystem(filesystem, &dir, target, claim, false);
        let (wrapper, mut stored) = self.current_owned(&dir, target, claim, Utc::now()).await?;
        // Keep the original typed transport and all retry/failure evidence.
        // The next consumer reclaims it with a strictly greater epoch.
        stored.token.expires_at = Utc::now();
        self.write_owned_transport(
            &dir.join("cur").join(&claim.claim.claim_id),
            &wrapper,
            &stored,
            &filesystem,
        )
        .await
    }

    pub(super) async fn fail_owned_impl(
        &self,
        target: &str,
        claim: &SessionInboxOwnedClaim,
        report: &SessionInboxFailureReport,
    ) -> Result<SessionInboxFailureOutcome, SessionInboxError> {
        report.validate()?;
        let (dir, filesystem) = self.owned_filesystem(target).await?;
        let (wrapper, mut stored) = self.current_owned(&dir, target, claim, report.now).await?;
        if Self::admitted_receipt(&dir, &claim.claim.envelope)
            .await?
            .is_some()
        {
            return Err(invalid("Inbox claim is already terminal"));
        }
        stored.failure_count = stored
            .failure_count
            .checked_add(1)
            .filter(|count| *count <= MAX_EXPLICIT_FAILURES)
            .ok_or_else(|| invalid("Inbox failure limit exhausted"))?;
        stored.last_error_code = Some(report.error_code.clone());
        // Writing a changed token first fences any ACK already holding this
        // claim. The path stays in cur until a retry becomes eligible.
        stored.token.expires_at = report.now;
        let path = dir.join("cur").join(&claim.claim.claim_id);
        let outcome = if stored.failure_count == MAX_EXPLICIT_FAILURES {
            stored.retry_after = None;
            stored.dead_lettered_at = Some(report.now);
            stored.retry_requested_at = None;
            SessionInboxFailureOutcome::DeadLettered {
                failure_count: stored.failure_count,
            }
        } else {
            let delay = retry_delay(
                &claim.claim.envelope.id,
                claim.claim.generation,
                stored.failure_count,
            );
            let retry_after = report
                .now
                .checked_add_signed(delay)
                .ok_or_else(|| invalid("Inbox retry deadline overflow"))?;
            stored.retry_after = Some(retry_after);
            SessionInboxFailureOutcome::RetryScheduled {
                failure_count: stored.failure_count,
                retry_after,
            }
        };
        self.write_owned_transport(&path, &wrapper, &stored, &filesystem)
            .await?;
        if matches!(outcome, SessionInboxFailureOutcome::DeadLettered { .. }) {
            let dead_dir = dir.join(DEAD_LETTER_DIR);
            filesystem.create_dir(&dead_dir).await?;
            let destination = dead_dir.join(&claim.claim.claim_id);
            if tokio::fs::try_exists(&destination).await? {
                return Err(invalid("Inbox dead-letter incarnation already exists"));
            }
            filesystem.rotate(&path, &destination).await?;
        }
        Ok(outcome)
    }

    pub(super) async fn inspect_dead_letters_impl(
        &self,
        target: &str,
        limit: usize,
        principal: &SessionInboxAdministrationPrincipal,
    ) -> Result<Vec<SessionInboxDeadLetterInspection>, SessionInboxError> {
        let (dir, filesystem) = self.owned_filesystem(target).await?;
        self.authorize_administration(target, principal).await?;
        self.recover_dead_letter_rotations(&dir, target, &filesystem)
            .await?;
        let mut entries = Self::owned_queue_entries(&dir, DEAD_LETTER_DIR, &filesystem).await?;
        entries.sort_by_key(|entry| entry.0);
        let mut result = Vec::new();
        for (generation, _, path) in entries {
            if result.len() >= limit.min(self.limits.max_claim_batch) {
                break;
            }
            let (wrapper, stored) = self.read_owned_transport(&path).await?;
            let stored = stored.ok_or_else(|| invalid("dead letter has no owned lease"))?;
            let claim = Self::owned_claim(
                wrapper,
                generation,
                path.file_name()
                    .ok_or_else(|| invalid("dead letter has no filename"))?
                    .to_string_lossy()
                    .into_owned(),
                stored.clone(),
                target,
            )?;
            let dead_lettered_at = stored
                .dead_lettered_at
                .ok_or_else(|| invalid("dead letter has no terminal marker"))?;
            result.push(SessionInboxDeadLetterInspection {
                id: claim.claim.envelope.id,
                generation,
                failure_count: stored.failure_count,
                last_error_code: stored
                    .last_error_code
                    .ok_or_else(|| invalid("dead letter has no error code"))?,
                dead_lettered_at,
            });
        }
        Ok(result)
    }

    pub(super) async fn retry_dead_letter_impl(
        &self,
        target: &str,
        id: &SessionMessageId,
        generation: u64,
        now: DateTime<Utc>,
        principal: &SessionInboxAdministrationPrincipal,
    ) -> Result<SessionInboxReceipt, SessionInboxError> {
        if generation == 0 {
            return Err(invalid("invalid dead-letter generation"));
        }
        let (dir, filesystem) = self.owned_filesystem(target).await?;
        self.authorize_administration(target, principal).await?;
        self.recover_dead_letter_rotations(&dir, target, &filesystem)
            .await?;
        let mut selected = None;
        for (candidate_generation, name, path) in
            Self::owned_queue_entries(&dir, DEAD_LETTER_DIR, &filesystem).await?
        {
            if candidate_generation != generation {
                continue;
            }
            let (wrapper, stored) = self.read_owned_transport(&path).await?;
            let stored = stored.ok_or_else(|| invalid("dead letter has no owned lease"))?;
            let claim = Self::owned_claim(
                wrapper.clone(),
                generation,
                name.clone(),
                stored.clone(),
                target,
            )?;
            if claim.claim.envelope.id != *id {
                continue;
            }
            if selected.is_some() {
                return Err(invalid("duplicate dead-letter message id"));
            }
            selected = Some((name, path, wrapper, stored, claim.claim.envelope));
        }
        let (name, path, wrapper, mut stored, envelope) =
            selected.ok_or_else(|| invalid("dead letter not found"))?;
        if Self::admitted_receipt(&dir, &envelope).await?.is_some() {
            return Err(invalid("dead letter is already terminal"));
        }
        let dead_at = stored
            .dead_lettered_at
            .ok_or_else(|| invalid("dead letter has no terminal marker"))?;
        if now < dead_at || stored.failure_count != MAX_EXPLICIT_FAILURES {
            return Err(invalid("dead letter retry has invalid history"));
        }
        if stored.retry_requested_at.is_none() {
            stored.retry_requested_at = Some(now);
            // Durable intent precedes the atomic move. A retry interrupted
            // here may be repeated with the same exact selector.
            self.write_owned_transport(&path, &wrapper, &stored, &filesystem)
                .await?;
        }
        let destination = dir.join("new").join(name);
        if tokio::fs::try_exists(&destination).await? {
            return Err(invalid("Inbox retry incarnation already exists"));
        }
        filesystem.rotate(&path, &destination).await?;
        Ok(SessionInboxReceipt {
            id: id.clone(),
            generation,
        })
    }

    pub(super) async fn inspect_owned_impl(
        &self,
        target: &str,
        limit: usize,
        now: DateTime<Utc>,
    ) -> Result<Vec<SessionInboxLeaseInspection>, SessionInboxError> {
        #[cfg(test)]
        let _scope_drop = ScopeDrop(self.owned_scope_drop.clone());
        let (dir, filesystem) = self.owned_filesystem(target).await?;
        let mut entries = Self::owned_queue_entries(&dir, "cur", &filesystem).await?;
        entries.extend(Self::owned_queue_entries(&dir, "new", &filesystem).await?);
        entries.sort_by_key(|entry| entry.0);
        let mut result = Vec::new();
        for (generation, _, path) in entries {
            if result.len() >= limit.min(self.limits.max_claim_batch) {
                break;
            }
            let (_, lease) = self.read_owned_transport(&path).await?;
            if let Some(lease) = lease {
                if !Self::owned_enabled(&dir).await? {
                    return Err(invalid("owned lease requires v3 watermarks"));
                }
                result.push(SessionInboxLeaseInspection {
                    generation,
                    epoch: lease.token.epoch,
                    expires_at: lease.token.expires_at,
                    expired: lease.token.expires_at <= now,
                    reclaim_count: lease.reclaim_count(),
                    manual_retry_count: lease.manual_retry_count,
                    failure_count: lease.failure_count,
                    last_error_code: lease.last_error_code,
                    retry_after: lease.retry_after,
                });
            }
        }
        Ok(result)
    }

    fn wake_envelope(
        wrapper: &InboxMessage,
        target: &str,
    ) -> Result<SessionMessageEnvelope, SessionInboxError> {
        let envelope: SessionMessageEnvelope = serde_json::from_value(wrapper.body.clone())
            .map_err(|_| invalid("invalid Inbox envelope"))?;
        envelope
            .validate()
            .map_err(|_| invalid("invalid Inbox envelope"))?;
        if envelope.target_session_id != target {
            return Err(invalid("Inbox target mismatch"));
        }
        Ok(envelope)
    }

    async fn background_exec_target(
        &self,
        dir: &Path,
        filesystem: &OwnedFilesystem,
        path: &Path,
        envelope: &SessionMessageEnvelope,
        handle: &str,
        generation: u64,
    ) -> Result<Option<(DateTime<Utc>, bool)>, SessionInboxError> {
        let target = self
            .sessions
            .background_exec_completion_target_under_lifecycle(envelope, handle, generation)
            .await?;
        if target.is_none() {
            let name = path
                .file_name()
                .and_then(|name| name.to_str())
                .ok_or_else(|| invalid("invalid background exec receipt filename"))?;
            // Retain the result bytes as an existing Inbox tombstone while
            // retiring this receipt from scheduling and model admission.
            filesystem.cancel_if_absent(dir, path, name).await?;
        }
        Ok(target)
    }

    async fn mcp_task_target(
        &self,
        dir: &Path,
        filesystem: &OwnedFilesystem,
        path: &Path,
        target: &str,
        completion: &SessionMcpTaskCompletion,
    ) -> Result<Option<DateTime<Utc>>, SessionInboxError> {
        if self
            .sessions
            .mcp_task_conversation_is_current(target, &completion.conversation)
            .await?
        {
            return Ok(Some(completion.conversation.session_created_at()));
        }
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| invalid("invalid MCP task completion receipt filename"))?;
        filesystem.cancel_if_absent(dir, path, name).await?;
        Ok(None)
    }

    /// The caller retains Inbox and lifecycle authority. This is only a
    /// nomination: admission still checks the exact receipt against the Actor.
    async fn runtime_startup_target_birth(
        &self,
        envelope: &SessionMessageEnvelope,
        generation: u64,
        original_intent: Option<&SessionInboxActivationIntent>,
        coordinator_policy: Option<SessionActivationPolicy>,
    ) -> Result<Option<DateTime<Utc>>, SessionInboxError> {
        if original_intent.is_some()
            || coordinator_policy != Some(SessionActivationPolicy::RespectSpecificWait)
        {
            return Ok(None);
        }
        let birth = if envelope.is_child_wait_expiry_notice() {
            self.sessions
                .child_wait_expiry_birth_under_lifecycle(envelope, generation)
                .await
        } else {
            return Ok(None);
        };
        birth.map_err(|error| SessionInboxError::Storage(error.to_string()))
    }

    pub(super) async fn inspect_runtime_startup_impl(
        &self,
        target: &str,
        generation: u64,
    ) -> Result<Option<bamboo_domain::SessionRuntimeStartup>, SessionInboxError> {
        if generation == 0 {
            return Ok(None);
        }
        let (dir, filesystem) = self.owned_filesystem(target).await?;
        let mut entries = Self::owned_queue_entries(&dir, "cur", &filesystem).await?;
        entries.extend(Self::owned_queue_entries(&dir, "new", &filesystem).await?);
        let mut matches = entries
            .into_iter()
            .filter(|(found, _, _)| *found == generation);
        let Some((_, _, path)) = matches.next() else {
            return Ok(None);
        };
        if matches.next().is_some() {
            return Err(invalid("ambiguous Inbox startup generation"));
        }
        let (wrapper, _) = self.read_owned_transport(&path).await?;
        let envelope = Self::wake_envelope(&wrapper, target)?;
        let original_intent = Self::activation_intent(&wrapper.body)?;
        let coordinator_policy =
            Self::activation_intent_field(&wrapper.body, COORDINATOR_INTENT_KEY)?
                .map(|intent| intent.policy())
                .transpose()?;
        if let Some(handle) = envelope.background_exec_completion_handle() {
            if Self::admitted_receipt(&dir, &envelope).await?.is_some() {
                return Ok(None);
            }
            let target = self
                .background_exec_target(&dir, &filesystem, &path, &envelope, handle, generation)
                .await?;
            return Ok(target.and_then(|(target_created_at, actor)| {
                (actor
                    && original_intent.is_none()
                    && coordinator_policy == Some(SessionActivationPolicy::RespectSpecificWait))
                .then_some(bamboo_domain::SessionRuntimeStartup {
                    receipt: SessionInboxReceipt {
                        id: envelope.id,
                        generation,
                    },
                    target_created_at,
                })
            }));
        }
        // Identity is independent of which candidate is ready, lease expiry,
        // and whether a permanent ACK still needs to remove its transport.
        let target_created_at = if let Some(completion) = envelope.mcp_task_completion() {
            if original_intent
                .as_ref()
                .and_then(|intent| intent.delivery())
                != Some(SessionMessageDeliveryIntent::TriggerTurn)
                || Self::admitted_receipt(&dir, &envelope).await?.is_some()
            {
                return Ok(None);
            }
            self.mcp_task_target(&dir, &filesystem, &path, target, &completion)
                .await?
        } else {
            self.runtime_startup_target_birth(
                &envelope,
                generation,
                original_intent.as_ref(),
                coordinator_policy,
            )
            .await?
        };
        if target_created_at.is_none() && envelope.is_child_wait_expiry_notice() {
            // This generation belongs to the expiry protocol even if its
            // durable disposition is missing or a newer wait superseded it.
            return Err(invalid(
                "child wait expiry startup lacks a current disposition",
            ));
        }
        Ok(
            target_created_at.map(|target_created_at| bamboo_domain::SessionRuntimeStartup {
                receipt: SessionInboxReceipt {
                    id: envelope.id,
                    generation,
                },
                target_created_at,
            }),
        )
    }

    /// Read the first item that a fresh consumer could claim now, or the
    /// earliest eligible lease transition. This holds the same lifecycle,
    /// process and cross-process Inbox locks as `claim_owned_impl` throughout
    /// the scan. The result is only a wake hint; claim still performs its CAS.
    pub(super) async fn inspect_wake_readiness_impl(
        &self,
        target: &str,
        now: DateTime<Utc>,
    ) -> Result<SessionInboxWakeReadiness, SessionInboxError> {
        let (dir, filesystem) = self.owned_filesystem(target).await?;
        for queue in ["new", "cur", "corrupt", DEAD_LETTER_DIR] {
            filesystem.create_dir(&dir.join(queue)).await?;
        }
        // Readiness is a scheduling hint, not a consumer. Upgrading a legacy
        // queue here fences the ordinary Root turn's claim_for_turn before a
        // consumer has opted in to owned claims. claim_owned performs the
        // irreversible format upgrade when an owned consumer actually exists.
        self.recover_dead_letter_rotations(&dir, target, &filesystem)
            .await?;
        let prefix = Self::read_activation_generation(&dir).await?;
        let interrupt = Self::read_interrupt_generation(&dir).await?;
        let mut entries = Self::owned_queue_entries(&dir, "cur", &filesystem).await?;
        entries.extend(Self::owned_queue_entries(&dir, "new", &filesystem).await?);
        entries.sort_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1)));
        let mut result = SessionInboxWakeReadiness::default();
        for (generation, _, path) in entries {
            let (wrapper, stored) = self.read_owned_transport(&path).await?;
            let intent = Self::activation_intent(&wrapper.body)?;
            let activation = Self::message_activation_intent(&wrapper.body)?;
            if !Self::wake_eligible(generation, prefix, activation.clone()) {
                continue;
            }
            let envelope = Self::wake_envelope(&wrapper, target)?;
            if let Some(receipt) = Self::admitted_receipt(&dir, &envelope).await? {
                if receipt.delivery.generation != generation
                    || receipt.intent != intent
                    || !StoredLease::same_optional_identity(receipt.lease.as_ref(), stored.as_ref())
                {
                    return Err(invalid("Inbox terminal lease mismatch"));
                }
                continue;
            }
            let exec_target = if let Some(handle) = envelope.background_exec_completion_handle() {
                let Some(target) = self
                    .background_exec_target(&dir, &filesystem, &path, &envelope, handle, generation)
                    .await?
                else {
                    continue;
                };
                Some(target)
            } else {
                None
            };
            let (policy, lease_epoch, ready_after) = match stored.as_ref() {
                Some(lease) => {
                    if lease.dead_lettered_at.is_some() && lease.retry_requested_at.is_none() {
                        return Err(invalid("dead-letter marker outside claimed queue"));
                    }
                    if lease.retry_requested_at.is_some()
                        && path.parent() != Some(dir.join("new").as_path())
                    {
                        return Err(invalid("Inbox manual retry outside pending queue"));
                    }
                    let ready_after = lease.retry_requested_at.unwrap_or_else(|| {
                        lease.retry_after.map_or(lease.token.expires_at, |retry| {
                            retry.max(lease.token.expires_at)
                        })
                    });
                    (lease.policy, Some(lease.token.epoch), Some(ready_after))
                }
                None => (
                    Self::effective_activation_policy(generation, prefix, interrupt, activation)?,
                    None,
                    None,
                ),
            };
            if let Some(due) = ready_after.filter(|due| *due > now) {
                result.next_due_at = Some(result.next_due_at.map_or(due, |old| old.min(due)));
                continue;
            }
            let coordinator_message_policy =
                Self::activation_intent_field(&wrapper.body, COORDINATOR_INTENT_KEY)?
                    .map(|intent| intent.policy())
                    .transpose()?;
            let runtime_startup_target_birth = if let Some((birth, actor)) = exec_target {
                if intent.is_some()
                    || coordinator_message_policy
                        != Some(SessionActivationPolicy::RespectSpecificWait)
                {
                    continue;
                }
                actor.then_some(birth)
            } else if let Some(completion) = envelope.mcp_task_completion() {
                if intent.as_ref().and_then(|intent| intent.delivery())
                    != Some(SessionMessageDeliveryIntent::TriggerTurn)
                {
                    continue;
                }
                let Some(birth) = self
                    .mcp_task_target(&dir, &filesystem, &path, target, &completion)
                    .await?
                else {
                    continue;
                };
                Some(birth)
            } else if policy == SessionActivationPolicy::RespectSpecificWait {
                self.runtime_startup_target_birth(
                    &envelope,
                    generation,
                    intent.as_ref(),
                    coordinator_message_policy,
                )
                .await?
            } else {
                None
            };
            if runtime_startup_target_birth.is_none() && envelope.is_child_wait_expiry_notice() {
                continue;
            }
            let candidate = SessionInboxWakeCandidate {
                id: envelope.id,
                generation,
                activation_policy: policy,
                coordinator_generation: prefix,
                coordinator_message_policy,
                runtime_startup_target_birth,
                lease_epoch,
                ready_after,
            };
            // An older Respect item can remain blocked by a specific wait.
            // Prefer an exact coordinator Interrupt for this wake hint while
            // leaving the consumer's ordered claim protocol unchanged.
            if candidate.coordinator_message_policy
                == Some(SessionActivationPolicy::InterruptSpecificWait)
            {
                result.ready = Some(candidate);
                break;
            }
            result.ready.get_or_insert(candidate);
        }
        Ok(result)
    }
}

//! The assignment receipt and transcript share one gated Main replacement.

use bamboo_domain::{AdmissionCommit, AdmissionGate, IdleChildDraftCall, PermissionAuditSeed};

use super::*;

pub(super) const RECEIPT: &str = "runtime.resident_idle_assignment_receipt";
pub(super) const PREPARED: &str = "runtime.resident_idle_assignment_prepared";
pub(super) const BASE: &str = "runtime.resident_idle_assignment_base";
const RECEIPTS_DIRECTORY: &str = "resident-idle-assignments";

#[derive(Clone, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct ResidentIdleReceipt {
    operation_id: String,
    request_sha256: String,
}

impl ResidentIdleReceipt {
    fn parse(raw: &str) -> io::Result<Self> {
        let receipt: Self = serde_json::from_str(raw)?;
        receipt.validate()?;
        Ok(receipt)
    }

    fn validate(&self) -> io::Result<()> {
        if Uuid::parse_str(&self.operation_id)
            .ok()
            .is_none_or(|id| id.to_string() != self.operation_id)
            || self.request_sha256.len() != 64
            || !self
                .request_sha256
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return Err(other_io_error("invalid idle resident assignment receipt"));
        }
        Ok(())
    }

    fn require_exact(&self, call: &IdleChildDraftCall) -> io::Result<()> {
        if self.operation_id != call.child_id() || self.request_sha256 != call.request_sha256() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "idle resident assignment conflicts with different input",
            ));
        }
        Ok(())
    }
}

/// Stored under the Root so a replay can locate the original physical Child
/// even if the named-resident index now selects a different birth. A bound
/// route becomes a receipt only after its matching Main has been observed.
#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct ResidentIdleRoute {
    receipt: ResidentIdleReceipt,
    resident_id: String,
    resident_created_at: chrono::DateTime<chrono::Utc>,
    committed: bool,
}

impl ResidentIdleRoute {
    async fn read(directory: &Path, operation_id: &str) -> io::Result<Option<Self>> {
        let raw = match fs::read_to_string(directory.join(format!("{operation_id}.json"))).await {
            Ok(raw) => raw,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let route: Self = serde_json::from_str(&raw)?;
        route.receipt.validate()?;
        validate_session_id(&route.resident_id)?;
        if route.receipt.operation_id != operation_id {
            return Err(other_io_error("idle resident assignment route changed"));
        }
        Ok(Some(route))
    }

    fn matches_resident(&self, child: &Session) -> bool {
        self.resident_id == child.id && self.resident_created_at == child.created_at
    }
}

pub(super) fn cancelled() -> io::Error {
    io::Error::new(
        io::ErrorKind::Interrupted,
        "SubAgent call cancelled before idle resident assignment publication",
    )
}

/// A prepared sidecar still describes the previous assignment. Main carries
/// the complete successor when its matching receipt has been published.
pub(super) fn prepared_assignment_committed(main: &Session, sidecar: &mut Session) -> bool {
    sidecar
        .metadata
        .remove(PREPARED)
        .is_some_and(|prepared| main.metadata.get(RECEIPT) == Some(&prepared))
}

pub(super) fn views_match(main: &Session, sidecar: &Session) -> bool {
    let receipt = main.metadata.get(RECEIPT);
    let base = sidecar.metadata.get(BASE);
    let prepared = sidecar.metadata.get(PREPARED);
    if let Some(prepared) = prepared {
        receipt == base || receipt == Some(prepared)
    } else {
        base.is_none() || receipt == base
    }
}

pub(super) fn reject_regressing_assignment(
    current: &Session,
    proposed: &Session,
    owns_new_assignment: bool,
) -> io::Result<()> {
    let Some(receipt) = current.metadata.get(RECEIPT) else {
        return Ok(());
    };
    let source = proposed
        .metadata
        .get(RECEIPT)
        .or_else(|| proposed.metadata.get(BASE));
    if (!owns_new_assignment && source != Some(receipt))
        || current.child_launch_generation() > proposed.child_launch_generation()
    {
        return Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "resident assignment changed; reload the current Child before saving",
        ));
    }
    Ok(())
}

impl SessionStoreV2 {
    pub async fn recorded_resident_idle_assignment_target(
        &self,
        call: &IdleChildDraftCall,
    ) -> io::Result<Option<String>> {
        let parent = call.parent();
        if !parent.is_ordinary_root() {
            return Ok(None);
        }
        validate_session_id(&parent.session_id)?;
        let receipts = self
            .sessions_dir
            .join(&parent.session_id)
            .join(RECEIPTS_DIRECTORY);
        let Some(route) = ResidentIdleRoute::read(&receipts, call.child_id()).await? else {
            return Ok(None);
        };
        route.receipt.require_exact(call)?;
        Ok(Some(route.resident_id))
    }

    /// Load and update under the same physical writer as ordinary Child
    /// mutations. A receipt is checked before deciding whether the current
    /// resident is idle, so a replay never stops a newer activation.
    pub async fn commit_or_read_resident_idle_assignment(
        &self,
        call: &IdleChildDraftCall,
        admission: &AdmissionGate,
        resident_id: &str,
        resident_name: &str,
        locally_running: bool,
        locally_reserved: bool,
        write: Option<(
            PermissionAuditSeed,
            impl FnOnce(&mut Session) -> io::Result<()>,
        )>,
    ) -> io::Result<Option<Session>> {
        let started = Instant::now();
        let parent = call.parent();
        let root_id = parent.session_id.as_str();
        validate_session_id(resident_id)?;
        validate_session_id(root_id)?;
        if !parent.is_ordinary_root() || resident_id == root_id || resident_name.is_empty() {
            return Err(other_io_error(
                "idle resident assignment requires its ordinary Root",
            ));
        }
        if admission.is_cancelled() {
            return Err(cancelled());
        }
        let lifecycle = self.lock_default_writer_lifecycle().await?;
        let task = self.lock_runtime_task_sidecar_shared().await?;
        let parent_writer = self.acquire_session_maintenance_lock(root_id).await?;
        let writer = self.acquire_session_maintenance_lock(resident_id).await?;
        let mut guards = DefaultWriterGuards::shared_with_root_origin(
            lifecycle,
            task,
            writer,
            Some(parent_writer),
            None,
        );
        let root = self
            .load_authoritative_root_session(root_id)
            .await?
            .filter(|root| call.matches_parent(root))
            .ok_or_else(|| other_io_error("idle resident assignment Root changed"))?;
        let root_directory = self.sessions_dir.join(root_id);
        let first_draft = self.abs_path_from_rel(&Self::child_rel_path(root_id, call.child_id()));
        match fs::symlink_metadata(first_draft).await {
            Ok(_) => return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "the original call already addresses a first Child draft; retry the original call",
            )),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let receipts = root_directory.join(RECEIPTS_DIRECTORY);
        let mut route = ResidentIdleRoute::read(&receipts, call.child_id()).await?;
        if let Some(recorded) = route.as_ref() {
            recorded.receipt.require_exact(call)?;
            if recorded.resident_id != resident_id {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "idle resident assignment target changed; retry the original call",
                ));
            }
        }
        let rel = Self::child_rel_path(root_id, resident_id);
        let directory = self.abs_path_from_rel(&rel);
        let mut current = self
            .load_session_from_dir_strict(&directory, resident_id, SessionKind::Child, root_id)
            .await?
            .filter(|child| {
                child.parent_session_id.as_deref() == Some(root_id)
                    && child
                        .parent_created_at
                        .is_none_or(|birth| birth == root.created_at)
                    && child.project_id_meta() == root.project_id_meta()
                    && child.authority_identity.is_ordinary()
                    && child.metadata.get("resident_name").map(String::as_str)
                        == Some(resident_name)
                    && route
                        .as_ref()
                        .is_none_or(|recorded| recorded.matches_resident(child))
            })
            .ok_or_else(|| other_io_error("idle resident assignment Child changed"))?;

        let previous_receipt = current
            .metadata
            .get(RECEIPT)
            .map(String::as_str)
            .map(ResidentIdleReceipt::parse)
            .transpose()?;
        let exact_main = previous_receipt
            .as_ref()
            .filter(|receipt| receipt.operation_id == call.child_id());
        if let Some(receipt) = exact_main {
            receipt.require_exact(call)?;
            let recorded = route
                .as_mut()
                .ok_or_else(|| other_io_error("idle resident assignment route is missing"))?;
            self.record_committed_resident_assignment(&receipts, &directory, recorded, &guards)
                .await?;
        }
        if route.as_ref().is_some_and(|recorded| recorded.committed) {
            let runtime = directory.join(RUNTIME_SIDECAR_FILE);
            if Self::read_runtime_sidecar_boxed_at(&runtime, resident_id, None)
                .await?
                .is_some_and(|side| side.metadata.contains_key(PREPARED))
            {
                let snapshot = runtime_sidecar_snapshot(&current);
                self.write_default_bytes(&runtime, serde_json::to_vec_pretty(&snapshot)?, &guards)
                    .await?;
                self.publish_default_search_revision(&directory, &guards)
                    .await?;
            }
            self.project_idle_child_draft(&current, rel, &directory, guards)
                .await?;
            return Ok(Some(current));
        }
        let Some((seed, mutate)) = write else {
            return Ok(None);
        };
        if locally_running {
            return Ok(None);
        }
        if locally_reserved
            || current.recoverable_child_launch_generation().is_some()
            || matches!(
                current.last_run_status().as_deref(),
                Some("running" | "suspended")
            )
        {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "resident generation is active; retry after it becomes idle",
            ));
        }

        crate::session_merge::apply_authoritative_permission_posture(&mut current, &seed, mutate)?;
        if let Some(receipt) = previous_receipt {
            let mut recorded = ResidentIdleRoute::read(&receipts, &receipt.operation_id)
                .await?
                .filter(|recorded| {
                    recorded.matches_resident(&current) && recorded.receipt == receipt
                })
                .ok_or_else(|| other_io_error("previous idle resident assignment route changed"))?;
            self.record_committed_resident_assignment(
                &receipts,
                &directory,
                &mut recorded,
                &guards,
            )
            .await?;
        }
        if admission.is_cancelled() {
            return Err(cancelled());
        }
        let mut route = match route {
            Some(route) => route,
            None => {
                fs::create_dir_all(&receipts).await?;
                sync_directory(&root_directory).await?;
                let route = ResidentIdleRoute {
                    receipt: ResidentIdleReceipt {
                        operation_id: call.child_id().into(),
                        request_sha256: call.request_sha256().into(),
                    },
                    resident_id: current.id.clone(),
                    resident_created_at: current.created_at,
                    committed: false,
                };
                self.write_resident_assignment_route(&receipts, &route, &guards)
                    .await?;
                route
            }
        };
        current.metadata.remove(BASE);
        current
            .metadata
            .insert(RECEIPT.into(), serde_json::to_string(&route.receipt)?);
        Arc::get_mut(&mut guards)
            .expect("resident assignment writer is not borrowed")
            .resident_idle_assignment = Some(admission.clone());
        self.save_session_after_lock(&current, started, &guards, None)
            .await?;
        self.record_committed_resident_assignment(&receipts, &directory, &mut route, &guards)
            .await?;
        self.load_session_from_dir_strict(&directory, resident_id, SessionKind::Child, root_id)
            .await?
            .map(Some)
            .ok_or_else(|| other_io_error("committed idle resident assignment is missing"))
    }

    async fn record_committed_resident_assignment(
        &self,
        receipts: &Path,
        child_directory: &Path,
        route: &mut ResidentIdleRoute,
        guards: &Arc<DefaultWriterGuards>,
    ) -> io::Result<()> {
        if !route.committed {
            sync_directory(child_directory).await?;
            route.committed = true;
            self.write_resident_assignment_route(receipts, route, guards)
                .await?;
        } else {
            sync_directory(receipts).await?;
        }
        Ok(())
    }

    async fn write_resident_assignment_route(
        &self,
        receipts: &Path,
        route: &ResidentIdleRoute,
        guards: &Arc<DefaultWriterGuards>,
    ) -> io::Result<()> {
        self.write_default_bytes(
            &receipts.join(format!("{}.json", route.receipt.operation_id)),
            serde_json::to_vec(route)?,
            guards,
        )
        .await
    }

    pub(super) async fn write_resident_idle_assignment_main(
        &self,
        path: &Path,
        bytes: Vec<u8>,
        guards: &Arc<DefaultWriterGuards>,
        admission: &AdmissionGate,
    ) -> io::Result<()> {
        let target = path.to_path_buf();
        let gate = admission.clone();
        Self::default_writer_job(guards, move || {
            match gated_replace(&target, &bytes, &gate)? {
                AdmissionCommit::Committed(()) => Ok(()),
                AdmissionCommit::Cancelled => Err(cancelled()),
                AdmissionCommit::AlreadyCommitted => {
                    Err(other_io_error("resident assignment Main already published"))
                }
            }
        })
        .await
    }
}

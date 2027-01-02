//! Closed target owner may dispose transports without retaining an initiator.
//! No command is executed, no cursor advanced and no control receipt invented.
use super::*;
use bamboo_domain::io_error::optional_io;
use bamboo_domain::JsonFields;

fn scoped_transport_binding(
    body: &serde_json::Value,
) -> Option<bamboo_domain::ScopedLoopControlBinding> {
    if body.get("kind")?.as_str()? != "runtime_instruction"
        || body.pointer("/body/type")?.as_str()? != "runtime_instruction"
        || body.pointer("/source/type")?.as_str()? != "runtime"
        || body.pointer("/source/subsystem")?.as_str()? != bamboo_domain::SCOPED_LOOP_SUBSYSTEM
        || body.pointer("/body/instruction")?.as_str()? != bamboo_domain::SCOPED_LOOP_INSTRUCTION
    {
        return None;
    }
    serde_json::from_value(body.pointer("/body/data/binding")?.clone()).ok()
}

impl FileSessionInbox {
    /// A race-tolerant read hint only, never an expiry/authority decision. No
    /// repair/quarantine or new sidecar/census requirement for ordinary inboxes.
    async fn has_scoped_transport_hint(
        &self,
        dir: &Path,
        target: &str,
    ) -> Result<bool, SessionInboxError> {
        let mut inspected = 0usize;
        for queue in ["new", "cur"] {
            let mut reader = match tokio::fs::read_dir(dir.join(queue)).await {
                Ok(reader) => reader,
                Err(error) if error.kind() == ErrorKind::NotFound => continue,
                Err(error) => return Err(SessionInboxError::Storage(error.to_string())),
            };
            while let Some(entry) = reader.next_entry().await? {
                let name = entry.file_name().to_string_lossy().into_owned();
                if !name.ends_with(".json") || Self::claim_generation(&name).is_err() {
                    continue;
                }
                let file_type = match entry.file_type().await {
                    Ok(file_type) => file_type,
                    Err(error) if error.kind() == ErrorKind::NotFound => continue,
                    Err(error) => return Err(SessionInboxError::Storage(error.to_string())),
                };
                if !file_type.is_file() {
                    continue;
                }
                inspected += 1;
                if inspected > self.limits.max_backlog {
                    return Err(invalid_claim("transport hint exceeds bounded Inbox"));
                }
                let bytes = match self.transport_observation().read(&entry.path()).await {
                    Ok(bytes) => bytes,
                    Err(error)
                        if matches!(error.kind(), ErrorKind::InvalidData | ErrorKind::NotFound) =>
                    {
                        continue
                    }
                    Err(error) => return Err(SessionInboxError::Storage(error.to_string())),
                };
                let Ok(raw) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
                    continue;
                };
                let Some(body) = raw.get("body") else {
                    continue;
                };
                let Some(binding) = scoped_transport_binding(body) else {
                    continue;
                };
                if binding.target_session_id == target
                    && body.str_field("target_session_id") == Some(target)
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Delivery uses this before backlog accounting. It does not wait for a
    /// successor owner that could itself be blocked by the full old queue.
    pub(crate) async fn delivery_filesystem_with_transport_expiry(
        &self,
        target: &str,
        authority: InboxAuthority,
    ) -> Result<(PathBuf, OwnedFilesystem), SessionInboxError> {
        let dir = self.inbox_dir_with_authority(target, &authority).await?;
        if !self.has_scoped_transport_hint(&dir, target).await? {
            return self.filesystem_with_authority(target, authority).await;
        }
        let authority = match authority {
            InboxAuthority::Lifecycle { _guard } => InboxAuthority::Root {
                _guard: self
                    .sessions
                    .scoped_transport_delivery_guards(_guard, target)
                    .await?,
            },
            existing => existing,
        };
        // Existing Supervisor/Peer/Actor/Root authorities already retain their
        // complete canonical lock set. Never re-enter public lock acquisition.
        let census = self.sessions.scoped_transport_census_locked(target)?;
        let (dir, filesystem) = self.filesystem_with_authority(target, authority).await?;
        let Some(census) = census else {
            return Ok((dir, filesystem));
        };
        let observer = bamboo_domain::poison::recover_silently(self.scoped_runtime.lock())
            .as_ref()
            .and_then(|(observer, _)| observer.upgrade());
        let canonical = Arc::new(census);
        let select = |binding: bamboo_domain::ScopedLoopControlBinding| {
            let census = canonical.clone();
            let filesystem = &filesystem;
            let observer = observer.as_ref();
            async move {
                if binding.target_session_id != census.session.id {
                    return Ok(None);
                }
                if census.native_inert(&binding)? {
                    return Ok(Some(filesystem.clone().with_check(Arc::new(move || {
                        let current = census.require_same_snapshot()?;
                        if current.native_inert(&binding)? {
                            Ok(())
                        } else {
                            Err(std::io::Error::other(
                                "native transport is no longer independently inert",
                            ))
                        }
                    }))));
                }
                if census.session.created_at != binding.target_created_at
                    || census.session.runtime_execution_id() != Some(binding.execution_id.as_str())
                {
                    return Ok(None);
                }
                let Some(observer) = observer.cloned() else {
                    return Ok(None);
                };
                let candidate = binding.clone();
                let observed = observer.clone();
                // Select without retaining a publication guard across await.
                // A failed retain is only "skip", never proof of death.
                let closed = tokio::task::spawn_blocking(move || {
                    observed
                        .retain_closed_scoped_transport_blocking(&candidate)
                        .is_ok()
                })
                .await
                .map_err(std::io::Error::other)?;
                if !closed {
                    return Ok(None);
                }
                let proof = binding.clone();
                let filesystem = filesystem.clone().with_runtime_retainer(
                    Arc::new(move || {
                        observer
                            .retain_closed_scoped_transport_blocking(&proof)
                            .map_err(std::io::Error::other)
                    }),
                    binding,
                );
                Ok(Some(filesystem.with_check(Arc::new(move || {
                    census.require_same_snapshot().map(|_| ())
                }))))
            }
        };
        self.retire_selected_scoped_with_filesystem(&dir, &canonical.session, select)
            .await?;
        Ok((dir, filesystem))
    }
}

/// Parse transport identity independently from today's command acceptance
/// policy. Old admitted-but-unused objectives above a newly tightened limit
/// still have to be disposable; this never makes them executable again.
fn transport_input(
    envelope: &SessionMessageEnvelope,
) -> Result<bamboo_domain::ScopedLoopControlInput, SessionInboxError> {
    let bamboo_domain::SessionMessageBody::RuntimeInstruction(instruction) = &envelope.body else {
        return Err(invalid_claim("closed Loop transport body changed"));
    };
    if envelope.kind != bamboo_domain::SessionMessageKind::RuntimeInstruction
        || !envelope
            .source
            .is_runtime(bamboo_domain::SCOPED_LOOP_SUBSYSTEM)
        || instruction.instruction != bamboo_domain::SCOPED_LOOP_INSTRUCTION
        || instruction.content.is_some()
        || instruction.provider_message.is_some()
        || envelope.thread_id.is_some()
        || envelope.in_reply_to.is_some()
    {
        return Err(invalid_claim(
            "closed Loop transport fixed identity changed",
        ));
    }
    let input: bamboo_domain::ScopedLoopControlInput = serde_json::from_value(
        instruction
            .data
            .clone()
            .ok_or_else(|| invalid_claim("closed Loop input missing"))?,
    )
    .map_err(|_| invalid_claim("closed Loop input malformed"))?;
    input
        .binding
        .validate()
        .map_err(SessionInboxError::InvalidClaim)?;
    // Version is the fixed supervisor_loop_control_v1 instruction; this DTO
    // has no independently trusted version field. Action fields are strict
    // serde variants. Keep operation/generation identity syntax independent
    // from the current objective acceptance policy.
    uuid::Uuid::parse_str(input.operation_id())
        .map_err(|_| invalid_claim("closed Loop operation UUID invalid"))?;
    match &input.command {
        bamboo_domain::LoopControlRequest::Start {
            expected_generation: Some(generation),
            ..
        }
        | bamboo_domain::LoopControlRequest::Update { generation, .. }
        | bamboo_domain::LoopControlRequest::Stop { generation, .. } => {
            uuid::Uuid::parse_str(generation)
                .map_err(|_| invalid_claim("closed Loop generation UUID invalid"))?;
        }
        _ => {}
    }

    let id = bamboo_domain::SessionMessageId::stable(
        "supervisor_loop_control",
        &serde_json::json!({
            "supervisor": input.binding.supervisor, "target": input.binding.target_session_id,
            "birth": input.binding.target_created_at, "grant": input.binding.grant_id,
            "owner": input.binding.owner_run_id, "operation_id": input.operation_id(),
        }),
    );
    if input.operation_id().is_empty()
        || envelope.id != id
        || envelope.target_session_id != input.binding.target_session_id
        || envelope.correlation_id.as_deref() != Some(input.operation_id())
    {
        return Err(invalid_claim("closed Loop input identity changed"));
    }
    Ok(input)
}

impl FileSessionInbox {
    /// Read-only selection. Neither case may quarantine unrelated entries.
    /// Count the entire backlog, including entries at or before a committed Stop.
    async fn scoped_entries(
        &self,
        dir: &Path,
        after_stop: Option<u64>,
    ) -> Result<Vec<(u64, &'static str, String, PathBuf)>, SessionInboxError> {
        let mut entries = Vec::new();
        let mut seen = 0usize;
        for queue in ["new", "cur"] {
            let Some(mut reader) = optional_io(tokio::fs::read_dir(dir.join(queue)).await)? else {
                continue;
            };
            while let Some(entry) = reader.next_entry().await? {
                let name = entry.file_name().to_string_lossy().into_owned();
                if !name.ends_with(".json") || name.starts_with('.') {
                    continue;
                }
                let Ok(generation) = Self::claim_generation(&name) else {
                    continue;
                };
                if !entry.file_type().await?.is_file() {
                    continue;
                }
                seen += 1;
                if seen > self.limits.max_backlog {
                    invalid_claim_if(
                        after_stop.is_none(),
                        "closed Loop backlog exceeds configured bound",
                    )?;
                    // Stop validates directory I/O before reporting an overflow.
                    continue;
                }
                if after_stop.is_none_or(|stop| generation > stop) {
                    entries.push((generation, queue, name, entry.path()));
                }
            }
        }
        invalid_claim_if(
            seen > self.limits.max_backlog,
            "scoped Stop backlog exceeds configured bound",
        )?;
        entries.sort_by_key(|entry| entry.0);
        Ok(entries)
    }

    /// Unknown or oversized data is never authority to delete a transport.
    /// Strict decoding and proof checks follow exact scope selection.
    async fn scoped_candidate(
        &self,
        path: &Path,
    ) -> Result<Option<(Vec<u8>, bamboo_domain::ScopedLoopControlBinding)>, SessionInboxError> {
        let bytes = match self.transport_observation().read(path).await {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == ErrorKind::InvalidData => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let binding = serde_json::from_slice::<serde_json::Value>(&bytes)
            .ok()
            .and_then(|raw| scoped_transport_binding(raw.get("body")?));
        Ok(binding.map(|binding| (bytes, binding)))
    }

    /// Stop is already committed, and its exact claim has not been ACKed yet.
    /// The supplied filesystem owns canonical, real writer, Inbox and exact
    /// live-owner guards. Retiring a transport is not consumer admission.
    pub(crate) async fn retire_scoped_loop_tail_with_filesystem(
        &self,
        dir: &Path,
        binding: &bamboo_domain::ScopedLoopControlBinding,
        stop: &bamboo_domain::ScopedLoopControlClaim,
        committed: &bamboo_domain::Session,
        filesystem: &OwnedFilesystem,
    ) -> Result<(), SessionInboxError> {
        let stop_input = bamboo_domain::scoped_loop_control_input(stop.envelope())
            .map_err(SessionInboxError::InvalidClaim)?
            .ok_or_else(|| invalid_claim("scoped Stop input required for retirement"))?;
        if stop_input.binding != *binding
            || !matches!(
                stop_input.command,
                bamboo_domain::LoopControlRequest::Stop { .. }
            )
            || !SessionStoreV2::scoped_loop_execution_stopped(committed, binding)?
            || !bamboo_domain::has_scoped_loop_consumption(committed, stop.envelope())
            || !bamboo_domain::scoped_loop_consumptions(committed)
                .map_err(SessionInboxError::InvalidClaim)?
                .iter()
                .any(|record| record.input_id == stop.envelope().id && record.configured)
            || !committed.session_inbox_admission().is_some_and(|cursor| {
                cursor.contains(&stop.envelope().id)
                    && cursor.last_admitted_sequence >= stop.generation()
            })
        {
            return Err(invalid_claim("scoped Stop retirement proof changed"));
        }
        let entries = self.scoped_entries(dir, Some(stop.generation())).await?;
        let expected_intent = Some(SessionInboxActivationIntent::for_expected_run(
            &binding.owner_run_id,
        )?);
        for (generation, _, name, path) in entries {
            let Some((bytes, candidate)) = self.scoped_candidate(&path).await? else {
                continue;
            };
            if candidate != *binding {
                continue;
            }
            // Only a fixed instruction with this exact full binding reaches
            // strict decoding. A foreign/User corrupt body is not our input.
            let (wrapper, lease) = Self::decode_owned_wrapper(&bytes)?;
            if wrapper.kind != InboxKind::SessionEnvelope {
                return Err(invalid_claim("scoped Stop tail transport kind changed"));
            }
            if let Some(lease) = &lease {
                if !Self::owned_enabled(dir).await?
                    || !lease.matches_transport_name(generation, &name)
                {
                    return Err(invalid_claim("scoped Stop tail lease transport changed"));
                }
            }
            if !Self::read_activation_watermark(dir).await?.1 {
                return Err(invalid_claim("scoped Stop tail requires its v2 watermark"));
            }
            let intent = Self::activation_intent(&wrapper.body)?;
            let envelope: SessionMessageEnvelope = serde_json::from_value(wrapper.body)
                .map_err(|error| SessionInboxError::InvalidClaim(error.to_string()))?;
            envelope
                .validate()
                .map_err(|error| SessionInboxError::InvalidClaim(error.to_string()))?;
            let Some(input) = bamboo_domain::scoped_loop_control_input(&envelope)
                .map_err(SessionInboxError::InvalidClaim)?
            else {
                continue;
            };
            if input.binding != *binding {
                continue;
            }
            if envelope.target_session_id != binding.target_session_id || intent != expected_intent
            {
                return Err(invalid_claim("scoped Stop tail binding/intent changed"));
            }
            if committed
                .session_inbox_admission()
                .is_some_and(|cursor| cursor.contains(&envelope.id))
                || bamboo_domain::has_scoped_loop_consumption(committed, &envelope)
                || self
                    .transport_observation()
                    .admitted(dir, &envelope)
                    .await?
                    .is_some()
            {
                // A durable application is not an unadmitted cancellation.
                return Err(invalid_claim(
                    "scoped Stop tail already has admission proof",
                ));
            }
            filesystem.cancel_if_absent(dir, &path, &name).await?;
        }
        Ok(())
    }

    pub(crate) async fn retire_closed_loop_with_filesystem(
        &self,
        dir: &Path,
        identity: &bamboo_domain::ScopedLoopControlBinding,
        committed: &bamboo_domain::Session,
        filesystem: &OwnedFilesystem,
    ) -> Result<(), SessionInboxError> {
        self.retire_selected_scoped_with_filesystem(dir, committed, |candidate| {
            let selected = (candidate.target_session_id == identity.target_session_id
                && candidate.target_created_at == identity.target_created_at
                && candidate.owner_run_id == identity.owner_run_id
                && candidate.execution_id == identity.execution_id)
                .then(|| filesystem.clone());
            std::future::ready(Ok(selected))
        })
        .await
    }

    async fn retire_selected_scoped_with_filesystem<F>(
        &self,
        dir: &Path,
        committed: &bamboo_domain::Session,
        select: impl Fn(bamboo_domain::ScopedLoopControlBinding) -> F + Send + Sync,
    ) -> Result<(), SessionInboxError>
    where
        F: std::future::Future<Output = std::io::Result<Option<OwnedFilesystem>>> + Send,
    {
        let entries = self.scoped_entries(dir, None).await?;
        let records = bamboo_domain::scoped_loop_consumptions(committed)
            .map_err(SessionInboxError::InvalidClaim)?;
        for (generation, queue, name, path) in entries {
            let Some((bytes, candidate)) = self.scoped_candidate(&path).await? else {
                continue;
            };
            let Some(filesystem) = select(candidate.clone()).await? else {
                continue;
            };
            let (wrapper, lease) = Self::decode_owned_wrapper(&bytes)?;
            if wrapper.kind != InboxKind::SessionEnvelope {
                return Err(invalid_claim("closed Loop wrapper kind changed"));
            }
            match &lease {
                Some(lease)
                    if !Self::owned_enabled(dir).await?
                        || !lease.matches_transport_name(generation, &name) =>
                {
                    return Err(invalid_claim("closed Loop lease identity changed"));
                }
                None if name != format!("{generation:020}-{}.json", wrapper.id.0) => {
                    return Err(invalid_claim("closed Loop filename identity changed"));
                }
                _ => {}
            }
            if !Self::read_activation_watermark(dir).await?.1 {
                return Err(invalid_claim("closed Loop lacks versioned intent"));
            }
            let intent = Self::activation_intent(&wrapper.body)?;
            if intent
                != Some(SessionInboxActivationIntent::for_expected_run(
                    &candidate.owner_run_id,
                )?)
            {
                return Err(invalid_claim("closed Loop expected-run intent changed"));
            }
            let envelope: SessionMessageEnvelope = serde_json::from_value(wrapper.body)
                .map_err(|_| invalid_claim("closed Loop envelope malformed"))?;
            envelope
                .validate()
                .map_err(|_| invalid_claim("closed Loop envelope invalid"))?;
            let input = transport_input(&envelope)?;
            invalid_claim_if(input.binding != candidate, "closed Loop binding changed")?;
            let digest = bamboo_domain::sha256_hex(&bamboo_domain::canonical_json_bytes(
                &envelope.idempotency_semantics(),
            ));
            let record = records.iter().find(|record| record.input_id == envelope.id);
            if record.is_some_and(|record| {
                record.input_sha256 != digest
                    || record.binding != input.binding
                    || record.operation_id != input.operation_id()
                    || (record.configured != record.receipt.is_some())
                    || (record.configured == record.rejection.is_some())
            }) {
                return Err(invalid_claim("closed Loop immutable consumption conflicts"));
            }
            let cursor_exact = committed.session_inbox_admission().is_some_and(|cursor| {
                cursor.contains(&envelope.id) && cursor.last_admitted_sequence >= generation
            });
            let admitted = self
                .transport_observation()
                .admitted(dir, &envelope)
                .await?;
            if let Some(admitted) = admitted {
                if admitted.delivery.generation != generation
                    || admitted.intent != intent
                    || !StoredLease::same_optional_identity(admitted.lease.as_ref(), lease.as_ref())
                {
                    return Err(invalid_claim("closed Loop permanent receipt conflicts"));
                }
                // The permanent exact ACK is already true: only remove the
                // redundant transport; do not rewrite its immutable evidence.
                filesystem.remove(&path).await?;
            } else if record.is_some() != cursor_exact {
                // A half-checkpoint is positive partial evidence, not proof
                // of disposal safety. Preserve it for strict reconciliation.
                return Err(invalid_claim(
                    "closed Loop partial checkpoint requires reconciliation",
                ));
            } else if record.is_some() && cursor_exact {
                invalid_claim_if(queue != "cur", "committed Loop is not a claimed transport")?;
                let claim = SessionInboxClaim {
                    claim_id: name,
                    generation,
                    // The exact v3 expected-run intent checked above is
                    // QueueOnly and always preserves the specific wait.
                    activation_policy: SessionActivationPolicy::RespectSpecificWait,
                    envelope,
                };
                // No lease is minted/renewed and no cursor is changed. The
                // canonical exact consumption + cursor proves the actual ACK.
                let authority = match lease.as_ref() {
                    Some(lease) => AckAuthority::Owned {
                        lease,
                        filesystem: &filesystem,
                        post_receipt_cleanup: None,
                    },
                    None => AckAuthority::ScopedLegacy(&filesystem),
                };
                self.ack_unlocked(dir, &candidate.target_session_id, &claim, authority)
                    .await?;
            } else {
                // Missing/evicted consumption is UNKNOWN application history,
                // not evidence that the command never executed. Retire only
                // its now-inert transport, without creating an Applied record.
                filesystem.cancel_if_absent(dir, &path, &name).await?;
            }
        }
        Ok(())
    }
}

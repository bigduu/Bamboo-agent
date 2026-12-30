use super::*;

impl Batch<'_> {
    pub(super) fn resolve_draft_questions(
        &mut self,
        work_id: &str,
        expected_record_revision: u64,
        resolution: &str,
    ) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        self.authority.user()?;
        let id = resolve(work_id, &self.ids);
        let work = snapshot
            .tickets
            .get_mut(&id)
            .ok_or_else(|| Error::invalid("Work not found"))?;
        if work.record_revision != expected_record_revision {
            return Err(Error::RevisionConflict);
        }
        if work.kind != TicketKind::Work
            || !matches!(work.state, WorkState::Draft | WorkState::Ready)
            || work.archived
            || work.paused
            || work.blocked.is_some()
            || work.generation != 0
            || work.active_assignment.is_some()
            || work.current_submission.is_some()
        {
            return Err(Error::invalid(
                "Clarification needs an idle, unstarted Draft or Ready Ticket",
            ));
        }
        let brief = work
            .draft_brief
            .as_mut()
            .filter(|b| !b.open_questions.is_empty())
            .ok_or_else(|| Error::invalid("No pending draft questions"))?;
        if resolution.trim().is_empty() || resolution.len() > 2048 {
            return Err(Error::invalid("Enter a resolution of 1 to 2048 bytes"));
        }
        // Preserve the cleared questions with the owner's answer in the
        // same bounded brief passed to the Worker. No execution grant.
        let questions = std::mem::take(&mut brief.open_questions);
        brief.decisions.push(format!(
            "Owner clarified {}\n{}",
            questions.join("\n"),
            resolution.trim()
        ));
        if canonical_bytes(brief)?.len() > 8192 {
            return Err(Error::invalid("Resolved brief exceeds the 8192 byte limit"));
        }
        touch(work, snapshot.seq);
        Ok(())
    }

    pub(super) fn set_draft_brief(&mut self, work_id: &str, brief: &DraftBrief) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        self.authority.supervisor()?;
        let id = resolve(work_id, &self.ids);
        if !snapshot.project.links.contains_key(&id) {
            return Err(Error::invalid("Draft brief requires a Project"));
        }
        let work = snapshot
            .tickets
            .get_mut(&id)
            .ok_or_else(|| Error::invalid("Work not found"))?;
        if work.kind != TicketKind::Work
            || work.state != WorkState::Draft
            || work.generation != 0
            || work.draft_brief.is_some()
        {
            return Err(Error::invalid(
                "Draft brief must be adopted once on a new Draft",
            ));
        }
        if brief.source_session_id.is_empty()
            || brief.sources.is_empty()
            || brief.sources.len() > 16
            || canonical_bytes(brief)?.len() > 8192
            || brief.sources.iter().any(|source| {
                source.message_id.is_empty()
                    || source.content_sha256.len() != 64
                    || !source
                        .content_sha256
                        .bytes()
                        .all(|byte| byte.is_ascii_hexdigit())
            })
        {
            return Err(Error::invalid(
                "Draft brief needs bounded source references",
            ));
        }
        if brief.required_files.len() > 8
            || brief
                .required_files
                .iter()
                .any(|path| !crate::workspace_files::valid_relative_input(path))
            || (!brief.required_files.is_empty() && !work.contract.allowed_tools.contains("Read"))
        {
            return Err(Error::invalid(
                "Required files need Read and at most eight worktree-relative paths",
            ));
        }
        work.draft_brief = Some(brief.clone());
        touch(work, snapshot.seq);
        Ok(())
    }

    pub(super) fn create(
        &mut self,
        temp_id: &str,
        kind: TicketKind,
        parent: Option<&str>,
        contract: &Contract,
        depends_on: &BTreeSet<String>,
    ) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        self.authority.supervisor()?;
        if kind == TicketKind::Step {
            return Err(Error::invalid("Steps belong to Worker LocalPlan"));
        }
        validate_contract(contract)?;
        let id = allocate(temp_id, &mut self.ids)?;
        let mut ticket = new_ticket(snapshot, id.clone(), kind, contract);
        ticket.parent = parent.map(|p| resolve(p, &self.ids));
        ticket.depends_on = depends_on.iter().map(|d| resolve(d, &self.ids)).collect();
        snapshot.tickets.insert(id.clone(), ticket);
        invalidate_parent_goals(snapshot, &id);
        if let Some(project_id) = snapshot.tickets[&id]
            .parent
            .as_ref()
            .and_then(|parent| snapshot.project.links.get(parent))
            .cloned()
        {
            snapshot.project.links.insert(id, project_id);
        }
        snapshot.graph_revision += 1;
        Ok(())
    }

    pub(super) fn mark_ready(&mut self, work_id: &str) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        self.authority.supervisor()?;
        let id = resolve(work_id, &self.ids);
        let work = snapshot
            .tickets
            .get_mut(&id)
            .ok_or_else(|| Error::invalid("ticket not found"))?;
        if work.state != WorkState::Draft && !(work.paused && work.active_assignment.is_none()) {
            return Err(Error::invalid(
                "ready requires draft or a stopped explicit pause",
            ));
        }
        work.state = WorkState::Ready;
        work.paused = false;
        work.blocked = None;
        touch(work, snapshot.seq);
        Ok(())
    }

    pub(super) fn update_contract(&mut self, work_id: &str, contract: &Contract) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        let seq = snapshot.seq;
        self.authority.supervisor()?;
        validate_contract(contract)?;
        let work_id = resolve(work_id, &self.ids);
        let old = ticket(snapshot, &work_id)?;
        if old.contract == *contract {
            return Ok(());
        }
        if old.kind != TicketKind::Work && old.kind != TicketKind::Goal {
            return Err(Error::invalid("cannot edit Step contract"));
        }
        let waits_for_stop = old.active_assignment.is_some();
        let paused = old.paused;
        if let Some(id) = old.active_assignment.clone() {
            let a = snapshot
                .assignments
                .get_mut(&id)
                .ok_or_else(|| Error::invalid("assignment missing"))?;
            a.request_cancellation(seq);
        }
        let work = snapshot.tickets.get_mut(&work_id).expect("work");
        work.contract = contract.clone();
        work.contract_revision += 1;
        work.accepted_submission = None;
        work.current_submission = None;
        if waits_for_stop || paused {
            work.state = WorkState::Blocked;
            work.blocked = Some(BlockReason {
                reason: if paused {
                    "explicitly paused; contract changed"
                } else {
                    "contract changed; waiting for old run to stop"
                }
                .into(),
                resume_state: WorkState::Ready,
            });
        } else {
            work.state = WorkState::Ready;
            work.blocked = None;
        }
        touch(work, seq);
        invalidate_work(snapshot, &work_id);
        Ok(())
    }

    pub(super) fn set_dependencies(
        &mut self,
        work_id: &str,
        depends_on: &BTreeSet<String>,
    ) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        self.authority.supervisor()?;
        let id = resolve(work_id, &self.ids);
        let work = snapshot
            .tickets
            .get_mut(&id)
            .ok_or_else(|| Error::invalid("work not found"))?;
        if work.active_assignment.is_some()
            || !matches!(work.state, WorkState::Draft | WorkState::Ready)
        {
            return Err(Error::invalid(
                "dependencies frozen during execution/review",
            ));
        }
        work.depends_on = depends_on.iter().map(|id| resolve(id, &self.ids)).collect();
        work.contract_revision += 1;
        touch(work, snapshot.seq);
        snapshot.graph_revision += 1;
        invalidate_requests(snapshot, &id);
        Ok(())
    }

    pub(super) fn import(
        &mut self,
        temp_id: &str,
        contract: &Contract,
        source: &ImportSource,
    ) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        self.authority.supervisor()?;
        validate_contract(contract)?;
        if source.artifact.is_some() {
            snapshot.schema = snapshot.schema.max(2);
        }
        if source.session_id.is_empty()
            || source.task_id.is_empty()
            || source.snapshot_hash.len() != 64
        {
            return Err(Error::invalid("import source identity incomplete"));
        }
        if let Some(work) = snapshot.tickets.values().find(|w| {
            w.import_source.as_ref().is_some_and(|s| {
                s.session_id == source.session_id
                    && s.task_id == source.task_id
                    && s.snapshot_hash == source.snapshot_hash
            })
        }) {
            self.ids.insert(temp_id.to_owned(), work.id.clone());
            return Ok(());
        }
        let id = allocate(temp_id, &mut self.ids)?;
        let mut ticket = new_ticket(snapshot, id.clone(), TicketKind::Work, contract);
        ticket.state = WorkState::Blocked;
        ticket.blocked = Some(BlockReason {
            reason:
                "imported legacy task requires explicit review; no runtime ownership transferred"
                    .into(),
            resume_state: WorkState::Submitted,
        });
        ticket.import_source = Some(source.clone());
        snapshot.tickets.insert(id, ticket);
        snapshot.graph_revision += 1;
        Ok(())
    }

    pub(super) fn attach_legacy(&mut self, source: &ImportSource) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        self.authority.user()?;
        if source.session_id != snapshot.binding.supervisor_session_id
            || source.task_id != "_scope_attach"
            || source.artifact.is_none()
        {
            return Err(Error::invalid(
                "attach requires a verified complete Supervisor snapshot",
            ));
        }
        if let Some(prior) = &snapshot.legacy_attachment {
            if canonical_bytes(prior)? != canonical_bytes(source)? {
                return Err(Error::IdempotencyConflict);
            }
        } else {
            snapshot.legacy_attachment = Some(source.clone());
            snapshot.schema = snapshot.schema.max(2);
        }
        Ok(())
    }
}

fn new_ticket(snapshot: &Snapshot, id: String, kind: TicketKind, contract: &Contract) -> Ticket {
    Ticket {
        id,
        scope_id: snapshot.binding.scope_id.clone(),
        kind,
        parent: None,
        depends_on: BTreeSet::new(),
        record_revision: 1,
        contract_revision: 1,
        generation: 0,
        contract: contract.clone(),
        draft_brief: None,
        expected_artifact_sha256: None,
        required_new_files: Default::default(),
        priority: Default::default(),
        expected_completion_at: None,
        state: WorkState::Draft,
        blocked: None,
        paused: false,
        archived: false,
        active_assignment: None,
        current_submission: None,
        accepted_submission: None,
        updated_seq: snapshot.seq,
        import_source: None,
    }
}

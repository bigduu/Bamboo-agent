//! Only an accepted host exposure or a previously journaled decision can
//! identify a correction. No transcript, title or model output is journaled.
use super::{DurableMemoryStatus, Feedback, Lesson, MemoryScope, MemoryStore};
use bamboo_domain::{Role, Session};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, VecDeque},
    fs, io,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CorrectionAction {
    Once,
    Withdraw,
}

#[derive(Serialize, Debug, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum CorrectionStatus {
    Once,
    Pending,
    Withdrawn,
}

#[derive(Serialize)]
pub struct CorrectionItem {
    pub target: String,
    pub scope: MemoryScope,
    pub id: String,
    pub title: String,
    pub can_withdraw: bool,
    pub can_skip: bool,
    pub pending: bool,
    #[serde(skip)]
    decision: Decision,
}

#[derive(Clone, Serialize, Deserialize, PartialEq)]
struct Decision {
    origin: String,
    round: String,
    scope: MemoryScope,
    locator: String,
    id: String,
    generation: Option<String>,
}

fn digest(value: impl Serialize) -> String {
    format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&value).expect("scalar bindings"))
    )
}

impl Decision {
    fn item(self, title: String, pending: bool) -> CorrectionItem {
        CorrectionItem {
            target: digest(&self),
            scope: self.scope,
            id: self.id.clone(),
            title,
            can_withdraw: self.generation.is_some(),
            can_skip: false,
            pending,
            decision: self,
        }
    }

    fn matches(&self, locator: &str, id: &str, generation: Option<&str>) -> bool {
        self.locator == locator
            && self.id == id
            && generation
                .is_none_or(|g| self.generation.is_none() || self.generation.as_deref() == Some(g))
    }
}

struct Once {
    birth: String,
    after: String,
    input: Option<String>,
    decision: Decision,
}

#[derive(Clone, Copy, PartialEq)]
enum Delivery {
    Withdrawn,
    Stale,
    Pending,
}

type Receipt = tokio::sync::watch::Receiver<Option<Delivery>>;
const MAX_DELIVERIES: usize = 8;

#[derive(Default)]
struct Local {
    deliveries: HashMap<String, Receipt>,
    overrides: VecDeque<Once>,
    // A disk failure is visible to the caller. Keep suppressing in this
    // process even if there is no durable decision available for retry.
    unsaved: Vec<Decision>,
}

#[derive(Clone, Default)]
pub(super) struct Corrections(Arc<Mutex<Local>>);

impl std::fmt::Debug for Corrections {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Corrections(..)")
    }
}

fn user(message: &bamboo_domain::Message) -> bool {
    bamboo_domain::is_new_user_request(message)
}

const MAX_PENDING: usize = 512;

fn read_outbox(dir: PathBuf) -> io::Result<Vec<Decision>> {
    let mut pending = Vec::new();
    for path in [dir.parent().expect("host directory"), dir.as_path()] {
        match fs::symlink_metadata(path) {
            Ok(meta) if meta.is_dir() && super::receipt::plain(&meta) => (),
            Ok(_) => return Err(io::ErrorKind::PermissionDenied.into()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(pending),
            Err(e) => return Err(e),
        }
    }
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.extension().is_none_or(|ext| ext != "json") {
            continue;
        }
        let meta = match fs::symlink_metadata(&path) {
            Ok(meta) => meta,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        if !super::receipt::plain(&meta)
            || !meta.is_file()
            || meta.len() > 4096
            || pending.len() >= MAX_PENDING
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        let decision: Decision = serde_json::from_slice(&bytes)?;
        if path.file_stem().and_then(|s| s.to_str()) != Some(&digest(&decision))
            || decision
                .generation
                .as_deref()
                .is_none_or(|g| g.trim().is_empty())
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        pending.push(decision);
    }
    Ok(pending)
}

impl MemoryStore {
    pub(super) fn locator(&self, scope: MemoryScope) -> String {
        let project = (scope != MemoryScope::Global).then_some(&self.store.project);
        let section = (scope == MemoryScope::Section).then_some(&self.store.section);
        digest((scope, project, section))
    }

    /// Keep the local outbox outside the plugin's data directory.
    fn outbox(&self) -> PathBuf {
        self.store
            .home
            .join("lesson-withdrawals")
            .join(digest(self.store.root.as_os_str().as_encoded_bytes()))
    }

    async fn pending(&self) -> io::Result<Vec<Decision>> {
        let dir = self.outbox();
        let mut pending = tokio::task::spawn_blocking(move || read_outbox(dir))
            .await
            .map_err(io::Error::other)??;
        let local = self
            .corrections
            .0
            .lock()
            .map_err(|_| io::ErrorKind::Other)?;
        pending.extend_from_slice(&local.unsaved);
        Ok(pending)
    }

    pub(super) async fn pending_withdrawal(
        &self,
        scope: MemoryScope,
        id: &str,
        generation: Option<&str>,
    ) -> io::Result<bool> {
        let locator = self.locator(scope);
        Ok(self
            .pending()
            .await?
            .iter()
            .any(|d| d.matches(&locator, id, generation)))
    }

    pub(super) async fn filter_pending(
        &self,
        scope: MemoryScope,
        mut lessons: Vec<Lesson>,
    ) -> io::Result<Vec<Lesson>> {
        if lessons
            .iter()
            .any(|lesson| lesson.scope != scope || lesson.id.trim().is_empty())
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        if !lessons.is_empty() {
            let pending = self.pending().await?;
            let locator = self.locator(scope);
            lessons.retain(|lesson| {
                !pending
                    .iter()
                    .any(|d| d.matches(&locator, &lesson.id, lesson.generation.as_deref()))
            });
        }
        Ok(lessons)
    }

    /// Recompute from authoritative input order so retries and tool rounds
    /// share one override. No next input means it hasn't started yet.
    fn once_overrides(&self, session: &Session) -> io::Result<Vec<Decision>> {
        let mut decisions = Vec::new();
        let mut local = self
            .corrections
            .0
            .lock()
            .map_err(|_| io::ErrorKind::Other)?;
        if local.overrides.is_empty() {
            return Ok(decisions);
        }
        let birth = session.root_mode_birth_token();
        let mut inputs = session.messages.iter().rev().filter(|m| user(m));
        let Some(current) = inputs.next() else {
            return Ok(decisions);
        };
        let Some(previous) = inputs.next() else {
            return Ok(decisions);
        };
        for rule in local
            .overrides
            .iter_mut()
            .filter(|o| o.birth == birth && o.after == previous.id)
        {
            if rule
                .input
                .get_or_insert_with(|| current.id.clone())
                .as_str()
                != current.id
            {
                continue;
            }
            decisions.push(rule.decision.clone());
        }
        Ok(decisions)
    }

    /// Generic memory views omit generation. Mask the exact IDs in this
    /// authorized locator, even if Jiandu still reports the rows as active.
    /// User history and host inspection keep using the unfiltered store.
    pub async fn model_suppressed_lessons(
        &self,
        session: Option<&Session>,
    ) -> io::Result<Vec<(MemoryScope, String)>> {
        let mut decisions = self.pending().await?;
        if let Some(session) = session {
            decisions.extend(self.once_overrides(session)?);
        }
        Ok(decisions
            .into_iter()
            .filter(|d| d.locator == self.locator(d.scope))
            .map(|d| (d.scope, d.id))
            .collect())
    }

    pub fn filter_once(&self, session: &Session, lessons: &mut Vec<Lesson>) -> io::Result<()> {
        for decision in self.once_overrides(session)? {
            lessons.retain(|l| {
                !decision.matches(&self.locator(l.scope), &l.id, l.generation.as_deref())
            });
        }
        Ok(())
    }

    /// A temporary exception cannot supply positive or negative evidence
    /// for the very procedure the owner has asked to skip.
    pub fn skipped_for_input(
        &self,
        session: &Session,
        scope: MemoryScope,
        id: &str,
        generation: &str,
    ) -> io::Result<bool> {
        let locator = self.locator(scope);
        Ok(self
            .once_overrides(session)?
            .iter()
            .any(|d| d.matches(&locator, id, Some(generation))))
    }

    /// Called on a view bound by the server to the live Project and Section.
    pub async fn corrections_for_reply(
        &self,
        session: &Session,
        reply_id: &str,
    ) -> io::Result<Vec<CorrectionItem>> {
        let project = &self.store.project;
        let section = self.store.section.as_ref().map(|s| s.as_str().to_owned());
        if &session.project_id_meta() != project {
            return Ok(Vec::new());
        }
        let Some(reply) = session
            .messages
            .iter()
            .rposition(|m| m.id == reply_id && m.role == Role::Assistant)
        else {
            return Ok(Vec::new());
        };
        let Some(input) = session.messages[..reply].iter().rev().find(|m| user(m)) else {
            return Ok(Vec::new());
        };
        let origin = digest((
            session.root_mode_birth_token(),
            project,
            &section,
            &input.id,
            super::LessonExposure::message_digest(input),
            reply_id,
            super::LessonExposure::message_digest(&session.messages[reply]),
        ));
        let mut items = Vec::new();
        if let Some(receipt) = self
            .lesson_exposure_for_reply(session, reply_id)
            .filter(|r| r.section_id == section && r.input_id == input.id)
        {
            for lesson in receipt.items {
                if lesson.lesson_id.trim().is_empty()
                    || lesson.scope == MemoryScope::Session
                    || (lesson.scope == MemoryScope::Project && project.is_none())
                    || (lesson.scope == MemoryScope::Section && section.is_none())
                {
                    continue;
                }
                let decision = Decision {
                    origin: origin.clone(),
                    round: digest(&receipt.round_id),
                    scope: lesson.scope,
                    locator: self.locator(lesson.scope),
                    id: lesson.lesson_id,
                    generation: lesson.generation.filter(|g| !g.trim().is_empty()),
                };
                items.push(decision.item(lesson.title, false));
            }
        }
        for decision in self
            .pending()
            .await?
            .into_iter()
            .filter(|d| d.origin == origin && d.locator == self.locator(d.scope))
        {
            if let Some(item) = items.iter_mut().find(|i| i.decision == decision) {
                item.pending = true;
            } else {
                // Only a retry of this exact event is possible after restart.
                items.push(decision.item(String::new(), true));
            }
        }
        if !session.messages[reply + 1..]
            .iter()
            .any(|m| user(m) || m.role == Role::Assistant)
        {
            for item in &mut items {
                item.can_skip = !item.pending;
            }
        }
        Ok(items)
    }

    pub async fn apply_correction(
        &self,
        session: &Session,
        reply_id: &str,
        target: &str,
        action: CorrectionAction,
    ) -> io::Result<CorrectionStatus> {
        let stale = || io::Error::from(io::ErrorKind::InvalidInput);
        let item = self
            .corrections_for_reply(session, reply_id)
            .await?
            .into_iter()
            .find(|item| item.target == target)
            .ok_or_else(stale)?;
        match action {
            CorrectionAction::Once => {
                let last = session
                    .messages
                    .iter()
                    .rev()
                    .find(|m| user(m))
                    .ok_or_else(stale)?;
                if !item.can_skip {
                    return Err(stale());
                }
                if let Some(generation) = &item.decision.generation {
                    let current = tokio::time::timeout(
                        Duration::from_millis(175),
                        self.read_lesson(item.scope, &item.id),
                    )
                    .await
                    .map_err(|_| io::ErrorKind::TimedOut)??;
                    if current.generation != *generation
                        || current.reflection.status != Some(DurableMemoryStatus::Active)
                    {
                        return Err(stale());
                    }
                }
                let mut local = self
                    .corrections
                    .0
                    .lock()
                    .map_err(|_| io::ErrorKind::Other)?;
                if !local.overrides.iter().any(|o| o.decision == item.decision) {
                    if local.overrides.len() == 1024 {
                        local.overrides.pop_front();
                    }
                    local.overrides.push_back(Once {
                        birth: session.root_mode_birth_token(),
                        after: last.id.clone(),
                        input: None,
                        decision: item.decision,
                    });
                }
                Ok(CorrectionStatus::Once)
            }
            CorrectionAction::Withdraw => self.withdraw(&item).await,
        }
    }

    async fn stage(&self, item: &CorrectionItem) -> io::Result<()> {
        let decision = &item.decision;
        let path = self.outbox().join(format!("{}.json", item.target));
        {
            let mut local = self
                .corrections
                .0
                .lock()
                .map_err(|_| io::ErrorKind::Other)?;
            if !local.unsaved.contains(decision) {
                local.unsaved.push(decision.clone());
            }
        }
        let bytes = serde_json::to_vec(decision)?;
        let dir = self.outbox();
        tokio::task::spawn_blocking(move || {
            let mut builder = fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            builder.recursive(true).create(&dir)?;
            read_outbox(dir)
        })
        .await
        .map_err(io::Error::other)?
        .and_then(|existing| {
            if bytes.len() > 4096 || (existing.len() >= MAX_PENDING && !existing.contains(decision))
            {
                return Err(io::ErrorKind::StorageFull.into());
            }
            Ok(())
        })?;
        crate::atomic_fs::atomic_write(&path, &bytes).await?;
        self.corrections
            .0
            .lock()
            .map_err(|_| io::ErrorKind::Other)?
            .unsaved
            .retain(|d| d != decision);

        Ok(())
    }

    // The transport has its own 60s deadline. A slow authenticated plugin
    // must not be killed on every interactive timeout. One request per
    // event stays alive, and only a caller reauthorized for the original
    // target can collect its receipt. Restart recovers from the journal.
    fn delivery(&self, item: &CorrectionItem) -> io::Result<Option<Receipt>> {
        let mut local = self
            .corrections
            .0
            .lock()
            .map_err(|_| io::ErrorKind::Other)?;
        local.deliveries.retain(|_, rx| match *rx.borrow() {
            Some(Delivery::Pending) => false,
            None => rx.has_changed().is_ok(),
            _ => true,
        });
        if let Some(rx) = local.deliveries.get(&item.target) {
            return Ok(Some(rx.clone()));
        }
        if local.deliveries.len() >= MAX_PENDING
            || local
                .deliveries
                .values()
                .filter(|rx| rx.borrow().is_none())
                .count()
                >= MAX_DELIVERIES
        {
            return Ok(None);
        }
        let (tx, rx) = tokio::sync::watch::channel(None);
        local.deliveries.insert(item.target.clone(), rx.clone());
        let store = self.clone();
        let target = item.target.clone();
        let decision = item.decision.clone();
        tokio::spawn(async move {
            let result = store
                .record_feedback_guarded(
                    decision.scope,
                    &decision.id,
                    decision.generation.as_deref().unwrap_or_default(),
                    &target,
                    Feedback::Corrected,
                )
                .await;
            let receipt = match result {
                Ok(updated)
                    if updated.reflection.status == Some(DurableMemoryStatus::Contradicted) =>
                {
                    Delivery::Withdrawn
                }
                Err(error)
                    if (error.kind() == io::ErrorKind::InvalidInput
                        && error.to_string() == "missing or stale lesson generation")
                        || (error.kind() == io::ErrorKind::NotFound
                            && error.to_string() == "unknown or expired experience") =>
                {
                    Delivery::Stale
                }
                _ => Delivery::Pending,
            };
            tx.send_replace(Some(receipt));
        });
        Ok(Some(rx))
    }

    async fn withdraw(&self, item: &CorrectionItem) -> io::Result<CorrectionStatus> {
        if item.decision.generation.is_none() {
            return Err(io::ErrorKind::Unsupported.into());
        }
        self.stage(item).await?;
        let Some(mut rx) = self.delivery(item)? else {
            return Ok(CorrectionStatus::Pending);
        };
        let result = tokio::time::timeout(Duration::from_millis(150), async {
            rx.wait_for(Option::is_some).await.ok().and_then(|v| *v)
        })
        .await;
        let status = match result {
            Ok(Some(Delivery::Withdrawn)) => Ok(CorrectionStatus::Withdrawn),
            Ok(Some(Delivery::Stale)) => Err(io::ErrorKind::InvalidInput.into()),
            _ => return Ok(CorrectionStatus::Pending),
        };
        let path = self.outbox().join(format!("{}.json", item.target));
        if let Err(error) = tokio::fs::remove_file(path).await {
            if error.kind() != io::ErrorKind::NotFound {
                return Ok(CorrectionStatus::Pending);
            }
        }
        let mut local = self
            .corrections
            .0
            .lock()
            .map_err(|_| io::ErrorKind::Other)?;
        if local
            .deliveries
            .get(&item.target)
            .is_some_and(|other| rx.same_channel(other))
        {
            local.deliveries.remove(&item.target);
        }
        status
    }
}

#[cfg(test)]
mod tests;

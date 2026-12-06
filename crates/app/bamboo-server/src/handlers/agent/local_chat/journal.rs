//! The Host publishes each turn in memory and flushes its staged records in order.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::File;
use std::future::Future;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use actix_web::web;
use bamboo_agent_core::AgentEvent;
use bamboo_storage::local_chat::{Append, MessageSearchHit, Position, Store, Transcript};
use bamboo_storage::SessionIndexEntry;
use parking_lot::Mutex;
use tokio::sync::{Notify, OnceCell};
use tokio_util::sync::CancellationToken;

use super::{blocking, AppState, LiveRun};

const MAX_RESIDENT_CHATS: usize = 16;
pub(super) const MAX_PENDING_RECORDS: usize = 8;
const RETRY_DELAY: Duration = Duration::from_millis(100);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(5);

pub(crate) struct LocalChats {
    store: Store,
    ownership: Option<File>,
    registry: Mutex<Registry>,
    pub(super) default_prompt: String,
    shutdown: CancellationToken,
    pub(super) runtime: tokio::runtime::Handle,
    stop_flushing: CancellationToken,
    changed: Notify,
    index_dirty: Arc<Notify>,
}

#[derive(Default)]
struct Registry {
    known: HashSet<String>,
    saved_index: HashMap<String, SessionIndexEntry>,
    chats: HashMap<String, Arc<Slot>>,
}

pub(super) type Slot = OnceCell<Mutex<Chat>>;

pub(super) struct Chat {
    pub transcript: Transcript,
    pub pending: VecDeque<Arc<Append>>,
    pub run: Option<Arc<LiveRun>>,
    pub deleting: bool,
    durable: Position,
    flushing: bool,
    failed: bool,
    accessed: Instant,
}

impl Chat {
    fn new(transcript: Transcript) -> Self {
        Self {
            durable: transcript.position(),
            transcript,
            pending: VecDeque::new(),
            run: None,
            deleting: false,
            flushing: false,
            failed: false,
            accessed: Instant::now(),
        }
    }

    fn idle(&self) -> bool {
        self.pending.is_empty()
            && !self.flushing
            && self
                .run
                .as_ref()
                .is_none_or(|run| run.progress.borrow().terminal.is_some())
    }

    fn persistence(&self) -> Persistence {
        if self.failed {
            Persistence::Retrying
        } else if self.pending.is_empty() {
            Persistence::Saved
        } else {
            Persistence::Pending
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Persistence {
    Saved,
    Pending,
    Retrying,
}

impl Persistence {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Saved => "saved",
            Self::Pending => "pending",
            Self::Retrying => "retrying",
        }
    }
}

impl LocalChats {
    pub(crate) async fn new(home: &Path) -> Self {
        let store = Store::new(home);
        let disk = store.clone();
        let default_prompt = tokio::task::spawn_blocking(
            bamboo_engine::prompt_defaults::read_global_default_system_prompt_template,
        );
        let (ownership, known, saved_index) =
            match blocking(move || {
                let (ownership, known) = disk.claim_host()?;
                if let Err(error) = disk.queue_search_backfill(&known) {
                    tracing::warn!(%error, "Could not read the local chat search checkpoints");
                }
                let rows =
                    if known.is_empty() {
                        Vec::new()
                    } else {
                        disk.list().unwrap_or_else(|error| {
                    tracing::warn!(%error, "Rebuilding the local chat list from its journals");
                    known.iter().filter_map(|id| disk.load(id).ok()?.index_entry(id)).collect()
                })
                    };
                let saved_index = rows
                    .into_iter()
                    .map(|entry| (entry.id.clone(), entry))
                    .collect();
                Ok((ownership, known, saved_index))
            })
            .await
            {
                Ok((ownership, known, saved_index)) => (Some(ownership), known, saved_index),
                Err(error) => {
                    tracing::warn!(%error, "Local chat store is available for reads only");
                    (None, HashSet::new(), HashMap::new())
                }
            };
        let stop_flushing = CancellationToken::new();
        let index_dirty = Arc::new(Notify::new());
        if ownership.is_some() {
            index_dirty.notify_one();
            tokio::spawn(flush_index(
                store.clone(),
                index_dirty.clone(),
                stop_flushing.clone(),
            ));
        }
        Self {
            store,
            ownership,
            registry: Mutex::new(Registry {
                known,
                saved_index,
                chats: HashMap::new(),
            }),
            default_prompt: default_prompt
                .await
                .expect("load local chat default prompt"),
            shutdown: CancellationToken::new(),
            runtime: tokio::runtime::Handle::current(),
            stop_flushing,
            changed: Notify::new(),
            index_dirty,
        }
    }

    pub(crate) async fn contains(&self, id: &str) -> bool {
        if self.ownership.is_some() {
            self.registry.lock().known.contains(id)
        } else {
            self.store.contains(id).await
        }
    }

    pub(super) fn writable(&self) -> bool {
        self.ownership.is_some() && !self.shutdown.is_cancelled()
    }

    pub(super) fn shutting_down(&self) -> bool {
        self.shutdown.is_cancelled()
    }

    pub(super) fn wake_waiters(&self) {
        self.changed.notify_waiters();
    }

    pub(super) async fn wait_for_record(&self, slot: &Slot, sequence: u64) {
        let chat = slot.get().expect("initialized chat");
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if chat.lock().durable.includes(sequence) {
                return;
            }
            changed.await;
        }
    }

    pub(super) fn remember(&self, id: &str) {
        self.registry.lock().known.insert(id.to_owned());
    }

    pub(crate) fn live(&self, id: &str) -> Option<Arc<LiveRun>> {
        self.registry
            .lock()
            .chats
            .get(id)?
            .get()?
            .lock()
            .run
            .clone()
    }

    pub(crate) fn cancel(&self, id: &str, run_id: Option<&str>) -> bool {
        let Some(run) = self.live(id) else {
            return false;
        };
        if run_id.is_some_and(|id| id != run.id) || run.progress.borrow().terminal.is_some() {
            return false;
        }
        run.cancel.cancel();
        true
    }

    pub(super) async fn slot(&self, id: &str, existing: bool) -> io::Result<Arc<Slot>> {
        let (slot, existing) = {
            let mut registry = self.registry.lock();
            // The caller's preflight may predate admission and eviction of
            // this same ID. Choose the journal under the slot reservation.
            let existing = existing || registry.known.contains(id);
            if let Some(slot) = registry.chats.get(id) {
                (Arc::clone(slot), existing)
            } else {
                if registry.chats.len() >= MAX_RESIDENT_CHATS {
                    let oldest = registry
                        .chats
                        .iter()
                        .filter_map(|(id, slot)| {
                            if Arc::strong_count(slot) != 1 {
                                return None;
                            }
                            match slot.get() {
                                Some(chat) => {
                                    let chat = chat.lock();
                                    chat.idle().then_some((id, Some(chat.accessed)))
                                }
                                None => Some((id, None)),
                            }
                        })
                        .min_by_key(|(_, accessed)| *accessed)
                        .map(|(id, _)| id.clone());
                    let Some(oldest) = oldest else {
                        return Err(io::Error::new(
                            io::ErrorKind::WouldBlock,
                            "Local chat cache is busy",
                        ));
                    };
                    registry.chats.remove(&oldest);
                }
                let slot = Arc::new(OnceCell::new());
                registry.chats.insert(id.to_owned(), slot.clone());
                (slot, existing)
            }
        };
        let result = slot
            .get_or_try_init(|| async {
                let transcript = if existing {
                    let store = self.store.clone();
                    let id = id.to_owned();
                    blocking(move || store.load(&id)).await?
                } else {
                    Transcript::default()
                };
                Ok::<_, io::Error>(Mutex::new(Chat::new(transcript)))
            })
            .await;
        if let Err(error) = result {
            let mut registry = self.registry.lock();
            if Arc::strong_count(&slot) == 2 && slot.get().is_none() {
                registry.chats.remove(id);
            }
            return Err(error);
        }
        slot.get().expect("initialized chat").lock().accessed = Instant::now();
        Ok(slot)
    }

    pub(crate) async fn read<T>(
        &self,
        id: &str,
        project: impl FnOnce(&Transcript, Persistence, Option<&Arc<LiveRun>>) -> T,
    ) -> io::Result<T> {
        if self.ownership.is_some() {
            match self.slot(id, true).await {
                Ok(slot) => {
                    let chat = slot.get().expect("initialized chat").lock();
                    if chat.deleting {
                        return Err(io::ErrorKind::NotFound.into());
                    }
                    return Ok(project(
                        &chat.transcript,
                        chat.persistence(),
                        chat.run.as_ref(),
                    ));
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => return Err(error),
            }
        }
        let store = self.store.clone();
        let id = id.to_owned();
        let log = blocking(move || store.load(&id)).await?;
        Ok(project(&log, Persistence::Saved, None))
    }

    pub(crate) async fn search_messages(
        &self,
        query: String,
        session_id: Option<String>,
        limit: usize,
    ) -> io::Result<Vec<MessageSearchHit>> {
        let store = self.store.clone();
        blocking(move || store.search_messages_scoped(&query, session_id.as_deref(), limit)).await
    }

    pub(crate) async fn list(&self) -> Vec<SessionIndexEntry> {
        if self.ownership.is_none() {
            let store = self.store.clone();
            return blocking(move || store.list())
                .await
                .unwrap_or_else(|error| {
                    tracing::warn!(%error, "Could not refresh the local chat list index");
                    Vec::new()
                });
        }
        let registry = self.registry.lock();
        let mut entries = registry.saved_index.clone();
        for (id, slot) in &registry.chats {
            if let Some(chat) = slot.get() {
                let chat = chat.lock();
                if chat.deleting {
                    entries.remove(id);
                } else if let Some(entry) = chat.transcript.index_entry(id) {
                    entries.insert(id.clone(), entry);
                }
            }
        }
        entries.into_values().collect()
    }

    pub(crate) async fn delete(
        &self,
        id: &str,
        cleanup_children: impl Future<Output = io::Result<()>>,
    ) -> io::Result<()> {
        if !self.writable() {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let slot = self.slot(id, true).await?;
        let has_children = {
            let mut chat = slot.get().expect("initialized chat").lock();
            if chat.deleting || !chat.idle() {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            chat.deleting = true;
            chat.transcript
                .turns
                .iter()
                .any(|turn| turn.delegation.is_some())
        };
        if has_children {
            if let Err(error) = cleanup_children.await {
                slot.get().expect("initialized chat").lock().deleting = false;
                return Err(error);
            }
        }
        let store = self.store.clone();
        let disk_id = id.to_owned();
        let result = blocking(move || store.delete(&disk_id)).await;
        let removed = result.is_ok() || !self.store.contains(id).await;
        let mut registry = self.registry.lock();
        if removed {
            registry.known.remove(id);
            registry.saved_index.remove(id);
            registry.chats.remove(id);
            self.index_dirty.notify_one();
        } else {
            slot.get().expect("initialized chat").lock().deleting = false;
        }
        result
    }

    pub(crate) async fn drain(&self) {
        self.shutdown.cancel();
        let pending = async {
            loop {
                let changed = self.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                let mut drained = true;
                for slot in self.registry.lock().chats.values() {
                    if let Some(chat) = slot.get() {
                        let chat = chat.lock();
                        if let Some(run) = &chat.run {
                            run.cancel.cancel();
                        }
                        drained &= chat.idle();
                    }
                }
                if drained {
                    return;
                }
                changed.await;
            }
        };
        if tokio::time::timeout(Duration::from_secs(3), pending)
            .await
            .is_err()
        {
            tracing::warn!("Local chat shutdown timed out with unsaved history");
        }
        self.stop_flushing.cancel();
    }
}

impl Drop for LocalChats {
    fn drop(&mut self) {
        self.stop_flushing.cancel();
    }
}

pub(super) fn schedule_flush(
    state: &web::Data<AppState>,
    id: &str,
    slot: &Arc<Slot>,
    chat: &mut Chat,
) {
    if !chat.flushing {
        chat.flushing = true;
        // HTTP workers can shut down before AppState drains these records.
        state
            .local_chats
            .runtime
            .spawn(flush(state.clone(), id.to_owned(), slot.clone()));
    }
}

async fn flush_index(store: Store, dirty: Arc<Notify>, stop: CancellationToken) {
    loop {
        tokio::select! {
            _ = stop.cancelled() => return,
            _ = dirty.notified() => {}
        }
        tokio::select! {
            _ = stop.cancelled() => return,
            _ = tokio::time::sleep(RETRY_DELAY) => {}
        }
        let disk = store.clone();
        if let Err(error) = blocking(move || {
            let list = disk.flush_index();
            let search = disk.flush_search_index();
            list.and(search)
        })
        .await
        {
            tracing::debug!(%error, "Retrying the local chat index update");
            tokio::select! {
                _ = stop.cancelled() => return,
                _ = tokio::time::sleep(MAX_RETRY_DELAY) => dirty.notify_one(),
            }
        }
    }
}

async fn flush(state: web::Data<AppState>, id: String, slot: Arc<Slot>) {
    let mut writer = None;
    let mut retry_delay = RETRY_DELAY;
    let chat = slot.get().expect("initialized chat");
    loop {
        if state.local_chats.stop_flushing.is_cancelled() {
            return;
        }
        let next = {
            let chat = chat.lock();
            chat.pending
                .front()
                .map(|next| (next.clone(), chat.durable))
        };
        let Some((change, position)) = next else {
            drop(writer.take());
            let mut chat = chat.lock();
            if chat.pending.is_empty() {
                chat.flushing = false;
                state.local_chats.changed.notify_waiters();
                return;
            }
            continue;
        };
        let write = change.clone();
        let store = state.local_chats.store.clone();
        let disk_id = id.clone();
        let current = writer.take();
        let result = match blocking(move || {
            let mut writer = match current {
                Some(writer) => writer,
                None => store.open_writer(&disk_id, position)?,
            };
            let result = writer.append(&write);
            Ok((writer, result))
        })
        .await
        {
            Ok((next, result)) => {
                writer = Some(next);
                result
            }
            Err(error) => Err(error),
        };
        if let Err(error) = result {
            {
                let mut view = chat.lock();
                if !view.failed {
                    tracing::warn!(session_id = %id, %error, "Could not save local chat history, retrying");
                    view.failed = true;
                }
            }
            tokio::select! {
                _ = state.local_chats.stop_flushing.cancelled() => return,
                _ = tokio::time::sleep(retry_delay) => {}
            }
            retry_delay = (retry_delay * 2).min(MAX_RETRY_DELAY);
            continue;
        }
        retry_delay = RETRY_DELAY;
        state
            .local_chats
            .registry
            .lock()
            .saved_index
            .insert(id.clone(), change.index_entry().clone());
        state.local_chats.index_dirty.notify_one();
        let mut chat = chat.lock();
        chat.durable = writer.as_ref().expect("successful writer").position();
        chat.pending.pop_front();
        chat.failed = false;
        state.local_chats.changed.notify_waiters();
        if let Some(entry) = change.created() {
            state.account_sink.record(
                Some(&id),
                &AgentEvent::SessionCreated {
                    session_id: id.clone(),
                    project_id: None,
                    category: None,
                    title: entry.title.clone(),
                    kind: entry.kind,
                    created_at: entry.created_at,
                },
            );
        }
        if let Some(run_id) = change.finished_run_id() {
            if chat.run.as_ref().is_some_and(|run| run.id == run_id) {
                let run = chat.run.take().expect("matching run");
                run.progress
                    .send_modify(|progress| progress.committed = true);
            }
            state.account_sink.record(
                Some(&id),
                &AgentEvent::SessionHistoryCommitted {
                    session_id: id.clone(),
                },
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_agent_core::Message;
    use bamboo_domain::ProviderModelRef;
    use bamboo_storage::local_chat::{session_id, Input};
    use uuid::Uuid;

    #[tokio::test]
    async fn local_chat_startup_projects_existing_committed_searchable_messages() {
        let home = tempfile::tempdir().unwrap();
        let store = Store::new(home.path());
        let user = Message::user("A preexisting field notes journal");
        let id = session_id(Uuid::parse_str(&user.id).unwrap());
        let message_id = user.id.clone();
        let mut transcript = Transcript::default();
        let mut writer = store.open_writer(&id, transcript.position()).unwrap();
        let record = transcript
            .accept(
                &id,
                Input {
                    user,
                    receipt_digest: "fixture".into(),
                    model_ref: ProviderModelRef::new("openai", "model"),
                    reasoning_effort: None,
                    system_prompt: String::new(),
                    enhance_prompt: String::new(),
                },
            )
            .unwrap();
        writer.append(&record).unwrap();
        drop(writer);
        assert!(store.search_messages("field notes", 10).unwrap().is_empty());

        let local = LocalChats::new(home.path()).await;
        let hit = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let disk = store.clone();
                let hits = blocking(move || disk.search_messages("field notes", 10))
                    .await
                    .unwrap();
                if let Some(hit) = hits.into_iter().next() {
                    break hit;
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(hit.session_id, id);
        assert_eq!(hit.message_id, message_id);
        local.drain().await;
    }

    #[tokio::test]
    async fn local_chat_reservation_replays_known_journal_after_eviction() {
        let home = tempfile::tempdir().unwrap();
        let local = LocalChats::new(home.path()).await;
        let id = session_id(Uuid::new_v4());
        let mut log = Transcript::default();
        let record = log
            .accept(
                &id,
                Input {
                    user: Message::user("The original question"),
                    receipt_digest: "receipt".into(),
                    model_ref: ProviderModelRef::new("openai", "model"),
                    reasoning_effort: None,
                    system_prompt: String::new(),
                    enhance_prompt: String::new(),
                },
            )
            .unwrap();
        let mut writer = local.store.open_writer(&id, Position::default()).unwrap();
        writer.append(&record).unwrap();
        local.remember(&id);
        drop(local.slot(&id, true).await.unwrap());
        for _ in 0..MAX_RESIDENT_CHATS {
            drop(
                local
                    .slot(&session_id(Uuid::new_v4()), false)
                    .await
                    .unwrap(),
            );
        }
        assert!(!local.registry.lock().chats.contains_key(&id));
        let stale_reservation = local.slot(&id, false).await.unwrap();
        let chat = stale_reservation.get().unwrap().lock();
        assert_eq!(chat.transcript.turns.len(), 1);
        assert_eq!(chat.transcript.turns[0].input.receipt_digest, "receipt");
    }
}

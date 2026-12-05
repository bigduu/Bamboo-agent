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
use bamboo_storage::local_chat::{Append, Position, Store, Transcript};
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
}

#[derive(Default)]
struct Registry {
    known: HashSet<String>,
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
        let (ownership, known) = match blocking(move || disk.claim_host()).await {
            Ok((ownership, known)) => (Some(ownership), known),
            Err(error) => {
                tracing::warn!(%error, "Local chat store is available for reads only");
                (None, HashSet::new())
            }
        };
        Self {
            store,
            ownership,
            registry: Mutex::new(Registry {
                known,
                chats: HashMap::new(),
            }),
            default_prompt: default_prompt
                .await
                .expect("load local chat default prompt"),
            shutdown: CancellationToken::new(),
            runtime: tokio::runtime::Handle::current(),
            stop_flushing: CancellationToken::new(),
            changed: Notify::new(),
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
        let slot = {
            let mut registry = self.registry.lock();
            if let Some(slot) = registry.chats.get(id) {
                Arc::clone(slot)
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
                slot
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
        project: impl FnOnce(&Transcript, Persistence) -> T,
    ) -> io::Result<T> {
        if self.ownership.is_some() {
            match self.slot(id, true).await {
                Ok(slot) => {
                    let chat = slot.get().expect("initialized chat").lock();
                    if chat.deleting {
                        return Err(io::ErrorKind::NotFound.into());
                    }
                    return Ok(project(&chat.transcript, chat.persistence()));
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => return Err(error),
            }
        }
        let store = self.store.clone();
        let id = id.to_owned();
        let log = blocking(move || store.load(&id)).await?;
        Ok(project(&log, Persistence::Saved))
    }

    pub(crate) async fn list(&self) -> Vec<SessionIndexEntry> {
        let store = self.store.clone();
        let mut entries: HashMap<_, _> = match blocking(move || store.list()).await {
            Ok(entries) => entries
                .into_iter()
                .map(|entry| (entry.id.clone(), entry))
                .collect(),
            Err(error) => {
                tracing::warn!(%error, "Could not refresh the local chat list index");
                HashMap::new()
            }
        };
        let registry = self.registry.lock();
        if self.ownership.is_some() {
            entries.retain(|id, _| registry.known.contains(id));
        }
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
            registry.chats.remove(id);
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
            self.stop_flushing.cancel();
        }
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

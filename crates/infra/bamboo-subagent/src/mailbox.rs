//! Maildir-style persistent mailbox (design §3.4).
//!
//! ```text
//! mailbox/
//!   new/      delivered, unprocessed   <unix_nanos>-<msgid>.json
//!   cur/      claimed, being processed
//!   corrupt/  quarantined parse failures
//! ```
//!
//! - **Multi-writer / single-reader, lock-free.** Senders [`deliver`](Mailbox::deliver) via
//!   atomic temp+rename into `new/`; the owning actor [`drain`](Mailbox::drain)s by renaming
//!   `new/ -> cur/` (claim), processes, then [`ack`](Mailbox::ack)s (delete from `cur/`).
//! - **Crash-safe, at-least-once.** A crash between claim and ack leaves the message in `cur/`;
//!   [`recover`](Mailbox::recover) re-yields it on next activation. Dedupe is the consumer's job
//!   (see [`AdmittedSet`]), keyed by [`MsgId`].

use std::collections::HashSet;
use std::io::ErrorKind;
use std::path::PathBuf;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::{
    atomic_write, atomic_write_with_gate, atomic_write_with_gate_blocking, Result, StoreError,
};

/// Idempotency key for a delivered message.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct MsgId(pub String);

impl MsgId {
    pub fn new() -> Self {
        MsgId(uuid::Uuid::new_v4().to_string())
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Default for MsgId {
    fn default() -> Self {
        Self::new()
    }
}

/// Sender identity attached to an inbox message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentRef {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
}

impl AgentRef {
    /// Address a session without specifying an agent role.
    pub fn session(session_id: impl Into<String>) -> Self {
        Self {
            session_id: session_id.into(),
            role: None,
        }
    }
}

/// In-band message kind (control signals like `cancel` do NOT travel here — they are out-of-band).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InboxKind {
    Task,
    Ask,
    Handoff,
    Reply,
    /// A worker→orchestrator MCP proxy request (fetch the proxiable tool manifest,
    /// or invoke one of those tools). The orchestrator runs the real (host-bound)
    /// MCP server and answers with [`InboxKind::McpReply`].
    McpRequest,
    /// The orchestrator's answer to an [`InboxKind::McpRequest`].
    McpReply,
    /// Parent→child: run a full child session. `body` is a serialized
    /// [`crate::proto::RunSpec`] (the actor `Run` frame, carried over the mailbox
    /// bus instead of a direct WS connection). The unification target — a local
    /// child is driven over the bus exactly like a deployed one.
    Run,
    /// Legacy fixed-remote Run without a broker connection-generation fence.
    /// New brokers and workers reject it; retained only for wire decoding.
    LeasedRun,
    /// Canonical fixed-remote Run bound to one broker-authenticated WorkerHost
    /// connection generation. Old brokers/workers cannot decode this kind.
    FencedRun,
    /// Child→parent: a durable sequenced event batch during an
    /// [`InboxKind::Run`]. Snapshot/ephemeral batches use the broker's bounded
    /// live lane instead. `correlation_id` identifies the owning Run.
    Event,
    /// Child→parent: durable worker admission confirmation for a typed
    /// SessionInbox delivery forwarded during a running actor activation.
    SessionMessageAdmitted,
    /// Child→parent: the terminal result of a [`InboxKind::Run`]. `body` is a
    /// serialized [`crate::executor::ChildOutcome`]. `correlation_id` correlates it to
    /// the `Run`.
    Outcome,
    /// Parent→child: an in-band steering message for a running [`InboxKind::Run`]
    /// (the actor `ParentFrame::Message`). `body` is `{"text": "..."}`;
    /// `correlation_id` is the run id, so the worker routes it to that run's steer
    /// inbox.
    Steer,
    /// Child→parent: a gated-tool approval request raised mid-[`InboxKind::Run`]
    /// (the actor `ChildFrame::ApprovalRequest`). `body` is `{"id": "...",
    /// "request": {...}}`; `correlation_id` is the run id. The parent answers with
    /// an [`InboxKind::ApprovalReply`] carrying the same `id`.
    ApprovalRequest,
    /// Parent→child: the decision for an [`InboxKind::ApprovalRequest`] (the actor
    /// `ParentFrame::ApprovalReply`). `body` is `{"approved": bool}`;
    /// `correlation_id` is the approval request `id`, so the worker routes it to
    /// the waiting tool call.
    ApprovalReply,
    /// Child→parent: bounded, read-only tree page request for the active Run.
    /// The body carries only a correlation id and optional cursor.
    OwnedTreeRequest,
    /// Parent→child: canonical Host page or a fail-closed null page.
    OwnedTreeReply,
    /// Read the active remote Worker’s logical peers from the canonical Host.
    PeerTargetsRequest,
    /// Return the bounded logical peer listing for the correlated Run.
    PeerTargetsReply,
    /// Queue one logical peer message for the remote Child's canonical parent.
    PeerMessageRequest,
    /// Confirm the canonical Inbox receipt for the correlated remote Run.
    PeerMessageReply,
    /// Worker→Host logical SubAgent invocation for the fenced active Run.
    SubAgentRequest,
    /// Host→Worker result or fail-closed denial for that invocation.
    SubAgentReply,
    /// Typed logical-session envelope. This reuses the same Maildir
    /// claim/recover/ack protocol without making a worker mailbox id the
    /// durable address of a Bamboo Session.
    SessionEnvelope,
}

/// How a sub-agent should answer an [`InboxKind::Ask`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AskMode {
    /// Summarize/extract: answer from the agent's current state via an ephemeral
    /// side-query (a clone of the session), leaving the live task untouched.
    #[default]
    Query,
    /// Insert into the live conversation / redirect the goal: the question
    /// becomes a real user turn in the agent's running session, and the
    /// resulting assistant message is the answer.
    Steer,
}

/// Body of an [`InboxKind::Ask`] message (carried in `InboxMessage.body`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AskBody {
    pub question: String,
    #[serde(default)]
    pub mode: AskMode,
}

/// Body of an [`InboxKind::Reply`] message (carried in `InboxMessage.body`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReplyBody {
    pub answer: String,
}

/// A message addressed to an actor's mailbox. `body` is the opaque chat payload (domain `Message`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InboxMessage {
    pub id: MsgId,
    pub from: AgentRef,
    pub kind: InboxKind,
    pub body: serde_json::Value,
    pub created_at: DateTime<Utc>,
    /// For an [`InboxKind::Reply`], the [`MsgId`] of the [`InboxKind::Ask`] it
    /// answers — lets a parent match a reply to the ask it is awaiting. `None`
    /// for unsolicited messages (Task/Ask/Handoff).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<MsgId>,
}

impl InboxMessage {
    /// Stamp an outgoing message after the caller has prepared its ID and payload.
    pub fn new(id: MsgId, from: AgentRef, kind: InboxKind, body: serde_json::Value) -> Self {
        Self {
            id,
            from,
            kind,
            body,
            created_at: Utc::now(),
            correlation_id: None,
        }
    }

    /// Link a reply or event to the message that started the exchange.
    pub fn with_correlation_id(mut self, id: MsgId) -> Self {
        self.correlation_id = Some(id);
        self
    }
}

/// A claimed message plus its location in `cur/` (for `ack`).
#[derive(Debug, Clone)]
pub struct Delivered {
    pub msg: InboxMessage,
    pub cur_path: PathBuf,
}

/// Per-actor mailbox rooted at a `mailbox/` directory.
pub struct Mailbox {
    dir: PathBuf,
}

impl Mailbox {
    pub fn at(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    fn new_dir(&self) -> PathBuf {
        self.dir.join("new")
    }
    fn cur_dir(&self) -> PathBuf {
        self.dir.join("cur")
    }
    fn corrupt_dir(&self) -> PathBuf {
        self.dir.join("corrupt")
    }

    /// True if the mailbox holds NO messages at all — nothing pending in `new/`
    /// NOR claimed-in-flight in `cur/` (stricter than [`is_empty`](Self::is_empty),
    /// which only checks `new/`). A purge-safe emptiness check for mailbox GC: an
    /// empty, unsubscribed mailbox can be deleted (it is re-created on the next
    /// deliver/subscribe), reclaiming the per-run parent-link dirs that accumulate.
    pub fn is_fully_empty(&self) -> bool {
        fn has_message(d: &std::path::Path) -> bool {
            std::fs::read_dir(d)
                .map(|rd| {
                    rd.flatten().any(|e| {
                        let n = e.file_name();
                        let n = n.to_string_lossy();
                        // Skip the atomic-write temp (`.`-prefixed); count real msgs.
                        !n.starts_with('.') && n.ends_with(".json")
                    })
                })
                .unwrap_or(false)
        }
        !has_message(&self.new_dir()) && !has_message(&self.cur_dir())
    }

    pub async fn ensure_dirs(&self) -> Result<()> {
        for d in [self.new_dir(), self.cur_dir(), self.corrupt_dir()] {
            tokio::fs::create_dir_all(&d)
                .await
                .map_err(|e| StoreError::io(&d, e))?;
        }
        Ok(())
    }

    // ---- sender side (multi-writer, lock-free) ----------------------------

    /// Atomically deliver `msg` into `new/`. Safe under concurrent writers.
    pub async fn deliver(&self, msg: &InboxMessage) -> Result<MsgId> {
        let bytes = serde_json::to_vec_pretty(msg).map_err(|e| StoreError::decode(&self.dir, e))?;
        let nanos = msg.created_at.timestamp_nanos_opt().unwrap_or(0).max(0);
        // 20-digit zero-padded prefix => lexicographic order == time order; msgid breaks ties.
        let name = format!("{nanos:020}-{}.json", msg.id.0);
        // atomic_write puts its temp in new/ as a hidden `.`-file that drain skips.
        atomic_write(&self.new_dir().join(&name), &bytes).await?;
        Ok(msg.id.clone())
    }

    /// The same Maildir delivery with a cancellation fence on the final
    /// temp-file rename. A cancelled attempt publishes no visible message.
    pub async fn deliver_with_gate(
        &self,
        msg: &InboxMessage,
        gate: &bamboo_domain::AdmissionGate,
    ) -> Result<bamboo_domain::AdmissionCommit<MsgId>> {
        let bytes = serde_json::to_vec_pretty(msg).map_err(|e| StoreError::decode(&self.dir, e))?;
        let nanos = msg.created_at.timestamp_nanos_opt().unwrap_or(0).max(0);
        let name = format!("{nanos:020}-{}.json", msg.id.0);
        Ok(
            match atomic_write_with_gate(&self.new_dir().join(name), &bytes, Some(gate)).await? {
                bamboo_domain::AdmissionCommit::Committed(()) => {
                    bamboo_domain::AdmissionCommit::Committed(msg.id.clone())
                }
                bamboo_domain::AdmissionCommit::AlreadyCommitted => {
                    bamboo_domain::AdmissionCommit::AlreadyCommitted
                }
                bamboo_domain::AdmissionCommit::Cancelled => {
                    bamboo_domain::AdmissionCommit::Cancelled
                }
            },
        )
    }

    /// Deliver in an already-started synchronous filesystem job. The caller
    /// retains its original transaction locks; the optional gate only controls
    /// the actual final rename. No nested async or blocking job is scheduled.
    pub fn deliver_blocking(
        &self,
        msg: &InboxMessage,
        gate: Option<&bamboo_domain::AdmissionGate>,
        observe: impl Fn(&str, &std::path::Path) -> std::io::Result<()>,
    ) -> Result<bamboo_domain::AdmissionCommit<MsgId>> {
        let bytes = serde_json::to_vec_pretty(msg).map_err(|e| StoreError::decode(&self.dir, e))?;
        let nanos = msg.created_at.timestamp_nanos_opt().unwrap_or(0).max(0);
        let name = format!("{nanos:020}-{}.json", msg.id.0);
        Ok(
            match atomic_write_with_gate_blocking(
                &self.new_dir().join(name),
                &bytes,
                gate,
                observe,
            )? {
                bamboo_domain::AdmissionCommit::Committed(()) => {
                    bamboo_domain::AdmissionCommit::Committed(msg.id.clone())
                }
                bamboo_domain::AdmissionCommit::Cancelled => {
                    bamboo_domain::AdmissionCommit::Cancelled
                }
                bamboo_domain::AdmissionCommit::AlreadyCommitted => {
                    bamboo_domain::AdmissionCommit::AlreadyCommitted
                }
            },
        )
    }

    // ---- receiver side (single reader = the actor) ------------------------

    /// Claim and return all pending messages in `new/`, in delivery order.
    /// Each is renamed `new/ -> cur/`; corrupt files are quarantined and skipped.
    pub async fn drain(&self) -> Result<Vec<Delivered>> {
        self.ensure_dirs().await?;
        let names = self.sorted_json_names(&self.new_dir()).await?;
        let mut out = Vec::new();
        for name in names {
            let src = self.new_dir().join(&name);
            let dst = self.cur_dir().join(&name);
            // claim; if it's already gone (lost race), skip.
            if tokio::fs::rename(&src, &dst).await.is_err() {
                continue;
            }
            match read_msg(&dst).await {
                Ok(msg) => out.push(Delivered { msg, cur_path: dst }),
                Err(_) => {
                    let _ = tokio::fs::rename(&dst, &self.corrupt_dir().join(&name)).await;
                }
            }
        }
        Ok(out)
    }

    /// Acknowledge a processed message by its claimed location (O(1); preferred —
    /// [`Delivered::cur_path`] carries it). Idempotent (no-op if already gone).
    pub async fn ack_delivered(&self, delivered: &Delivered) -> Result<()> {
        self.ack_delivered_if_present(delivered).await.map(|_| ())
    }

    /// Delete exactly this claimed Maildir entry, reporting whether this call
    /// removed it. Callers maintaining a live pending count must decrement
    /// only for `true`; matching a message id could remove a different entry
    /// if two deliveries happened to reuse the same id.
    pub async fn ack_delivered_if_present(&self, delivered: &Delivered) -> Result<bool> {
        match tokio::fs::remove_file(&delivered.cur_path).await {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
            Err(e) => Err(StoreError::io(&delivered.cur_path, e)),
        }
    }

    /// Acknowledge a processed message by id: delete it from `cur/`. Returns
    /// `true` if a message was actually found and removed, `false` if it was
    /// already gone (idempotent no-op — a double-ack, or an id that was never
    /// claimed into `cur/`) — a caller that keeps a live pending-count
    /// alongside the mailbox (e.g. `bamboo-broker`'s `BrokerCore`, #53
    /// follow-up) needs this to decrement exactly once per message actually
    /// removed, not once per `ack` call.
    /// O(n) directory scan — prefer [`ack_delivered`](Self::ack_delivered)
    /// when you still hold the [`Delivered`]. Idempotent (no-op if gone).
    pub async fn ack(&self, id: &MsgId) -> Result<bool> {
        let needle = format!("-{}.json", id.0);
        let cur = self.cur_dir();
        let mut rd = match tokio::fs::read_dir(&cur).await {
            Ok(rd) => rd,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(StoreError::io(&cur, e)),
        };
        while let Some(ent) = rd.next_entry().await.map_err(|e| StoreError::io(&cur, e))? {
            let fname = ent.file_name().to_string_lossy().into_owned();
            if fname.ends_with(&needle) {
                tokio::fs::remove_file(ent.path())
                    .await
                    .map_err(|e| StoreError::io(ent.path(), e))?;
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Re-yield messages left in `cur/` by a previous (crashed) activation, in order.
    pub async fn recover(&self) -> Result<Vec<Delivered>> {
        self.ensure_dirs().await?;
        let names = self.sorted_json_names(&self.cur_dir()).await?;
        let mut out = Vec::new();
        for name in names {
            let path = self.cur_dir().join(&name);
            match read_msg(&path).await {
                Ok(msg) => out.push(Delivered {
                    msg,
                    cur_path: path,
                }),
                Err(_) => {
                    let _ = tokio::fs::rename(&path, &self.corrupt_dir().join(&name)).await;
                }
            }
        }
        Ok(out)
    }

    /// True if `new/` has no pending messages.
    pub async fn is_empty(&self) -> Result<bool> {
        Ok(self.sorted_json_names(&self.new_dir()).await?.is_empty())
    }

    /// Count of messages currently pending in this mailbox: not-yet-claimed
    /// (`new/`) plus claimed-but-unacked (`cur/`). A real reader claims (drain)
    /// and acks promptly, so this only grows unbounded when nobody is
    /// consuming — used to cap a session's backlog against a `deliver` flood
    /// aimed at an offline/never-draining mailbox (disk-exhaustion DoS
    /// defense, #53).
    pub async fn pending_count(&self) -> Result<usize> {
        Ok(self.sorted_json_names(&self.new_dir()).await?.len()
            + self.sorted_json_names(&self.cur_dir()).await?.len())
    }

    async fn sorted_json_names(&self, dir: &std::path::Path) -> Result<Vec<String>> {
        let mut rd = match tokio::fs::read_dir(dir).await {
            Ok(rd) => rd,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(StoreError::io(dir, e)),
        };
        let mut names = Vec::new();
        while let Some(ent) = rd.next_entry().await.map_err(|e| StoreError::io(dir, e))? {
            let fname = ent.file_name().to_string_lossy().into_owned();
            if fname.starts_with('.') || !fname.ends_with(".json") {
                continue; // skip hidden temp files / non-messages
            }
            names.push(fname);
        }
        names.sort();
        Ok(names)
    }
}

async fn read_msg(path: &std::path::Path) -> Result<InboxMessage> {
    let bytes = tokio::fs::read(path)
        .await
        .map_err(|e| StoreError::io(path, e))?;
    serde_json::from_slice(&bytes).map_err(|e| StoreError::decode(path, e))
}

/// Consumer-side dedupe set for at-least-once delivery; persist with the session state.
///
/// **Bounded**: keeps the most recent [`ADMITTED_SET_CAPACITY`] ids, evicting the
/// oldest. Redelivery only ever happens for *recently* claimed-but-unacked
/// messages, so a bounded recency window is sufficient — and a long-lived actor
/// can't grow it without limit.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(from = "Vec<MsgId>", into = "Vec<MsgId>")]
pub struct AdmittedSet {
    order: std::collections::VecDeque<MsgId>,
    index: HashSet<MsgId>,
}

/// Max ids an [`AdmittedSet`] retains (oldest evicted beyond this).
pub const ADMITTED_SET_CAPACITY: usize = 4096;

impl AdmittedSet {
    pub fn contains(&self, id: &MsgId) -> bool {
        self.index.contains(id)
    }
    /// Record `id` as admitted. Returns `true` if newly inserted (i.e. should admit now).
    pub fn insert(&mut self, id: MsgId) -> bool {
        if !self.index.insert(id.clone()) {
            return false;
        }
        self.order.push_back(id);
        while self.order.len() > ADMITTED_SET_CAPACITY {
            if let Some(evicted) = self.order.pop_front() {
                self.index.remove(&evicted);
            }
        }
        true
    }
    pub fn len(&self) -> usize {
        self.order.len()
    }
    pub fn is_empty(&self) -> bool {
        self.order.is_empty()
    }
}

impl From<Vec<MsgId>> for AdmittedSet {
    fn from(ids: Vec<MsgId>) -> Self {
        let mut set = AdmittedSet::default();
        for id in ids {
            set.insert(id);
        }
        set
    }
}

impl From<AdmittedSet> for Vec<MsgId> {
    fn from(set: AdmittedSet) -> Self {
        set.order.into_iter().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use serde_json::json;
    use tempfile::TempDir;

    fn mailbox() -> (TempDir, Mailbox) {
        let dir = TempDir::new().unwrap();
        let mb = Mailbox::at(dir.path().join("mailbox"));
        (dir, mb)
    }

    fn msg(seq: u32) -> InboxMessage {
        InboxMessage::new(
            MsgId::new(),
            AgentRef::session("parent"),
            InboxKind::Task,
            json!({ "seq": seq }),
        )
    }

    #[test]
    fn ask_reply_bodies_and_correlation_round_trip() {
        // Ask body: question + mode (default query).
        let ask = AskBody {
            question: "what did you find?".into(),
            mode: AskMode::Query,
        };
        let ask_json = serde_json::to_value(&ask).unwrap();
        assert_eq!(ask_json["mode"], "query");
        assert_eq!(serde_json::from_value::<AskBody>(ask_json).unwrap(), ask);
        // mode defaults to query when absent.
        let defaulted: AskBody = serde_json::from_value(json!({ "question": "q" })).unwrap();
        assert_eq!(defaulted.mode, AskMode::Query);
        // steer round-trips.
        assert_eq!(
            serde_json::from_value::<AskMode>(json!("steer")).unwrap(),
            AskMode::Steer
        );

        // Reply correlation: a Reply carries the Ask's id.
        let ask_id = MsgId::new();
        let reply = InboxMessage::new(
            MsgId::new(),
            AgentRef::session("child"),
            InboxKind::Reply,
            serde_json::to_value(ReplyBody {
                answer: "found X".into(),
            })
            .unwrap(),
        )
        .with_correlation_id(ask_id.clone());
        let round: InboxMessage =
            serde_json::from_value(serde_json::to_value(&reply).unwrap()).unwrap();
        assert_eq!(round.correlation_id, Some(ask_id));
        assert_eq!(round.kind, InboxKind::Reply);
        // Back-compat: a message serialized without correlation_id still parses.
        let legacy: InboxMessage = serde_json::from_value(json!({
            "id": MsgId::new(),
            "from": { "session_id": "p" },
            "kind": "task",
            "body": {},
            "created_at": Utc::now().to_rfc3339(),
        }))
        .unwrap();
        assert_eq!(legacy.correlation_id, None);
    }

    #[tokio::test]
    async fn deliver_then_drain_then_ack() {
        let (_d, mb) = mailbox();
        let m = msg(1);
        mb.deliver(&m).await.unwrap();

        assert!(!mb.is_empty().await.unwrap());
        let batch = mb.drain().await.unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].msg.id, m.id);
        assert!(mb.is_empty().await.unwrap()); // moved out of new/

        mb.ack(&m.id).await.unwrap();
        // nothing left in cur/ -> recover yields nothing
        assert!(mb.recover().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn multi_writer_no_loss() {
        let (_d, mb) = mailbox();
        mb.ensure_dirs().await.unwrap();
        let dir = mb.dir.clone();

        let mut handles = Vec::new();
        for i in 0..50u32 {
            let d = dir.clone();
            handles.push(tokio::spawn(async move {
                let mb = Mailbox::at(d);
                mb.deliver(&msg(i)).await.unwrap();
            }));
        }
        for h in handles {
            h.await.unwrap();
        }

        let batch = mb.drain().await.unwrap();
        assert_eq!(batch.len(), 50);
        let ids: HashSet<_> = batch.iter().map(|d| d.msg.id.clone()).collect();
        assert_eq!(ids.len(), 50); // all unique, none lost
    }

    #[tokio::test]
    async fn drain_is_time_ordered() {
        let (_d, mb) = mailbox();
        let base = Utc.timestamp_opt(1_700_000_000, 0).unwrap();
        for i in 0..5u32 {
            let mut m = msg(i);
            m.created_at = base + chrono::Duration::seconds(i as i64);
            mb.deliver(&m).await.unwrap();
        }
        let batch = mb.drain().await.unwrap();
        let seqs: Vec<u32> = batch
            .iter()
            .map(|d| d.msg.body["seq"].as_u64().unwrap() as u32)
            .collect();
        assert_eq!(seqs, vec![0, 1, 2, 3, 4]);
    }

    #[tokio::test]
    async fn recover_returns_unacked_leftovers() {
        let (_d, mb) = mailbox();
        let m = msg(1);
        mb.deliver(&m).await.unwrap();
        let batch = mb.drain().await.unwrap(); // claimed into cur/, not acked
        assert_eq!(batch.len(), 1);

        // simulate crash + reactivation: a fresh handle on the same dir
        let mb2 = Mailbox::at(mb.dir.clone());
        let recovered = mb2.recover().await.unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].msg.id, m.id);
    }

    #[tokio::test]
    async fn corrupt_file_is_quarantined() {
        let (_d, mb) = mailbox();
        mb.ensure_dirs().await.unwrap();
        // a well-formed message + a bogus one
        mb.deliver(&msg(1)).await.unwrap();
        tokio::fs::write(
            mb.new_dir().join("00000000000000000001-bogus.json"),
            b"not json",
        )
        .await
        .unwrap();

        let batch = mb.drain().await.unwrap();
        assert_eq!(batch.len(), 1); // the good one came through
        let mut rd = tokio::fs::read_dir(mb.corrupt_dir()).await.unwrap();
        let mut corrupt = 0;
        while rd.next_entry().await.unwrap().is_some() {
            corrupt += 1;
        }
        assert_eq!(corrupt, 1); // the bogus one quarantined
    }

    #[tokio::test]
    async fn admitted_set_dedupes() {
        let mut seen = AdmittedSet::default();
        let id = MsgId::new();
        assert!(seen.insert(id.clone())); // first time -> admit
        assert!(seen.contains(&id));
        assert!(!seen.insert(id.clone())); // redelivery -> skip
        assert_eq!(seen.len(), 1);
    }

    #[test]
    fn admitted_set_is_bounded_and_serde_round_trips() {
        let mut seen = AdmittedSet::default();
        let first = MsgId::new();
        seen.insert(first.clone());
        for _ in 0..ADMITTED_SET_CAPACITY {
            seen.insert(MsgId::new());
        }
        // capacity respected; the oldest id was evicted
        assert_eq!(seen.len(), ADMITTED_SET_CAPACITY);
        assert!(!seen.contains(&first));

        // serde round-trip preserves membership (index rebuilt on load)
        let json = serde_json::to_string(&seen).unwrap();
        let restored: AdmittedSet = serde_json::from_str(&json).unwrap();
        assert_eq!(restored.len(), seen.len());
        let probe = Vec::<MsgId>::from(seen.clone())[0].clone();
        assert!(restored.contains(&probe));
    }

    #[tokio::test]
    async fn ack_delivered_removes_by_path() {
        let (_d, mb) = mailbox();
        mb.deliver(&msg(1)).await.unwrap();
        let batch = mb.drain().await.unwrap();
        assert!(mb.ack_delivered_if_present(&batch[0]).await.unwrap());
        assert!(mb.recover().await.unwrap().is_empty()); // cur/ empty
        assert!(!mb.ack_delivered_if_present(&batch[0]).await.unwrap());
        mb.ack_delivered(&batch[0]).await.unwrap(); // old API remains idempotent
    }

    #[tokio::test]
    async fn ack_delivered_if_present_does_not_remove_another_entry_with_same_id() {
        let (_d, mb) = mailbox();
        let first = msg(1);
        let mut second = msg(2);
        second.id = first.id.clone();
        second.created_at = first.created_at + chrono::Duration::seconds(1);
        mb.deliver(&first).await.unwrap();
        mb.deliver(&second).await.unwrap();
        let batch = mb.drain().await.unwrap();
        assert_eq!(batch.len(), 2);

        assert!(mb.ack_delivered_if_present(&batch[0]).await.unwrap());
        assert!(!mb.ack_delivered_if_present(&batch[0]).await.unwrap());
        let remaining = mb.recover().await.unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].msg.body, second.body);
    }
}

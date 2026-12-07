//! Safe, runner-owned visible-message replay for late subscribers.
//!
//! This state is deliberately independent from the full-fidelity `AgentEvent`
//! stream. It retains only visible assistant text plus minimal reconciliation
//! controls. Ordinary replay clears at the durable history barrier; a selected
//! execution can retain the same buffer for its finite runner lifetime.

use std::sync::{Arc, Mutex, MutexGuard};

use bamboo_domain::{ModelTokenUsage, TokenUsage};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;
use uuid::Uuid;

use super::runner_state::AgentStatus;

tokio::task_local! {
    pub(crate) static SELECTED_MODEL_USAGE_OUTPUT: Arc<VisibleMessageStream>;
}

/// One visible assistant message retained until durable history is confirmed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VisibleAssistantMessage {
    pub id: String,
    pub content: String,
    pub created_at: DateTime<Utc>,
    #[serde(skip)]
    round_count: u32,
    #[serde(skip)]
    committed: bool,
}

/// Atomic point-in-time replay for a message-only subscriber.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VisibleMessageSnapshot {
    pub version: u64,
    pub messages: Vec<VisibleAssistantMessage>,
    pub terminal: Option<String>,
    pub history_committed: bool,
}

/// Host-captured identity for one receipt-bound execution's visible output.
/// This is read data, never an execution capability or a transcript proof.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectedRunOutputIdentity {
    pub session_id: String,
    pub run_id: String,
    pub session_created_at: DateTime<Utc>,
    pub conversation_ledger_sha256: Option<String>,
    pub message_id: bamboo_domain::SessionMessageId,
    pub ingress_seq: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SelectedRunFinalStatus {
    Completed,
    Cancelled,
    Error,
}

/// Measured subdivisions of the normalized totals for a selected run.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectedRunUsageDetails {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_read_input_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_write_input_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_tokens: Option<u64>,
}

impl SelectedRunUsageDetails {
    fn add(self, other: Self) -> Self {
        let add = |previous: Option<u64>, current: Option<u64>| previous?.checked_add(current?);
        Self {
            cache_read_input_tokens: add(
                self.cache_read_input_tokens,
                other.cache_read_input_tokens,
            ),
            cache_write_input_tokens: add(
                self.cache_write_input_tokens,
                other.cache_write_input_tokens,
            ),
            reasoning_tokens: add(self.reasoning_tokens, other.reasoning_tokens),
        }
    }
}

/// A bounded replacement snapshot of one run's visible output.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectedRunOutputSnapshot {
    pub identity: SelectedRunOutputIdentity,
    pub output: VisibleMessageSnapshot,
    pub truncated: bool,
    pub final_status: Option<SelectedRunFinalStatus>,
    #[serde(default)]
    pub suspended: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_created_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_usage: Option<TokenUsage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_usage_details: Option<SelectedRunUsageDetails>,
}

/// Safe realtime event emitted by [`VisibleMessageStream`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VisibleMessageEvent {
    pub version: u64,
    pub kind: VisibleMessageEventKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VisibleMessageEventKind {
    Started {
        message_id: String,
        created_at: DateTime<Utc>,
    },
    Delta {
        message_id: String,
        offset: usize,
        content: String,
        created_at: DateTime<Utc>,
    },
    Discarded {
        message_id: String,
    },
    Terminal {
        reason: String,
    },
    HistoryCommitted,
}

#[derive(Debug, Default)]
struct VisibleMessageReplay {
    version: u64,
    round_count: u32,
    active_message_id: Option<String>,
    messages: Vec<VisibleAssistantMessage>,
    terminal: Option<String>,
    history_committed: bool,
    selected_output: Option<SelectedRunOutputIdentity>,
    selected_final_status: Option<SelectedRunFinalStatus>,
    selected_suspended: bool,
    selected_usage: SelectedUsage,
}

#[derive(Debug, Clone, Copy, Default)]
enum SelectedUsage {
    #[default]
    Unobserved,
    Measured(TokenUsage, SelectedRunUsageDetails),
    Incomplete,
}

/// Per-run message-only replay and broadcast state.
///
/// The replay is intentionally not byte-capped: it contains only visible text
/// generated by the current run and remains authoritative until durable history
/// is acknowledged. Selected output may retain it until the existing runner
/// is replaced/evicted. Silently evicting it would make subscribers lose text.
#[derive(Debug)]
pub struct VisibleMessageStream {
    created_at: DateTime<Utc>,
    state: Mutex<VisibleMessageReplay>,
    sender: broadcast::Sender<VisibleMessageEvent>,
}

impl Default for VisibleMessageStream {
    fn default() -> Self {
        Self::new()
    }
}

impl VisibleMessageStream {
    const CHANNEL_CAPACITY: usize = 1000;

    pub fn new() -> Self {
        let (sender, _) = broadcast::channel(Self::CHANNEL_CAPACITY);
        Self {
            created_at: Utc::now(),
            state: Mutex::new(VisibleMessageReplay::default()),
            sender,
        }
    }

    fn lock(&self) -> MutexGuard<'_, VisibleMessageReplay> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn send_locked(&self, event: VisibleMessageEvent) {
        let _ = self.sender.send(event);
    }

    /// Copy only the recent visible text still awaiting durable history.
    pub fn pending_text_tail(
        &self,
        mut max_bytes: usize,
        max_messages: usize,
    ) -> (Vec<VisibleAssistantMessage>, bool) {
        let state = self.lock();
        let mut messages = Vec::new();
        let mut truncated = false;
        for message in state
            .messages
            .iter()
            .rev()
            .filter(|message| !message.committed && !message.content.is_empty())
        {
            if messages.len() == max_messages {
                truncated = true;
                break;
            }
            let from = message
                .content
                .ceil_char_boundary(message.content.len().saturating_sub(max_bytes));
            let tail = &message.content[from..];
            if tail.is_empty() {
                truncated = true;
                break;
            }
            max_bytes -= tail.len();
            messages.push(VisibleAssistantMessage {
                id: message.id.clone(),
                content: tail.to_owned(),
                created_at: message.created_at,
                round_count: message.round_count,
                committed: false,
            });
            if from > 0 {
                truncated = true;
                break;
            }
        }
        messages.reverse();
        (messages, truncated)
    }

    /// Subscribe before taking the snapshot. Concurrent events are either in the
    /// snapshot or queued with a greater version, never neither.
    pub fn subscribe_with_snapshot(
        &self,
    ) -> (
        broadcast::Receiver<VisibleMessageEvent>,
        VisibleMessageSnapshot,
    ) {
        let receiver = self.sender.subscribe();
        let state = self.lock();
        let snapshot = VisibleMessageSnapshot {
            version: state.version,
            messages: state
                .messages
                .iter()
                .filter(|message| !message.committed && !message.content.is_empty())
                .cloned()
                .collect(),
            terminal: state.terminal.clone(),
            history_committed: state.history_committed,
        };
        (receiver, snapshot)
    }

    /// Called only from a live selected reservation with its actual Root writer,
    /// before any producer starts. The same buffer remains owned by this runner;
    /// replacement/eviction/restart never reconstructs it from session history.
    pub(crate) fn retain_selected_output(
        &self,
        owner: &bamboo_domain::RootActorRuntimeWrite,
        receipt: bamboo_domain::SessionInboxReceipt,
    ) -> std::io::Result<()> {
        let identity = SelectedRunOutputIdentity {
            session_id: owner.fence.actor_id.clone(),
            run_id: owner.fence.run_id.clone(),
            session_created_at: owner.created_at,
            conversation_ledger_sha256: owner
                .conversation_generation
                .ledger_sha256()
                .map_err(std::io::Error::other)?,
            message_id: receipt.id,
            ingress_seq: receipt.generation,
        };
        let mut state = self.lock();
        if let Some(current) = &state.selected_output {
            return if current == &identity {
                Ok(())
            } else {
                Err(std::io::Error::other(
                    "Selected output identity cannot change",
                ))
            };
        }
        if state.version != 0 || identity.ingress_seq == 0 {
            return Err(std::io::Error::other(
                "Selected output must bind before publication",
            ));
        }
        state.selected_output = Some(identity);
        Ok(())
    }

    /// Capture up to 64 KiB of visible text and 64 messages for exact readback.
    /// Committed text is included, while ordinary WS snapshots hide that prefix.
    pub fn selected_output_snapshot(&self) -> Option<SelectedRunOutputSnapshot> {
        self.selected_snapshot_with_limits(64 * 1024, 64)
    }

    /// Read the whole visible output directly from the owning live stream.
    pub fn selected_live_output(&self) -> Option<SelectedRunOutputSnapshot> {
        self.selected_snapshot_with_limits(usize::MAX, usize::MAX)
    }

    /// Detect output and finalization changes without cloning the visible text.
    pub fn selected_output_position(&self) -> (u64, Option<SelectedRunFinalStatus>) {
        let state = self.lock();
        (state.version, state.selected_final_status)
    }

    fn selected_snapshot_with_limits(
        &self,
        mut remaining_bytes: usize,
        message_limit: usize,
    ) -> Option<SelectedRunOutputSnapshot> {
        let state = self.lock();
        let identity = state.selected_output.clone()?;
        let mut messages = Vec::new();
        let mut truncated = false;
        for message in state.messages.iter().filter(|m| !m.content.is_empty()) {
            let content_end = message
                .content
                .floor_char_boundary(message.content.len().min(remaining_bytes));
            if content_end == 0 || messages.len() == message_limit {
                truncated = true;
                break;
            }
            remaining_bytes -= content_end;
            messages.push(VisibleAssistantMessage {
                id: message.id.clone(),
                content: message.content[..content_end].to_owned(),
                created_at: message.created_at,
                round_count: message.round_count,
                committed: message.committed,
            });
            if content_end < message.content.len() {
                truncated = true;
                break;
            }
        }
        Some(SelectedRunOutputSnapshot {
            identity,
            output: VisibleMessageSnapshot {
                version: state.version,
                messages,
                terminal: state.terminal.clone(),
                history_committed: state.history_committed,
            },
            truncated,
            final_status: state.selected_final_status,
            suspended: state.selected_suspended,
            run_created_at: Some(self.created_at),
            provider_usage: match (state.selected_usage, state.selected_final_status) {
                (SelectedUsage::Measured(usage, _), Some(_)) => Some(usage),
                _ => None,
            },
            provider_usage_details: match (state.selected_usage, state.selected_final_status) {
                (SelectedUsage::Measured(_, details), Some(_))
                    if details != SelectedRunUsageDetails::default() =>
                {
                    Some(details)
                }
                _ => None,
            },
        })
    }

    /// Record one dispatched call at the provider-usage boundary. A missing
    /// component on any call leaves the activation total unknown.
    pub(crate) fn record_selected_model_usage(&self, usage: Option<&ModelTokenUsage>) {
        let mut state = self.lock();
        let (previous, previous_details) = match state.selected_usage {
            SelectedUsage::Unobserved => (TokenUsage::default(), None),
            SelectedUsage::Measured(previous, details) => (previous, Some(details)),
            SelectedUsage::Incomplete => return,
        };
        let measured = usage.and_then(|usage| {
            let prompt_tokens = previous.prompt_tokens.checked_add(usage.input_tokens?)?;
            let completion_tokens = previous
                .completion_tokens
                .checked_add(usage.output_tokens?)?;
            let total = TokenUsage {
                prompt_tokens,
                completion_tokens,
                total_tokens: prompt_tokens.checked_add(completion_tokens)?,
            };
            let details = SelectedRunUsageDetails {
                cache_read_input_tokens: usage.cache_read_input_tokens,
                cache_write_input_tokens: usage.cache_write_input_tokens,
                reasoning_tokens: usage.reasoning_tokens,
            };
            Some(SelectedUsage::Measured(
                total,
                previous_details.map_or(details, |previous| previous.add(details)),
            ))
        });
        state.selected_usage = measured.unwrap_or(SelectedUsage::Incomplete);
    }

    pub(super) fn finalize_selected_output(&self, status: &AgentStatus, suspended: bool) {
        let mut state = self.lock();
        if state.selected_output.is_none() {
            return;
        }
        state.selected_suspended = suspended;
        state.selected_final_status = match status {
            AgentStatus::Completed => Some(SelectedRunFinalStatus::Completed),
            AgentStatus::Cancelled => Some(SelectedRunFinalStatus::Cancelled),
            AgentStatus::Error(_) => Some(SelectedRunFinalStatus::Error),
            AgentStatus::Pending | AgentStatus::Running => None,
        };
    }

    pub fn begin_round(&self, round_count: u32) {
        self.lock().round_count = round_count;
    }

    /// Start one provider response. Previous segments remain replayable until an
    /// explicit discard or the durable-history barrier; a later attempt in the
    /// same round does not prove the earlier segment was rolled back.
    pub fn start(&self, message_id: String, created_at: DateTime<Utc>) {
        let mut state = self.lock();
        // A post-barrier producer reusing an id starts the same replacement
        // value an ordinary cleared stream would have; never append old text.
        if let Some(previous) = state
            .messages
            .iter()
            .position(|m| m.id == message_id && m.committed)
        {
            state.messages.remove(previous);
        }
        if !state
            .messages
            .iter()
            .any(|message| message.id == message_id)
        {
            let round_count = state.round_count;
            state.messages.push(VisibleAssistantMessage {
                id: message_id.clone(),
                content: String::new(),
                created_at,
                round_count,
                committed: false,
            });
        }
        state.active_message_id = Some(message_id.clone());
        state.history_committed = false;
        state.version = state.version.saturating_add(1);
        self.send_locked(VisibleMessageEvent {
            version: state.version,
            kind: VisibleMessageEventKind::Started {
                message_id,
                created_at,
            },
        });
    }

    /// Append visible assistant text. Legacy producers without an explicit start
    /// receive a host-minted temporary identity and reconcile on history commit.
    pub fn append(&self, content: String) {
        if content.is_empty() {
            return;
        }
        let mut state = self.lock();
        state.history_committed = false;
        let message_id = match state.active_message_id.clone() {
            Some(message_id) => message_id,
            None => {
                let message_id = Uuid::new_v4().to_string();
                let created_at = Utc::now();
                let round_count = state.round_count;
                state.messages.push(VisibleAssistantMessage {
                    id: message_id.clone(),
                    content: String::new(),
                    created_at,
                    round_count,
                    committed: false,
                });
                state.active_message_id = Some(message_id.clone());
                state.version = state.version.saturating_add(1);
                self.send_locked(VisibleMessageEvent {
                    version: state.version,
                    kind: VisibleMessageEventKind::Started {
                        message_id: message_id.clone(),
                        created_at,
                    },
                });
                message_id
            }
        };

        let Some(index) = state
            .messages
            .iter()
            .position(|message| message.id == message_id)
        else {
            return;
        };
        let offset = state.messages[index].content.len();
        let created_at = state.messages[index].created_at;
        state.messages[index].content.push_str(&content);
        state.version = state.version.saturating_add(1);
        self.send_locked(VisibleMessageEvent {
            version: state.version,
            kind: VisibleMessageEventKind::Delta {
                message_id,
                offset,
                content,
                created_at,
            },
        });
    }

    pub fn discard(&self, message_id: &str) {
        let mut state = self.lock();
        let previous_len = state.messages.len();
        state.messages.retain(|message| message.id != message_id);
        if state.messages.len() == previous_len {
            return;
        }
        if state.active_message_id.as_deref() == Some(message_id) {
            state.active_message_id = None;
        }
        state.history_committed = false;
        state.version = state.version.saturating_add(1);
        self.send_locked(VisibleMessageEvent {
            version: state.version,
            kind: VisibleMessageEventKind::Discarded {
                message_id: message_id.to_string(),
            },
        });
    }

    pub fn mark_terminal(&self, reason: impl Into<String>) {
        let mut state = self.lock();
        let reason = reason.into();
        if state.terminal.as_deref() == Some(reason.as_str()) {
            return;
        }
        state.terminal = Some(reason.clone());
        state.version = state.version.saturating_add(1);
        self.send_locked(VisibleMessageEvent {
            version: state.version,
            kind: VisibleMessageEventKind::Terminal { reason },
        });
    }

    /// Reconcile ordinary replay only after durable history publication.
    /// Selected output retains the same bytes until its runner is reclaimed.
    pub fn history_committed(&self) {
        let mut state = self.lock();
        if state.selected_output.is_some() {
            for message in &mut state.messages {
                message.committed = true;
            }
        } else {
            state.messages.clear();
        }
        state.active_message_id = None;
        state.history_committed = true;
        state.version = state.version.saturating_add(1);
        self.send_locked(VisibleMessageEvent {
            version: state.version,
            kind: VisibleMessageEventKind::HistoryCommitted,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pending_text_tail_is_bounded_and_reports_omissions() {
        let stream = VisibleMessageStream::new();
        stream.start("first".into(), Utc::now());
        stream.append("earlier text".into());
        stream.start("second".into(), Utc::now());
        stream.append("前中后".into());

        let (messages, truncated) = stream.pending_text_tail(7, 4);
        assert!(truncated);
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].id, "second");
        assert_eq!(messages[0].content, "中后");

        let (messages, truncated) = stream.pending_text_tail(64, 1);
        assert!(truncated);
        assert_eq!(messages[0].content, "前中后");
        assert!(!stream.pending_text_tail(64, 4).1);

        stream.history_committed();
        assert_eq!(stream.pending_text_tail(64, 4), (Vec::new(), false));
    }

    #[test]
    fn subscribe_snapshot_and_live_tail_have_no_overlap_after_version_filter() {
        let stream = VisibleMessageStream::new();
        stream.begin_round(0);
        let created_at = Utc::now();
        stream.start("message-1".into(), created_at);
        stream.append("before".into());

        let (mut receiver, snapshot) = stream.subscribe_with_snapshot();
        assert_eq!(snapshot.messages[0].content, "before");
        stream.append(" after".into());

        let event = receiver.try_recv().expect("live delta");
        assert!(event.version > snapshot.version);
        assert!(matches!(
            event.kind,
            VisibleMessageEventKind::Delta { offset: 6, ref content, .. } if content == " after"
        ));
    }

    #[test]
    fn explicit_retry_rollback_discards_previous_attempt() {
        let stream = VisibleMessageStream::new();
        stream.begin_round(2);
        stream.start("attempt-1".into(), Utc::now());
        stream.append("partial".into());
        let (mut receiver, snapshot) = stream.subscribe_with_snapshot();
        assert_eq!(snapshot.messages.len(), 1);

        stream.discard("attempt-1");
        stream.start("attempt-2".into(), Utc::now());
        let discarded = receiver.try_recv().expect("discarded event");
        let started = receiver.try_recv().expect("replacement start");
        assert!(matches!(
            discarded.kind,
            VisibleMessageEventKind::Discarded { ref message_id } if message_id == "attempt-1"
        ));
        assert!(matches!(
            started.kind,
            VisibleMessageEventKind::Started { ref message_id, .. } if message_id == "attempt-2"
        ));
    }

    #[test]
    fn multi_round_messages_survive_until_history_commit() {
        let stream = VisibleMessageStream::new();
        stream.begin_round(1);
        stream.start("round-1".into(), Utc::now());
        stream.append("first".into());
        stream.begin_round(2);
        stream.start("round-2".into(), Utc::now());
        stream.append("second".into());

        let (_, snapshot) = stream.subscribe_with_snapshot();
        assert_eq!(snapshot.messages.len(), 2);
        assert_eq!(snapshot.messages[0].round_count, 1);
        assert_eq!(snapshot.messages[0].content, "first");
        assert_eq!(snapshot.messages[1].round_count, 2);
        assert_eq!(snapshot.messages[1].content, "second");
    }

    #[test]
    fn failed_and_cancelled_terminal_reasons_remain_in_late_snapshots() {
        for reason in ["error", "cancelled"] {
            let stream = VisibleMessageStream::new();
            stream.start("partial".into(), Utc::now());
            stream.append("visible prefix".into());
            stream.mark_terminal(reason);

            let (_, snapshot) = stream.subscribe_with_snapshot();
            assert_eq!(snapshot.terminal.as_deref(), Some(reason));
            assert_eq!(snapshot.messages[0].content, "visible prefix");
        }
    }

    #[test]
    fn history_commit_clears_text_only_after_control_is_emitted() {
        let stream = VisibleMessageStream::new();
        stream.start("message-1".into(), Utc::now());
        stream.append("visible".into());
        let (mut receiver, snapshot) = stream.subscribe_with_snapshot();
        assert_eq!(snapshot.messages.len(), 1);

        stream.history_committed();
        let committed = receiver.try_recv().expect("history commit control");
        assert!(matches!(
            committed.kind,
            VisibleMessageEventKind::HistoryCommitted
        ));
        let (_, settled) = stream.subscribe_with_snapshot();
        assert!(settled.messages.is_empty());
        assert!(settled.history_committed);
    }

    fn selected_owner() -> bamboo_domain::RootActorRuntimeWrite {
        bamboo_domain::RootActorRuntimeWrite {
            fence: bamboo_domain::ActorActivationFence {
                schema_version: 1,
                actor_id: "output-root".into(),
                activation_id: "activation".into(),
                attempt: 1,
                run_id: "output-run".into(),
                lease_owner: "host".into(),
                lease_epoch: 1,
            },
            created_at: Utc::now(),
            conversation_generation: bamboo_domain::Session::new("output-root", "model")
                .conversation_generation_observation(),
        }
    }
    fn selected_receipt() -> bamboo_domain::SessionInboxReceipt {
        bamboo_domain::SessionInboxReceipt {
            id: bamboo_domain::SessionMessageId::parse("selected-input").unwrap(),
            generation: 7,
        }
    }

    #[test]
    fn run_output_retains_same_bytes_after_history_without_changing_ws_replay() {
        let stream = VisibleMessageStream::new();
        let owner = selected_owner();
        stream
            .retain_selected_output(&owner, selected_receipt())
            .unwrap();
        stream.start("visible".into(), Utc::now());
        stream.append("界\r\nfinal".into());
        stream.mark_terminal("complete");
        let before = stream.selected_output_snapshot().unwrap();
        stream.history_committed();
        let replay = stream.selected_output_snapshot().unwrap();
        assert_eq!(replay.identity.session_id, owner.fence.actor_id);
        assert_eq!(replay.identity.run_id, owner.fence.run_id);
        assert_eq!(replay.identity.session_created_at, owner.created_at);
        assert_eq!(replay.identity.message_id, selected_receipt().id);
        assert_eq!(replay.identity.ingress_seq, selected_receipt().generation);
        assert_eq!(
            serde_json::to_value(&replay.output.messages).unwrap(),
            serde_json::to_value(&before.output.messages).unwrap()
        );
        assert!(replay.output.history_committed && replay.output.version > before.output.version);
        assert_eq!(replay.output.terminal.as_deref(), Some("complete"));
        let (_, legacy) = stream.subscribe_with_snapshot();
        assert!(legacy.messages.is_empty());
        assert!(legacy.history_committed);
        let wire = serde_json::to_value(&replay.output).unwrap();
        assert_eq!(wire["messages"][0].as_object().unwrap().len(), 3);
        assert!(wire["messages"][0].get("committed").is_none());
    }

    #[test]
    fn run_output_rejects_rebinding_or_late_opt_in_and_defaults_to_no_receipt() {
        let stream = VisibleMessageStream::new();
        assert!(stream.selected_output_snapshot().is_none());
        let owner = selected_owner();
        stream
            .retain_selected_output(&owner, selected_receipt())
            .unwrap();
        stream
            .retain_selected_output(&owner, selected_receipt())
            .unwrap();
        let mut foreign = owner.clone();
        foreign.fence.run_id = "successor".into();
        assert!(stream
            .retain_selected_output(&foreign, selected_receipt())
            .is_err());
        let mut foreign = owner.clone();
        foreign.created_at += chrono::Duration::seconds(1);
        assert!(stream
            .retain_selected_output(&foreign, selected_receipt())
            .is_err());
        let mut receipt = selected_receipt();
        receipt.generation += 1;
        assert!(stream.retain_selected_output(&owner, receipt).is_err());
        let late = VisibleMessageStream::new();
        late.append("unattributed prefix".into());
        assert!(late
            .retain_selected_output(&owner, selected_receipt())
            .is_err());
        assert!(late.selected_output_snapshot().is_none());
    }

    #[test]
    fn run_output_checkpoint_bounds_preserve_utf8_and_leave_ws_replay_intact() {
        let stream = VisibleMessageStream::new();
        stream
            .retain_selected_output(&selected_owner(), selected_receipt())
            .unwrap();
        let prefix = "X".repeat(64 * 1024 - 2);
        let full_text = format!("{prefix}界tail");
        stream.append(full_text.clone());
        let snapshot = stream.selected_output_snapshot().unwrap();
        assert!(snapshot.truncated);
        assert_eq!(snapshot.output.messages[0].content, prefix);
        let live = stream.selected_live_output().unwrap();
        assert!(!live.truncated);
        assert_eq!(live.output.messages[0].content, full_text);
        assert_eq!(
            stream.subscribe_with_snapshot().1.messages[0].content,
            full_text
        );

        let stream = VisibleMessageStream::new();
        stream
            .retain_selected_output(&selected_owner(), selected_receipt())
            .unwrap();
        for index in 0..65 {
            stream.start(index.to_string(), Utc::now());
            stream.append("visible".into());
        }
        let snapshot = stream.selected_output_snapshot().unwrap();
        assert!(snapshot.truncated);
        assert_eq!(snapshot.output.messages.len(), 64);
        assert_eq!(snapshot.output.messages.last().unwrap().id, "63");
        assert_eq!(stream.subscribe_with_snapshot().1.messages.len(), 65);
    }

    #[test]
    fn selected_model_usage_requires_both_reported_components_from_every_call() {
        let complete = VisibleMessageStream::new();
        let incomplete = VisibleMessageStream::new();
        let usage = ModelTokenUsage {
            input_tokens: Some(12),
            output_tokens: Some(0),
            ..Default::default()
        };
        for stream in [&complete, &incomplete] {
            stream
                .retain_selected_output(&selected_owner(), selected_receipt())
                .unwrap();
            stream.record_selected_model_usage(Some(&usage));
            assert!(stream
                .selected_live_output()
                .unwrap()
                .provider_usage
                .is_none());
        }
        complete.record_selected_model_usage(Some(&usage));
        incomplete.record_selected_model_usage(Some(&ModelTokenUsage {
            input_tokens: Some(12),
            ..Default::default()
        }));
        for stream in [&complete, &incomplete] {
            stream.finalize_selected_output(&AgentStatus::Completed, false);
        }
        assert_eq!(
            complete.selected_live_output().unwrap().provider_usage,
            Some(TokenUsage {
                prompt_tokens: 24,
                completion_tokens: 0,
                total_tokens: 24
            })
        );
        assert!(incomplete
            .selected_live_output()
            .unwrap()
            .provider_usage
            .is_none());
    }

    #[test]
    fn selected_model_usage_details_require_each_call_to_report_the_component() {
        let stream = VisibleMessageStream::new();
        stream
            .retain_selected_output(&selected_owner(), selected_receipt())
            .unwrap();
        let usage = ModelTokenUsage {
            input_tokens: Some(12),
            output_tokens: Some(4),
            reasoning_tokens: Some(1),
            cache_read_input_tokens: Some(2),
            cache_write_input_tokens: Some(0),
            ..Default::default()
        };
        stream.record_selected_model_usage(Some(&usage));
        stream.record_selected_model_usage(Some(&ModelTokenUsage {
            cache_read_input_tokens: None,
            ..usage.clone()
        }));
        stream.record_selected_model_usage(Some(&usage));
        assert!(stream
            .selected_live_output()
            .unwrap()
            .provider_usage_details
            .is_none());
        stream.finalize_selected_output(&AgentStatus::Completed, false);
        assert_eq!(
            stream
                .selected_output_snapshot()
                .unwrap()
                .provider_usage_details,
            Some(SelectedRunUsageDetails {
                cache_read_input_tokens: None,
                cache_write_input_tokens: Some(0),
                reasoning_tokens: Some(3),
            })
        );
    }

    #[test]
    fn run_output_later_segments_do_not_restore_committed_text_to_ws() {
        let stream = VisibleMessageStream::new();
        stream
            .retain_selected_output(&selected_owner(), selected_receipt())
            .unwrap();
        stream.start("old".into(), Utc::now());
        stream.append("committed prefix".into());
        stream.history_committed();
        stream.start("next".into(), Utc::now());
        stream.append("new segment".into());
        let (_, legacy) = stream.subscribe_with_snapshot();
        assert_eq!(legacy.messages.len(), 1);
        assert_eq!(legacy.messages[0].id, "next");
        let output = stream.selected_output_snapshot().unwrap().output;
        assert_eq!(output.messages.len(), 2);
        assert!(!output.history_committed);
        stream.discard("next");
        let (_, legacy) = stream.subscribe_with_snapshot();
        assert!(legacy.messages.is_empty());
        assert_eq!(
            stream.selected_output_snapshot().unwrap().output.messages[0].content,
            "committed prefix"
        );
    }

    #[test]
    fn run_output_reused_id_and_legacy_delta_never_append_committed_bytes() {
        let stream = VisibleMessageStream::new();
        stream
            .retain_selected_output(&selected_owner(), selected_receipt())
            .unwrap();
        stream.start("same".into(), Utc::now());
        stream.append("old".into());
        stream.history_committed();
        stream.start("same".into(), Utc::now());
        stream.append("replacement".into());
        let snapshot = stream.selected_output_snapshot().unwrap().output;
        assert_eq!(snapshot.messages.len(), 1);
        assert_eq!(snapshot.messages[0].content, "replacement");
        stream.history_committed();
        stream.append("legacy new segment".into());
        let snapshot = stream.selected_output_snapshot().unwrap().output;
        assert_eq!(snapshot.messages.len(), 2);
        assert!(!snapshot.history_committed);
        stream.history_committed();
        stream.discard("same");
        assert!(
            !stream
                .selected_output_snapshot()
                .unwrap()
                .output
                .history_committed
        );
    }

    #[test]
    fn run_output_error_and_cancellation_keep_prefix_without_inventing_commit() {
        for reason in ["error", "cancelled"] {
            let stream = VisibleMessageStream::new();
            stream
                .retain_selected_output(&selected_owner(), selected_receipt())
                .unwrap();
            stream.append("partial visible output".into());
            stream.mark_terminal(reason);
            let snapshot = stream.selected_output_snapshot().unwrap().output;
            assert_eq!(snapshot.messages[0].content, "partial visible output");
            assert_eq!(snapshot.terminal.as_deref(), Some(reason));
            assert!(!snapshot.history_committed);
            stream.history_committed();
            let snapshot = stream.selected_output_snapshot().unwrap().output;
            assert_eq!(snapshot.messages[0].content, "partial visible output");
            assert!(snapshot.history_committed);
        }
    }
}

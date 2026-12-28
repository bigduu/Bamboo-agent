//! Explicit initialized-Actor append. No legacy save, authority repair or cache fallback.
use super::*;
use bamboo_domain::session::provider_transcript::{
    ProviderTranscriptItem, ProviderTranscriptItemKind, ProviderTranscriptOrigin,
    ProviderTranscriptState,
};
use bamboo_domain::{
    ActorActivationFence, ActorDirectoryEntry, ActorDirectoryError, ActorSession, Message,
};
use serde::de::{MapAccess, Visitor};
use serde_json::value::RawValue;
use std::collections::BTreeMap;

/// Complete durable prefixes, not a count or a caller-selected partial window.
#[derive(Debug, Clone)]
pub struct ActorTranscriptAppend {
    pub fence: ActorActivationFence,
    pub expected_created_at: DateTime<Utc>,
    pub expected_conversation_generation: bamboo_domain::ConversationGenerationObservation,
    pub expected_messages: Vec<Message>,
    pub expected_provider_transcript: ProviderTranscriptState,
    pub messages: Vec<Message>,
    pub native_groups: Vec<ActorTranscriptGroupAppend>,
}

/// Sequences, epochs and routes are assigned by the existing durable lane.
#[derive(Debug, Clone)]
pub struct ActorTranscriptGroupAppend {
    pub anchor_message_id: String,
    pub id_hint: Option<String>,
    pub items: Vec<ProviderTranscriptItem>,
}

#[derive(Debug, thiserror::Error)]
pub enum ActorTranscriptAppendError {
    #[error("Actor transcript authority rejected: {0}")]
    Authority(#[from] ActorDirectoryError),
    #[error("Actor transcript source is missing, invalid or inconsistent")]
    InvalidSource,
    #[error("Actor transcript prefix changed; reload the durable snapshot")]
    PrefixConflict,
    #[error("Actor conversation generation changed; reload the complete canonical Session")]
    ConversationChanged,
    #[error("Actor transcript append payload is unsupported or has colliding identities")]
    UnsupportedPayload,
    #[error("Actor transcript native counter cannot advance")]
    CounterOverflow,
    #[error("Actor transcript was not replaced: {0}")]
    BeforePublication(#[from] io::Error),
    #[error("Actor transcript outcome is unconfirmed; reload before retrying: {0}")]
    OutcomeUnconfirmed(io::Error),
}
type Result<T> = std::result::Result<T, ActorTranscriptAppendError>;

// Standard serde decoding retains borrowed input spans and rejects duplicate
// object keys instead of letting a Value/Map silently keep the last identity.
pub(super) struct Object<'a>(pub(super) BTreeMap<String, &'a RawValue>);
impl<'de> Deserialize<'de> for Object<'de> {
    fn deserialize<D: serde::Deserializer<'de>>(decoder: D) -> std::result::Result<Self, D::Error> {
        struct ObjectVisitor;
        impl<'de> Visitor<'de> for ObjectVisitor {
            type Value = Object<'de>;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("an object with unique keys")
            }
            fn visit_map<M: MapAccess<'de>>(
                self,
                mut map: M,
            ) -> std::result::Result<Self::Value, M::Error> {
                let mut fields = BTreeMap::new();
                while let Some((key, value)) = map.next_entry::<String, &'de RawValue>()? {
                    if fields.insert(key, value).is_some() {
                        return Err(serde::de::Error::custom("duplicate object key"));
                    }
                }
                Ok(Object(fields))
            }
        }
        decoder.deserialize_map(ObjectVisitor)
    }
}
pub(super) fn decode<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T> {
    // Match the strict Session loader even for unknown fields that serde
    // otherwise skips without checking the UTF-8 inside their string values.
    let text = std::str::from_utf8(bytes).map_err(|_| ActorTranscriptAppendError::InvalidSource)?;
    serde_json::from_str(text).map_err(|_| ActorTranscriptAppendError::InvalidSource)
}
pub(super) fn object(raw: &str) -> Result<Object<'_>> {
    serde_json::from_str(raw).map_err(|_| ActorTranscriptAppendError::InvalidSource)
}
pub(super) fn encoded<T: Serialize>(value: &T) -> Result<String> {
    serde_json::to_string(value).map_err(|_| ActorTranscriptAppendError::UnsupportedPayload)
}
pub(super) fn regular_bytes(path: &Path) -> Result<Vec<u8>> {
    if !std::fs::symlink_metadata(path)?.file_type().is_file() {
        return Err(ActorTranscriptAppendError::InvalidSource);
    }
    let bytes = std::fs::read(path)?;
    if path.file_name().is_some_and(|name| name == "session.json") {
        return Ok(super::history_log::hydrate(
            path,
            super::cold_main::decode(bytes)?,
            usize::MAX,
        )?);
    }
    if super::joint_runtime::is_side(path) {
        return Ok(super::joint_runtime::resolve(path, bytes)?);
    }
    Ok(bytes)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Marker {
    schema_version: u32,
    actor_id: String,
    session_created_at: DateTime<Utc>,
}
pub(super) struct Source {
    pub(super) raw: String,
    pub(super) side_bytes: Vec<u8>,
    pub(super) record_bytes: Vec<u8>,
    pub(super) marker_bytes: Vec<u8>,
    pub(super) proof_bytes: Option<Vec<u8>>,
    pub(super) presentation_bytes: Option<Vec<u8>>,
    pub(super) main: Session,
    pub(super) side: Session,
    pub(super) entry: ActorDirectoryEntry,
}

/// Byte comparisons from a single pair of validated snapshots.
#[derive(Default, PartialEq)]
pub(super) struct SourceChanges {
    pub(super) main: bool,
    pub(super) runtime: bool,
    pub(super) actor: bool,
    pub(super) marker: bool,
    pub(super) proof: bool,
    pub(super) presentation: bool,
}

impl Source {
    // Pure initialized reader: no ensure/inspect/validate_fence transaction.
    pub(super) fn read(directory: &Path, id: &str, kind: SessionKind, root: &str) -> Result<Self> {
        Self::read_checked(directory, id, kind, root, |_, _| Ok(()))
    }
    // Opt-in preflight sees the exact buffers subsequently decoded below.
    pub(super) fn read_checked(
        directory: &Path,
        id: &str,
        kind: SessionKind,
        root: &str,
        preflight: impl FnOnce(&str, &[u8]) -> Result<()>,
    ) -> Result<Self> {
        let raw = String::from_utf8(regular_bytes(&directory.join("session.json"))?)
            .map_err(|_| ActorTranscriptAppendError::InvalidSource)?;
        let side_bytes = regular_bytes(&directory.join(RUNTIME_SIDECAR_FILE))?;
        let record_bytes = regular_bytes(&directory.join("actor-authority.json"))?;
        let marker_bytes = regular_bytes(&directory.join("actor-authority.initialized.json"))?;
        preflight(&raw, &side_bytes)?;
        compact_main::validate_full_main(raw.as_bytes())
            .map_err(|_| ActorTranscriptAppendError::InvalidSource)?;
        let mut main: Session = decode(raw.as_bytes())?;
        let mut side: Session = decode(&side_bytes)?;
        supervisor::validate_overlay(&main, Some(&side))?;
        main.check_conversation_generation(&side)
            .map_err(|_| ActorTranscriptAppendError::InvalidSource)?;
        object(&raw)?;
        object(
            std::str::from_utf8(&side_bytes)
                .map_err(|_| ActorTranscriptAppendError::InvalidSource)?,
        )?;
        // Only a Root at its canonical own path can use the legacy empty root id.
        for session in [&mut main, &mut side] {
            if kind == SessionKind::Root && session.root_session_id.is_empty() {
                session.root_session_id = id.into();
            }
            if session.id != id
                || session.kind != kind
                || session.root_session_id != root
                || !session.authority_identity.is_ordinary()
            {
                return Err(ActorTranscriptAppendError::InvalidSource);
            }
        }
        if main.created_at != side.created_at
            || main.parent_session_id != side.parent_session_id
            || main.spawn_depth != side.spawn_depth
            || main.authority_identity != side.authority_identity
        {
            return Err(ActorTranscriptAppendError::InvalidSource);
        }
        let entry: ActorDirectoryEntry = decode(&record_bytes)?;
        let marker: Marker = decode(&marker_bytes)?;
        entry.validate()?;
        let presentation_bytes = session_metadata::read_bytes(directory)?;
        if let Some(bytes) = &presentation_bytes {
            let presentation: session_metadata::Presentation = decode(bytes)?;
            presentation
                .apply(&mut side)
                .map_err(|_| ActorTranscriptAppendError::InvalidSource)?;
        }
        let session = overlay_runtime_sidecar(main.clone(), Some(side.clone()));
        let identity = ActorSession::from_session(&session)?;
        if !entry.actor.matches_session(&main)
            || !entry.actor.matches_session(&side)
            || marker.schema_version != bamboo_domain::ACTOR_DIRECTORY_SCHEMA_VERSION
            || marker.actor_id != id
            || marker.session_created_at != main.created_at
            || entry.actor.project_id != identity.project_id
            || identity.observed_metadata_version < entry.actor.observed_metadata_version
            || identity.observed_metadata_version - entry.actor.observed_metadata_version >= 2
        {
            return Err(ActorTranscriptAppendError::InvalidSource);
        }
        let proof_bytes = if kind == SessionKind::Root {
            Some(regular_bytes(
                &directory.join(root_context::ROOT_TOOL_AUTHORITY_PROOF_FILE),
            )?)
        } else {
            None
        };
        Ok(Self {
            raw,
            side_bytes,
            record_bytes,
            marker_bytes,
            proof_bytes,
            presentation_bytes,
            main,
            side,
            entry,
        })
    }
    pub(super) fn unchanged(&self, other: &Self) -> bool {
        self.changes(other) == SourceChanges::default()
    }

    pub(super) fn changes(&self, other: &Self) -> SourceChanges {
        SourceChanges {
            main: self.raw != other.raw,
            runtime: self.side_bytes != other.side_bytes,
            actor: self.record_bytes != other.record_bytes,
            marker: self.marker_bytes != other.marker_bytes,
            proof: self.proof_bytes != other.proof_bytes,
            presentation: self.presentation_bytes != other.presentation_bytes,
        }
    }

    pub(super) fn readback(&self, directory: &Path, main: Session) -> Result<Session> {
        if regular_bytes(&directory.join(RUNTIME_SIDECAR_FILE))? != self.side_bytes
            || session_metadata::read_bytes(directory)? != self.presentation_bytes
        {
            return Err(ActorTranscriptAppendError::InvalidSource);
        }
        Ok(overlay_runtime_sidecar(main, Some(self.side.clone())))
    }

    pub(super) fn require_conversation_generation(
        &self,
        expected: &bamboo_domain::ConversationGenerationObservation,
    ) -> Result<()> {
        expected
            .check_canonical(&self.main)
            .map_err(|_| ActorTranscriptAppendError::ConversationChanged)
    }
}

// v1 client-tool extension: exactly one read-only Glob pair and a final reply.
// Tool availability/permission is independently established by the Host caller.
fn validate_glob_suffix(messages: &[Message], main: &Session) -> Result<()> {
    let [call, result, final_reply] = messages else {
        return Err(ActorTranscriptAppendError::UnsupportedPayload);
    };
    let Some(calls) = &call.tool_calls else {
        return Err(ActorTranscriptAppendError::UnsupportedPayload);
    };
    let [tool] = calls.as_slice() else {
        return Err(ActorTranscriptAppendError::UnsupportedPayload);
    };
    if encoded(&messages)?.len() > 64 * 1024
        || call.role != Role::Assistant
        || call.phase != Some(bamboo_domain::MessagePhase::Commentary)
        || call.tool_call_id.is_some()
        || call.tool_success.is_some()
        || tool.id.trim().is_empty()
        || tool.tool_type != "function"
        || tool.function.name != "Glob"
        || serde_json::from_str::<serde_json::Value>(&tool.function.arguments)
            .map_or(true, |args| !args.is_object())
        || main.messages.iter().any(|m| {
            m.tool_call_id.as_deref() == Some(tool.id.as_str())
                || m.tool_calls
                    .as_ref()
                    .is_some_and(|calls| calls.iter().any(|c| c.id == tool.id))
        })
        || result.role != Role::Tool
        || result.phase.is_some()
        || result.tool_calls.is_some()
        || result.tool_call_id.as_deref() != Some(tool.id.as_str())
        || result.tool_success != Some(true)
        || final_reply.role != Role::Assistant
        || final_reply.phase != Some(bamboo_domain::MessagePhase::FinalAnswer)
        || final_reply.tool_calls.is_some()
        || final_reply.tool_call_id.is_some()
        || final_reply.tool_success.is_some()
        || final_reply.content.trim().is_empty()
    {
        return Err(ActorTranscriptAppendError::UnsupportedPayload);
    }
    Ok(())
}

// The normal tool dispatcher adds these five lifecycle observations to its
// actual Glob result. They do not grant authority or permit other metadata.
fn glob_lifecycle_metadata(value: &serde_json::Value) -> bool {
    value.as_object().is_some_and(|fields| {
        fields.len() == 5
            && value["elapsed_ms"].as_u64().is_some()
            && value["is_mutating"] == false
            && value["auto_approved"] == true
            && value["tool_name"] == "Glob"
            && value["success"] == true
    })
}

fn validate_suffix(request: &ActorTranscriptAppend, main: &Session) -> Result<Session> {
    if encoded(&request.expected_messages)? != encoded(&main.messages)?
        || request.expected_provider_transcript != main.provider_transcript
    {
        return Err(ActorTranscriptAppendError::PrefixConflict);
    }
    let mut ids = HashSet::new();
    for message in &main.messages {
        if message.id.trim().is_empty() || !ids.insert(message.id.as_str()) {
            return Err(ActorTranscriptAppendError::InvalidSource);
        }
    }
    if request.messages.is_empty() {
        return Err(ActorTranscriptAppendError::UnsupportedPayload);
    }
    let typed = request
        .messages
        .iter()
        .any(|m| m.tool_calls.is_some() || m.role == Role::Tool);
    if typed {
        if !request.native_groups.is_empty() {
            return Err(ActorTranscriptAppendError::UnsupportedPayload);
        }
        validate_glob_suffix(&request.messages, main)?;
    }
    for (index, m) in request.messages.iter().enumerate() {
        if m.id.trim().is_empty()
            || !ids.insert(m.id.as_str())
            || (!typed
                && (m.role != Role::Assistant
                    || m.tool_calls.is_some()
                    || m.tool_call_id.is_some()
                    || m.tool_success.is_some()))
            || m.reasoning.is_some()
            || m.reasoning_signature.is_some()
            || m.content_parts.is_some()
            || m.image_ocr.is_some()
            || m.metadata.as_ref().is_some_and(|metadata| {
                !typed
                    || !(m.role == Role::Tool && glob_lifecycle_metadata(metadata)
                        || index + 1 == request.messages.len()
                            && m.has_only_final_reply_turn_stats())
            })
            || m.compressed
            || m.compressed_by_event_id.is_some()
            || m.never_compress
            || m.compression_level != 0
        {
            return Err(ActorTranscriptAppendError::UnsupportedPayload);
        }
    }
    let mut candidate = main.clone();
    candidate.messages.extend(request.messages.clone());
    for group in &request.native_groups {
        if !request
            .messages
            .iter()
            .any(|m| m.id == group.anchor_message_id)
            || group.items.iter().any(|item| {
                item.origin() != ProviderTranscriptOrigin::Provider
                    || !matches!(
                        item.kind(),
                        ProviderTranscriptItemKind::OpenAiMessage
                            | ProviderTranscriptItemKind::OpenAiToolSearchCall
                            | ProviderTranscriptItemKind::OpenAiToolSearchOutput
                            | ProviderTranscriptItemKind::AnthropicText
                            | ProviderTranscriptItemKind::AnthropicServerToolUse
                            | ProviderTranscriptItemKind::AnthropicToolSearchToolResult
                    )
                    || (matches!(
                        item.kind(),
                        ProviderTranscriptItemKind::OpenAiToolSearchCall
                            | ProviderTranscriptItemKind::OpenAiToolSearchOutput
                    ) && item
                        .payload()
                        .get("execution")
                        .and_then(serde_json::Value::as_str)
                        != Some("server"))
            })
        {
            return Err(ActorTranscriptAppendError::UnsupportedPayload);
        }
        // Derive the legacy unbound sentinel through the existing pure Domain
        // primitive, rather than duplicating its private hash format.
        let mut unbound = ProviderTranscriptState::default();
        unbound
            .append_group(&group.anchor_message_id, None, group.items.clone())
            .map_err(|_| ActorTranscriptAppendError::UnsupportedPayload)?;
        let state = &candidate.provider_transcript;
        if state.active_family().is_none()
            || state.active_protocol().is_none()
            || state.active_provider_boundary_sha256().is_none()
            || state.active_provider_boundary_sha256() == unbound.active_provider_boundary_sha256()
        {
            return Err(ActorTranscriptAppendError::UnsupportedPayload);
        }
        let next_revision = state
            .state_revision()
            .checked_add(1)
            .ok_or(ActorTranscriptAppendError::CounterOverflow)?;
        let wire: serde_json::Value = decode(encoded(state)?.as_bytes())?;
        let next_sequence = wire["next_sequence"]
            .as_u64()
            .and_then(|n| n.checked_add(1))
            .ok_or(ActorTranscriptAppendError::CounterOverflow)?;
        let before = state.groups().len();
        candidate
            .append_provider_transcript_group(
                &group.anchor_message_id,
                group.id_hint.as_deref(),
                group.items.clone(),
            )
            .map_err(|_| ActorTranscriptAppendError::UnsupportedPayload)?;
        if candidate.provider_transcript.state_revision() != next_revision
            || candidate.provider_transcript.groups().len() != before + 1
            || serde_json::to_value(&candidate.provider_transcript)
                .map_err(|_| ActorTranscriptAppendError::InvalidSource)?["next_sequence"]
                != next_sequence
        {
            return Err(ActorTranscriptAppendError::UnsupportedPayload);
        }
    }
    // Existing strict Deserialize enforces epochs, sequences and all item/group validators.
    let _: ProviderTranscriptState = decode(encoded(&candidate.provider_transcript)?.as_bytes())?;
    Ok(candidate)
}

pub(super) fn appended_array<T: Serialize>(raw: &str, suffix: &[T]) -> Result<String> {
    let entries: Vec<&RawValue> = decode(raw.as_bytes())?;
    let mut result = raw[..raw.len() - 1].to_string(); // RawValue is exactly the JSON array span.
    for (index, item) in suffix.iter().enumerate() {
        if !entries.is_empty() || index != 0 {
            result.push(',');
        }
        result.push_str(&encoded(item)?);
    }
    result.push(']');
    Ok(result)
}
pub(super) fn splice(raw: &str, mut replacements: Vec<(&RawValue, String)>) -> Result<String> {
    replacements.sort_by_key(|(span, _)| std::cmp::Reverse(span.get().as_ptr() as usize));
    let mut output = raw.to_string();
    for (span, replacement) in replacements {
        let offset = (span.get().as_ptr() as usize)
            .checked_sub(raw.as_ptr() as usize)
            .ok_or(ActorTranscriptAppendError::InvalidSource)?;
        let end = offset
            .checked_add(span.get().len())
            .filter(|end| *end <= raw.len())
            .ok_or(ActorTranscriptAppendError::InvalidSource)?;
        output.replace_range(offset..end, &replacement);
    }
    Ok(output)
}

fn patched_native(
    raw: &str,
    previous: &ProviderTranscriptState,
    candidate: &ProviderTranscriptState,
    appended: usize,
) -> Result<String> {
    let old_fields = object(raw)?.0;
    let candidate_json = encoded(candidate)?;
    let new_fields = object(&candidate_json)?.0;
    let all_groups = candidate.groups();
    let suffix = &all_groups[all_groups.len() - appended..];
    let mut replacements = Vec::new();
    let mut additions = String::new();
    for name in ["state_revision", "next_sequence"] {
        let old = *old_fields
            .get(name)
            .ok_or(ActorTranscriptAppendError::InvalidSource)?;
        replacements.push((old, new_fields[name].get().to_string()));
    }
    if let Some(groups) = old_fields.get("groups") {
        let old_groups: Vec<&RawValue> = decode(groups.get().as_bytes())?;
        if old_groups.len() != previous.groups().len() {
            return Err(ActorTranscriptAppendError::InvalidSource);
        }
        for group in &old_groups {
            object(group.get())?;
        }
        replacements.push((*groups, appended_array(groups.get(), suffix)?));
    } else {
        additions.push_str(&format!(",\"groups\":{}", encoded(&suffix)?));
    }
    let mut output = splice(raw, replacements)?;
    output.insert_str(output.len() - 1, &additions);
    let _: ProviderTranscriptState = decode(output.as_bytes())?;
    Ok(output)
}

// Count compact bytes of already validated JSON while preserving lexical
// numbers, escapes and unknown fields in the stored representation.
fn compact_json_len(raw: &str) -> usize {
    let mut bytes = 0;
    let mut quoted = false;
    let mut escaped = false;
    for byte in raw.bytes() {
        if escaped {
            escaped = false;
        } else if byte == b'"' {
            quoted = !quoted;
        } else if quoted && byte == b'\\' {
            escaped = true;
        } else if !quoted && byte.is_ascii_whitespace() {
            continue;
        }
        bytes += 1;
    }
    bytes
}

fn retain_native_history(
    raw: &mut String,
    state: &mut ProviderTranscriptState,
    retention: ProviderTranscriptRetention,
) -> Result<ProviderTranscriptRetentionOutcome> {
    let fields = object(raw)?.0;
    let groups = *fields
        .get("groups")
        .ok_or(ActorTranscriptAppendError::InvalidSource)?;
    let raw_groups: Vec<&RawValue> = decode(groups.get().as_bytes())?;
    let sizes = raw_groups
        .iter()
        .map(|group| compact_json_len(group.get()))
        .collect::<Vec<_>>();
    let epochs = state
        .groups()
        .iter()
        .map(|group| group.epoch())
        .collect::<Vec<_>>();
    let watermark = fields.get("minimum_retained_epoch").copied();
    let outcome = state
        .retain_history_with_compact_sizes(
            retention,
            compact_json_len(raw),
            &sizes,
            watermark.is_some(),
        )
        .map_err(io::Error::from)?;
    if outcome.pruned_epochs == 0 {
        return Ok(outcome);
    }

    let floor = state.minimum_retained_epoch();
    let kept = raw_groups
        .into_iter()
        .zip(epochs)
        .filter(|(_, epoch)| *epoch >= floor)
        .map(|(group, _)| group.get())
        .collect::<Vec<_>>()
        .join(",");
    let revision = *fields
        .get("state_revision")
        .ok_or(ActorTranscriptAppendError::InvalidSource)?;
    let mut replacements = vec![
        (groups, format!("[{kept}]")),
        (revision, state.state_revision().to_string()),
    ];
    if let Some(watermark) = watermark {
        replacements.push((watermark, floor.to_string()));
    }
    let mut output = splice(raw, replacements)?;
    if watermark.is_none() {
        output.insert_str(
            output.len() - 1,
            &format!(",\"minimum_retained_epoch\":{floor}"),
        );
    }
    *raw = output;
    Ok(outcome)
}

fn patched_main(
    raw: &str,
    request: &ActorTranscriptAppend,
    candidate: &mut Session,
    policy: Option<ProviderTranscriptRetention>,
) -> Result<(String, ProviderTranscriptRetentionOutcome)> {
    let fields = object(raw)?.0;
    let messages = *fields
        .get("messages")
        .ok_or(ActorTranscriptAppendError::InvalidSource)?;
    let entries: Vec<&RawValue> = decode(messages.get().as_bytes())?;
    for entry in entries {
        let message = object(entry.get())?.0;
        if !message.contains_key("id") || !message.contains_key("created_at") {
            return Err(ActorTranscriptAppendError::InvalidSource);
        }
    }
    let mut replacements = vec![(messages, appended_array(messages.get(), &request.messages)?)];
    let mut retention = ProviderTranscriptRetentionOutcome::default();
    if !request.native_groups.is_empty() {
        let native = *fields
            .get("provider_transcript")
            .ok_or(ActorTranscriptAppendError::InvalidSource)?;
        let mut raw_native = patched_native(
            native.get(),
            &request.expected_provider_transcript,
            &candidate.provider_transcript,
            request.native_groups.len(),
        )?;
        if let Some(policy) = policy {
            retention =
                retain_native_history(&mut raw_native, &mut candidate.provider_transcript, policy)?;
        }
        replacements.push((native, raw_native));
    }
    let output = splice(raw, replacements)?;
    compact_main::validate_full_main(output.as_bytes())
        .map_err(|_| ActorTranscriptAppendError::InvalidSource)?;
    let committed: Session = decode(output.as_bytes())?;
    if encoded(&committed.messages)? != encoded(&candidate.messages)?
        || committed.provider_transcript != candidate.provider_transcript
    {
        return Err(ActorTranscriptAppendError::InvalidSource);
    }
    Ok((output, retention))
}

pub(super) struct CheckpointRead {
    pub(super) guards: Arc<DefaultWriterGuards>,
    pub(super) directory: PathBuf,
    pub(super) kind: SessionKind,
    pub(super) root: String,
    pub(super) source: Source,
    pub(super) ancestors: actor_checkpoint_lineage::Witness,
}

impl SessionStoreV2 {
    // Keep the writer guards across the blocking read and return them to the
    // writer. IO and directory errors must retain the caller's error variants.
    pub(super) async fn read_checkpoint<E>(
        &self,
        id: &str,
        preflight: fn(&str, &[u8]) -> Result<()>,
        check_generation: impl FnOnce(&Source) -> std::result::Result<(), E>,
        check_identity: impl FnOnce(&Source) -> std::result::Result<(), E>,
    ) -> std::result::Result<CheckpointRead, E>
    where
        E: From<io::Error> + From<ActorDirectoryError> + From<ActorTranscriptAppendError>,
    {
        let lifecycle = self.lock_session_lifecycle_shared().await?;
        let task = self.lock_runtime_task_sidecar_shared().await?;
        let writer = self.acquire_session_maintenance_lock(id).await?;
        let guards = DefaultWriterGuards::shared(lifecycle, task, writer);
        let (rel, _) = self.actor_authority_location(id).await?;
        let directory = self.abs_path_from_rel(&rel);
        let (kind, root) = Self::copy_source_identity_from_rel(id, &rel)?;
        let home = self.sessions_dir.clone();
        let read_id = id.to_owned();
        let (directory, root, source, ancestors) = Self::default_writer_job(&guards, move || {
            Ok((|| -> Result<_> {
                let source = Source::read_checked(&directory, &read_id, kind, &root, preflight)?;
                let ancestors = actor_checkpoint_lineage::capture(&home, &source.entry.actor)?;
                Ok((directory, root, source, ancestors))
            })())
        })
        .await??;
        check_generation(&source)?;
        let lineage = self.validate_actor_lineage(&source.entry.actor).await?;
        actor_checkpoint_lineage::validate_recorded_observations(
            &source.entry.actor.ancestor_observations,
            &lineage,
        )?;
        check_identity(&source)?;
        if !self.session_lifetime_is_live(&source.main).await? {
            return Err(ActorDirectoryError::InvalidIdentity.into());
        }
        self.validate_root_tool_authority_overlay(id, &source.main, Some(&source.side))
            .await?;
        Ok(CheckpointRead {
            guards,
            directory,
            kind,
            root,
            source,
            ancestors,
        })
    }

    /// V2-only, caller opt-in append. Rejection never initializes or repairs
    /// authority. Success confirms the physical main replacement and readback.
    /// An unconfirmed outcome must be reloaded, never automatically replayed.
    pub async fn append_actor_transcript(&self, request: ActorTranscriptAppend) -> Result<Session> {
        let CheckpointRead {
            guards,
            directory,
            kind,
            root,
            source,
            ancestors,
        } = self
            .read_checkpoint::<ActorTranscriptAppendError>(
                &request.fence.actor_id,
                |_, _| Ok(()),
                |source| {
                    source
                        .require_conversation_generation(&request.expected_conversation_generation)
                },
                |source| {
                    if source.main.created_at != request.expected_created_at {
                        return Err(ActorDirectoryError::InvalidIdentity.into());
                    }
                    Ok(())
                },
            )
            .await?;
        let home = self.sessions_dir.clone();
        let id = request.fence.actor_id.clone();
        actor_directory::current_live(&source.entry, &request.fence, Utc::now())?;
        let mut candidate = validate_suffix(&request, &source.main)?;
        let (output, retention) = patched_main(
            &source.raw,
            &request,
            &mut candidate,
            self.provider_transcript_retention,
        )?;
        #[cfg(test)]
        let hook = self.transcript_write_hook.lock().unwrap().clone();
        let committed = Self::default_writer_job(&guards, move || {
            let initial = (|| -> Result<()> {
                let initial = Source::read(&directory, &id, kind, &root)?;
                if !source.unchanged(&initial) {
                    return Err(ActorTranscriptAppendError::InvalidSource);
                }
                if !ancestors.matches_current(&home, &initial.entry.actor)? {
                    // No publication occurred. A caller may retry the same
                    // fenced prefix; every identity/lineage check runs again.
                    return Err(ActorTranscriptAppendError::PrefixConflict);
                }
                actor_directory::current_live(&initial.entry, &request.fence, Utc::now())?;
                Ok(())
            })();
            if let Err(error) = initial {
                return Ok(Err(error));
            }
            let mut replaced = false;
            let mut rejection = None;
            let path = directory.join("session.json");
            let write = durable_atomic_write_blocking(&path, output.as_bytes(), |phase| {
                // Set before faults: after rename, failure is always ambiguous.
                if phase == DurableWritePhase::AfterReplace {
                    replaced = true;
                }
                #[cfg(test)]
                if let Some(hook) = &hook {
                    hook.visit(phase)?;
                }
                if phase == DurableWritePhase::BeforeReplace {
                    let check = (|| {
                        let current = Source::read(&directory, &id, kind, &root)?;
                        if !source.unchanged(&current) {
                            return Err(ActorTranscriptAppendError::InvalidSource);
                        }
                        if !ancestors.matches_current(&home, &current.entry.actor)? {
                            return Err(ActorTranscriptAppendError::PrefixConflict);
                        }
                        // This fresh host clock is deliberately AFTER the publication barrier.
                        actor_directory::current_live(&current.entry, &request.fence, Utc::now())?;
                        Ok(())
                    })();
                    if let Err(error) = check {
                        rejection = Some(error);
                        return Err(io::Error::other(
                            "Actor transcript final authority rejected",
                        ));
                    }
                }
                Ok(())
            });
            if let Err(error) = write {
                return Ok(Err(if replaced {
                    ActorTranscriptAppendError::OutcomeUnconfirmed(error)
                } else {
                    rejection.unwrap_or(ActorTranscriptAppendError::BeforePublication(error))
                }));
            }
            let readback = (|| {
                #[cfg(test)]
                if let Some(hook) = &hook {
                    hook.before_readback(&path)?;
                }
                let actual = regular_bytes(&path)?;
                if actual != output.as_bytes() {
                    return Err(ActorTranscriptAppendError::InvalidSource);
                }
                compact_main::validate_full_main(&actual)
                    .map_err(|_| ActorTranscriptAppendError::InvalidSource)?;
                source.readback(&directory, decode(&actual)?)
            })();
            Ok(readback.map_err(|_| {
                ActorTranscriptAppendError::OutcomeUnconfirmed(io::Error::other(
                    "committed transcript readback unavailable",
                ))
            }))
        })
        .await
        .map_err(ActorTranscriptAppendError::OutcomeUnconfirmed)??;
        self.persistence_metrics
            .record_provider_transcript_retention(retention);
        Ok(committed)
    }
}

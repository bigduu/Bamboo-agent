//! Describe the dispatched engine head without serializing transcript or IDs.

use super::{CacheTtl, LLMRequestOptions, PromptIR, SegmentRole, ToolSchema};
use bamboo_domain::prompt_frame::{
    FrameFingerprint, FramePolicy, FrameSection, PromptFrame, PROMPT_FRAME_VERSION,
};
use sha2::{Digest, Sha256};

fn fingerprint(section: FrameSection, bytes: &[u8]) -> FrameFingerprint {
    FrameFingerprint {
        section,
        bytes: bytes.len(),
        sha256: hex::encode(Sha256::digest(bytes)),
    }
}

/// A diagnostic serialization failure must never discard the usage row.
pub(super) fn capture(
    ir: &PromptIR,
    schemas: &[ToolSchema],
    options: &LLMRequestOptions,
    session_birth_us: i64,
) -> Option<PromptFrame> {
    let mut sections = vec![fingerprint(
        FrameSection::Tools,
        &serde_json::to_vec(schemas).ok()?,
    )];
    if ir.system_blocks.is_empty() {
        // Without a guide the planner only carries the joined system field.
        sections.push(fingerprint(FrameSection::System, ir.system_text.as_bytes()));
    } else {
        for block in &ir.system_blocks {
            let label = match block.id.as_str() {
                "base" => FrameSection::Base,
                "core_directives" => FrameSection::CoreDirectives,
                "paced_loop" => FrameSection::PacedLoop,
                _ => FrameSection::System,
            };
            sections.push(fingerprint(label, block.text.as_bytes()));
        }
    }
    for message in ir.run(SegmentRole::StablePrefix) {
        // Synthetic IDs and timestamps are regenerated on each projection.
        let bytes = serde_json::to_vec(&(&message.role, &message.content)).ok()?;
        sections.push(fingerprint(FrameSection::StableMessage, &bytes));
    }
    Some(PromptFrame {
        schema_version: PROMPT_FRAME_VERSION,
        session_birth_us,
        sections,
        policy: FramePolicy {
            reasoning_effort: options.reasoning_effort,
            continuation: ir.continuation.is_some(),
            parallel_tool_calls: options.parallel_tool_calls,
            required_tool_sha256: options
                .required_tool
                .as_ref()
                .map(|name| hex::encode(Sha256::digest(name.as_bytes()))),
            cache_tools: ir.cache.cache_tools,
            cache_system: ir.cache.cache_system,
            extended_ttl: ir.cache.ttl == CacheTtl::Extended,
            stable_breakpoints: ir.cache.breakpoint_message_ids.len(),
        },
    })
}

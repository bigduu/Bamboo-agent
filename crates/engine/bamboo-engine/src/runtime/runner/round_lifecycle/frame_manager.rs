//! One compiled prompt head per agent execution. Dynamic context and tool
//! permissions never enter the cached object. An exact input change replaces it.

use std::sync::{Arc, Mutex};

use crate::project_context::{ProjectContextResolver, SessionProjectIdentity};
use bamboo_agent_core::{
    ContextBlock, ContextBlockPriority, ContextBlockStability, ContextBlockType, Message, Session,
};
use bamboo_domain::{prompt_frame::PromptFrame, PromptBlock, SessionKind};
use bamboo_llm::{CacheTtl, PromptCachePlan};
use sha2::{Digest, Sha256};

use crate::runtime::runner::prompt_context::append_core_agent_directives;
use crate::runtime::runner::session_setup::prompt_setup::StablePromptFrame;

// Bound the source size as well as the number of retained entries. Larger
// heads still render in full and take the uncached path.
const MAX_SOURCE_BYTES: usize = 256 * 1024;

pub(crate) struct FrameManager {
    head: Mutex<Option<Arc<CompiledHead>>>,
    pub(super) project_affinity: bool,
}

impl Default for FrameManager {
    fn default() -> Self {
        Self {
            head: Mutex::default(),
            project_affinity: std::env::var_os("BAMBOO_PROJECT_FRAME_AFFINITY").as_deref()
                == Some(std::ffi::OsStr::new("1")),
        }
    }
}

pub(super) struct CompiledHead {
    key: [u8; 32],
    pub system_text: String,
    pub blocks: Vec<PromptBlock>,
    pub guide: Option<Message>,
}

impl FrameManager {
    /// Only the opaque hint crosses sessions. The provider adapter retains
    /// its own capability gate. No session history or KV state is transferred.
    pub(super) fn project_key(
        &self,
        session: &Session,
        home: Option<&std::path::Path>,
        route: (Option<&str>, Option<&str>, &str),
        frame: &PromptFrame,
    ) -> Option<String> {
        let (Some(provider), Some("openai"), model) = route else {
            return None;
        };
        if !self.project_affinity
            || provider.trim().is_empty()
            || model.trim().is_empty()
            || session.kind != SessionKind::Root
            || !session.authority_identity.is_ordinary()
            || session.parent_session_id.is_some()
            || session.spawn_depth != 0
            || session.supervisor_incarnation_id().is_some()
            || frame.policy.continuation
        {
            return None;
        }
        let SessionProjectIdentity::Assigned(project) =
            ProjectContextResolver::session_project_identity(session)
        else {
            return None;
        };
        // Process-local host scope, never the home path or a workspace name.
        let host = bamboo_infrastructure::telemetry::local::scope_for_path(home?);
        let key = serde_json::to_vec(&(
            "bamboo/openai/project-frame/v1",
            host,
            project.as_str(),
            provider,
            model,
            frame.schema_version,
            &frame.sections,
            &frame.policy,
        ))
        .ok()?;
        Some(hex::encode(Sha256::digest(key)))
    }

    pub(super) fn resolve(
        &self,
        session: &Session,
        model: &str,
        provider: Option<&str>,
        frame: &StablePromptFrame,
    ) -> Arc<CompiledHead> {
        let mut hash = Sha256::new();
        hash.update(b"bamboo/compiled-head/v1");
        hash.update(session.created_at.timestamp_micros().to_be_bytes());
        for part in [
            session.id.as_str(),
            model,
            provider.unwrap_or_default(),
            &frame.base,
            &frame.core_directives,
            &frame.tool_guide,
        ] {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part.as_bytes());
        }
        let key = hash.finalize().into();
        let mut slot = self.head.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(head) = slot.as_ref().filter(|head| head.key == key) {
            return head.clone();
        }
        let head = Arc::new(CompiledHead::compile(key, frame));
        let bytes = frame.base.len() + frame.core_directives.len() + frame.tool_guide.len();
        *slot = (bytes <= MAX_SOURCE_BYTES).then(|| head.clone());
        head
    }
}

impl CompiledHead {
    fn compile(key: [u8; 32], frame: &StablePromptFrame) -> Self {
        let mut blocks = [
            ("base", ContextBlockType::Base, frame.base.clone()),
            (
                "core_directives",
                ContextBlockType::CoreDirectives,
                append_core_agent_directives("", &frame.core_directives),
            ),
        ]
        .into_iter()
        .filter(|(_, _, text)| !text.trim().is_empty())
        .map(|(name, kind, text)| {
            PromptBlock::new(name, kind, text).with_stability(ContextBlockStability::Stable)
        })
        .collect::<Vec<_>>();
        let system_text = blocks
            .iter()
            .map(|block| block.text.as_str())
            .collect::<Vec<_>>()
            .join("\n\n");
        let guide = (!frame.tool_guide.trim().is_empty()).then(|| {
            ContextBlock::new(
                ContextBlockType::ToolGuide,
                ContextBlockPriority::High,
                ContextBlockStability::SessionStable,
                "Tool & Connected-Server Guide",
                frame.tool_guide.as_str(),
            )
            .render_runtime_context_message()
        });
        // Preserve the legacy single string carrier when there is no guide.
        if guide.is_none() {
            blocks.clear();
        } else if let Some(last) = blocks.last_mut() {
            last.cache_anchor = true;
        }
        Self {
            key,
            system_text,
            blocks,
            guide,
        }
    }

    /// The history breakpoint belongs to the current request, never the slot.
    pub(super) fn cache_plan(&self) -> PromptCachePlan {
        PromptCachePlan {
            cache_tools: true,
            cache_system: true,
            breakpoint_message_ids: self.guide.iter().map(|m| m.id.clone()).collect(),
            ttl: CacheTtl::Extended,
            ..Default::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_manager_reuses_only_the_identical_scoped_head() {
        let manager = FrameManager::default();
        let mut session = Session::new("a", "model");
        let resolve = |s: &Session, provider, guide: &str| {
            let frame = StablePromptFrame {
                base: "base".into(),
                core_directives: "core".into(),
                tool_guide: guide.into(),
            };
            manager.resolve(s, "model", Some(provider), &frame)
        };
        let first = resolve(&session, "one", "guide");
        session.messages.push(Message::user("private history"));
        let again = resolve(&session, "one", "guide");
        assert!(Arc::ptr_eq(&first, &again));
        assert_eq!(
            first.cache_plan().breakpoint_message_ids,
            again.cache_plan().breakpoint_message_ids
        );
        assert!(again.cache_plan().anthropic_history.is_none());
        let changed = resolve(&session, "one", "other");
        assert!(!Arc::ptr_eq(&again, &changed));
        assert!(!changed
            .guide
            .as_ref()
            .unwrap()
            .content
            .contains("private history"));
        let switched = resolve(&session, "two", "other");
        assert!(!Arc::ptr_eq(&changed, &switched));
        session.created_at += chrono::Duration::seconds(1);
        assert!(!Arc::ptr_eq(&switched, &resolve(&session, "two", "other")));
        assert!(resolve(&session, "two", "").guide.is_none());
        let large = "x".repeat(MAX_SOURCE_BYTES + 1);
        assert!(!Arc::ptr_eq(
            &resolve(&session, "two", &large),
            &resolve(&session, "two", &large)
        ));
    }
}

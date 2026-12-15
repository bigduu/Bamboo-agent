//! Reusable reductions contain only chronological history. The final request
//! always sees the current summary, task list and runtime context.
use super::{
    parts::Retry, segments::Loaded, BudgetError, LlmSummarizer, Message, SummaryPart,
    SummaryRequestBudget, TiktokenTokenCounter, TokenCounter,
};
use sha2::{Digest, Sha256};

const FANOUT: usize = 8;
type Key = [u8; 32];

#[derive(Default)]
pub(super) struct History {
    pub parts: Vec<SummaryPart>,
    pub represented_source_tokens: u32,
    pub map_calls: u32,
    pub loaded: Option<Loaded>,
}

// Include both the exact source prompt and the result. A rewritten leaf
// invalidates ancestors even if the provider repeats the old summary verbatim.
pub(super) fn lineage(prompt: Key, body: &str) -> Key {
    Sha256::new()
        .chain_update(prompt)
        .chain_update(body.as_bytes())
        .finalize()
        .into()
}

struct Group {
    start: Key,
    prompt: Vec<Message>,
    key: Option<Key>,
    represented: u32,
    target: u32,
}

impl Group {
    fn new(model: &LlmSummarizer, parts: &[SummaryPart]) -> Self {
        let represented = parts
            .iter()
            .fold(0u32, |n, p| n.saturating_add(p.represented_source_tokens));
        let target = model.target_for_source(represented);
        let prompt = model.build_reduce_messages(parts, target, false);
        let mut hash = Sha256::new().chain_update(Retry::prompt_key(&prompt));
        let key = parts
            .iter()
            .try_for_each(|p| {
                hash.update(p.lineage?);
                Some(())
            })
            .map(|_| hash.finalize().into());
        let mut slot = Sha256::new().chain_update((parts.len() as u64).to_be_bytes());
        for part in parts {
            for id in [&part.first_message_id, &part.last_message_id] {
                slot.update((id.len() as u64).to_be_bytes());
                slot.update(id.as_bytes());
            }
        }
        Self {
            start: slot.finalize().into(),
            prompt,
            key,
            represented,
            target,
        }
    }

    // Keep speculative results separate from reductions required by the
    // request budget. Even a complete but unhelpful result should suppress
    // duplicate idle calls without being used for a mandatory reduction.
    fn idle(model: &LlmSummarizer, parts: &[SummaryPart]) -> Self {
        let mut group = Self::new(model, parts);
        group.start = Sha256::new()
            .chain_update(b"idle-v1")
            .chain_update(group.start)
            .finalize()
            .into();
        group
    }

    fn parent(&self, parts: &[SummaryPart], content: String) -> SummaryPart {
        SummaryPart {
            lineage: self.key.map(|key| lineage(key, &content)),
            content,
            represented_source_tokens: self.represented,
            first_message_id: parts[0].first_message_id.clone(),
            last_message_id: parts.last().unwrap().last_message_id.clone(),
        }
    }

    async fn save(
        &self,
        model: &LlmSummarizer,
        cache: Option<&Loaded>,
        count: usize,
        content: &str,
    ) {
        if let (Some(key), Some(history), Some(loaded)) = (self.key, &model.segments, cache) {
            history
                .save_parent(loaded, self.start, key, count, content)
                .await;
        }
    }
}

impl LlmSummarizer {
    // Use this path only when the existing budget algorithm already requires
    // an intermediate inference. Never cache the current session projection.
    pub(super) async fn reduce_group(
        &self,
        parts: &[SummaryPart],
        cache: Option<&Loaded>,
        budget: &SummaryRequestBudget,
        index: usize,
        count: usize,
    ) -> Result<(SummaryPart, bool), BudgetError> {
        let group = Group::new(self, parts);
        if let Some(content) = cache.and_then(|c| c.parent(group.start, group.key?, parts.len())) {
            return Ok((group.parent(parts, content.into()), false));
        }
        let content = self
            .execute_bounded_request("intermediate_reduce", index, count, &group.prompt, budget)
            .await?;
        group.save(self, cache, parts.len(), &content).await;
        Ok((group.parent(parts, content), true))
    }

    // Fixed sibling positions prevent an edit or missing parent in the first
    // eight leaves from moving every subsequent group. An incomplete suffix
    // remains at its original level. Foreground work only consumes ready nodes.
    pub(super) async fn fold_ready(
        &self,
        parts: Vec<SummaryPart>,
        cache: Option<&Loaded>,
        budget: &SummaryRequestBudget,
        idle: Option<(&super::IdlePolicy, &[Key])>,
    ) -> Result<Vec<SummaryPart>, BudgetError> {
        let Some(cache) =
            cache.filter(|c| parts.len() >= FANOUT && (idle.is_some() || c.has_parents()))
        else {
            return Ok(parts);
        };
        let mut stack = Vec::<SummaryPart>::with_capacity(parts.len());
        let mut widths = Vec::with_capacity(parts.len());
        let counter = TiktokenTokenCounter::default();
        for (index, part) in parts.into_iter().enumerate() {
            stack.push(part);
            widths.push(1usize);
            let mut width = 1usize;
            while stack.len() >= FANOUT && (index + 1).is_multiple_of(width * FANOUT) {
                let offset = stack.len() - FANOUT;
                if !widths[offset..].iter().all(|w| *w == width) {
                    break;
                }
                let siblings = &stack[offset..];
                let group = Group::idle(self, siblings);
                let Some(key) = group.key else { break };
                let cached = cache.parent(group.start, key, FANOUT);
                if cached.is_none() && idle.is_none() {
                    break;
                }
                let source = siblings.iter().fold(0u32, |n, p| {
                    n.saturating_add(counter.count_text(&p.content))
                });
                // Speculation should be able to reduce input materially without
                // applying a second ratio to already condensed summaries.
                if source < 512
                    || group.target > source.saturating_mul(3) / 4
                    || !self.request_fits(&group.prompt, group.target, budget)
                {
                    break;
                }
                let worthwhile = |body: &str| {
                    let tokens = counter.count_text(body);
                    tokens < source && tokens.saturating_mul(5) >= group.target.saturating_mul(4)
                };
                let Some(body) = cached else {
                    let Some((policy, keys)) = idle else { break };
                    let start = index + 1 - width * FANOUT;
                    let Some(leaves) = keys.get(start..=index) else {
                        break;
                    };
                    if !policy.allows(
                        leaves,
                        source,
                        group.target,
                        counter.count_messages(&group.prompt),
                    ) {
                        break;
                    }
                    let body = self
                        .execute_bounded_request("intermediate_reduce", 1, 1, &group.prompt, budget)
                        .await?;
                    group.save(self, Some(cache), FANOUT, &body).await;
                    return Ok(Vec::new());
                };
                if !worthwhile(body) {
                    break;
                }
                let parent = group.parent(siblings, body.into());
                stack.truncate(offset);
                widths.truncate(offset);
                width *= FANOUT;
                stack.push(parent);
                widths.push(width);
            }
        }
        Ok(stack)
    }
}

//! One numeric prompt-cache observation per completed OpenAI stream.

use crate::{provider::LLMStream, LLMChunk};
use futures::StreamExt;

const TARGET: &str = "bamboo_llm::openai_cache";

/// Attach after endpoint selection and terminal coordination. In particular,
/// Chat can deliver its usage trailer after the finish reason, and a legacy
/// Chat rejection can return a Responses stream instead.
pub(super) fn observe(stream: LLMStream, protocol: &'static str) -> LLMStream {
    if !tracing::enabled!(target: TARGET, tracing::Level::DEBUG) {
        return stream;
    }

    let mut input = None;
    let mut reads = None;
    Box::pin(stream.inspect(move |chunk| match chunk {
        Ok(LLMChunk::ProviderUsage {
            input_tokens,
            cache_read_input_tokens,
            ..
        }) => {
            input = input_tokens.or(input);
            reads = cache_read_input_tokens.or(reads);
        }
        Ok(LLMChunk::ProviderUsageReplace(snapshot)) => {
            input = snapshot.input_tokens;
            reads = snapshot.cache_read_input_tokens;
        }
        Ok(LLMChunk::Done) => {
            // Both APIs include cache reads in the prompt total. Writes
            // are not an additional disjoint part of that denominator.
            let rate = match (input, reads) {
                (Some(total), Some(cached)) if total > 0 && cached <= total => {
                    Some(cached as f64 / total as f64)
                }
                _ => None,
            };
            tracing::debug!(
                target: TARGET,
                protocol,
                input_tokens = input,
                cache_read_input_tokens = reads,
                cache_hit_rate = rate,
                "OpenAI prompt cache usage"
            );
        }
        _ => {}
    }))
}

#[cfg(test)]
mod tests;

//! Token counting for budget management.
//!
//! Provides both heuristic and accurate BPE-based token counting.
//! `TiktokenTokenCounter` uses OpenAI's o200k_base encoding (bundled at compile
//! time) for accurate counts. `HeuristicTokenCounter` remains available as a
//! lightweight fallback and is also used automatically if the bundled BPE
//! vocabulary ever fails to load, so a failed load degrades gracefully rather
//! than panicking.

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

use bamboo_domain::Message;
use quick_cache::sync::Cache;
use tiktoken_rs::o200k_base;
use tiktoken_rs::CoreBPE;

/// Cached BPE encoder — initialized once, reused across all count_text calls.
///
/// Holds `None` if the bundled o200k_base vocabulary failed to load (e.g. a
/// corrupt or unlinkable build). When `None`, `TiktokenTokenCounter` falls back
/// to `HeuristicTokenCounter` instead of panicking. The failure is logged once
/// at initialization time so the degradation is observable.
static O200K_ENCODER: OnceLock<Option<CoreBPE>> = OnceLock::new();

/// Returns the cached o200k_base encoder, or `None` if it failed to load.
///
/// The first call loads (or attempts to load) the bundled vocabulary exactly
/// once; a load failure is logged a single time and cached as `None`, so the
/// hot path never panics and never re-attempts the failing load.
fn o200k_encoder() -> Option<&'static CoreBPE> {
    O200K_ENCODER
        .get_or_init(|| match o200k_base() {
            Ok(encoder) => Some(encoder),
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "failed to load bundled o200k_base tokenizer; \
                     falling back to heuristic token counting"
                );
                None
            }
        })
        .as_ref()
}

/// Trait for token counting implementations.
pub trait TokenCounter: Send + Sync {
    /// Count tokens in a single message.
    fn count_message(&self, message: &Message) -> u32;

    /// Count tokens in multiple messages.
    fn count_messages(&self, messages: &[Message]) -> u32 {
        messages.iter().map(|m| self.count_message(m)).sum()
    }

    /// Count tokens in a plain text string.
    fn count_text(&self, text: &str) -> u32;
}

/// Deterministic aggregate for ordered provider-visible tool positions.
///
/// This is a local context-window estimate, not provider-authoritative billing
/// usage. The provider-reported usage remains authoritative after dispatch.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProviderVisibleToolEstimate {
    /// Saturating token sum across the ordered positions.
    pub input_tokens: u32,
    /// Saturating UTF-8 byte sum across the ordered positions.
    pub serialized_bytes: usize,
    /// Saturating Unicode scalar-value sum across the ordered positions.
    pub serialized_chars: usize,
}

/// Heuristic token counter using character-based estimation.
///
/// Uses the approximation: tokens ≈ characters / 4, with a 10% safety margin
/// plus additional overhead for message metadata (role, timestamps, etc.).
///
/// This is intentionally conservative to avoid underestimating token usage.
#[derive(Debug, Clone)]
pub struct HeuristicTokenCounter {
    /// Characters per token ratio (default: 4)
    chars_per_token: f64,
    /// Safety margin multiplier (default: 1.1 = 10% extra)
    safety_margin: f64,
    /// Metadata overhead per message in tokens
    metadata_overhead: u32,
}

impl HeuristicTokenCounter {
    /// Create a new heuristic counter with custom parameters.
    pub fn new(chars_per_token: f64, safety_margin: f64, metadata_overhead: u32) -> Self {
        Self {
            chars_per_token,
            safety_margin,
            metadata_overhead,
        }
    }

    /// Create with default parameters (chars/4 + 10% margin + 10 metadata overhead).
    pub fn with_defaults() -> Self {
        Self {
            chars_per_token: 4.0,
            safety_margin: 1.1,
            metadata_overhead: 10,
        }
    }
}

impl Default for HeuristicTokenCounter {
    fn default() -> Self {
        Self::with_defaults()
    }
}

impl TokenCounter for HeuristicTokenCounter {
    fn count_message(&self, message: &Message) -> u32 {
        let content_tokens = self.count_text(&message.content);

        // Add tokens for tool calls if present
        let tool_calls_tokens = message
            .tool_calls
            .as_ref()
            .map(|tc| {
                tc.iter()
                    .map(|c| {
                        // Rough estimate: id + name + arguments
                        let args_tokens = self.count_text(&c.function.arguments);
                        let id_tokens = self.count_text(&c.id);
                        let name_tokens = self.count_text(&c.function.name);
                        // Use saturating_add to prevent overflow
                        args_tokens
                            .saturating_add(id_tokens)
                            .saturating_add(name_tokens)
                            .saturating_add(5) // type overhead
                    })
                    .fold(0u32, |acc, x| acc.saturating_add(x))
            })
            .unwrap_or(0);

        // Add tokens for tool_call_id if present
        let tool_call_id_tokens = message
            .tool_call_id
            .as_ref()
            .map(|id| self.count_text(id).saturating_add(3)) // +3 for field name overhead
            .unwrap_or(0);

        // Use saturating_add to prevent overflow
        content_tokens
            .saturating_add(tool_calls_tokens)
            .saturating_add(tool_call_id_tokens)
            .saturating_add(self.metadata_overhead)
    }

    fn count_text(&self, text: &str) -> u32 {
        if text.is_empty() {
            return 0;
        }

        let char_count = text.chars().count() as f64;
        let base_tokens = char_count / self.chars_per_token;
        let adjusted_tokens = base_tokens * self.safety_margin;

        adjusted_tokens.ceil() as u32
    }
}

/// Accurate BPE-based token counter using OpenAI's o200k_base encoding.
///
/// Uses `tiktoken-rs` with the vocabulary bundled at compile time — no runtime
/// downloads. This is the recommended counter for production use.
#[derive(Debug)]
pub struct TiktokenTokenCounter {
    /// Per-message metadata overhead in tokens (role markers, formatting, etc.)
    metadata_overhead: u32,
}

impl TiktokenTokenCounter {
    /// Create with a custom metadata overhead.
    pub fn new(metadata_overhead: u32) -> Self {
        Self { metadata_overhead }
    }

    /// Estimate already-lowered provider-visible tool segments exactly once.
    ///
    /// `segments` must contain compact serialized JSON/text in the order the
    /// selected provider exposes it to the model. Each segment is one contiguous
    /// model position and is tokenized separately with the same counter used for
    /// prompt text; provider lowering must serialize adjacent content such as an
    /// initial tools array into one segment. This prevents BPE merges across
    /// positions separated by transcript content.
    ///
    /// Repeated fragments at different model-visible positions remain repeated
    /// by design; callers must omit definitions that are not model-visible at
    /// that position. An empty slice returns an all-zero estimate.
    pub fn estimate_provider_visible_tool_segments<'a>(
        &self,
        segments: impl IntoIterator<Item = &'a str>,
    ) -> ProviderVisibleToolEstimate {
        let mut estimate = ProviderVisibleToolEstimate::default();
        for segment in segments {
            estimate.input_tokens = estimate
                .input_tokens
                .saturating_add(self.count_text(segment));
            estimate.serialized_bytes = estimate.serialized_bytes.saturating_add(segment.len());
            estimate.serialized_chars = estimate
                .serialized_chars
                .saturating_add(segment.chars().count());
        }
        estimate
    }

    /// Truncate `text` to at most `max_tokens` tokens, keeping the START.
    ///
    /// Encodes the text **once** and decodes the first `max_tokens` tokens back
    /// to a string — O(N) (one encode + one decode), versus the O(N²)
    /// char-by-char re-tokenization the previous `find_prefix_within_tokens`
    /// performed (which called `count_text(&text[..i])` on every char index).
    ///
    /// # Semantics
    /// - `max_tokens == 0` → empty string (exactly 0 tokens; never exceeds budget).
    /// - Text already within `max_tokens` → returned unchanged (fast path).
    /// - Otherwise the result is an exact prefix of `text` (its START preserved),
    ///   is valid UTF-8, and re-counts to ≤ `max_tokens`.
    ///
    /// If the o200k encoder is unavailable (the issue #25 fallback path), this
    /// degrades to a conservative char-based cut instead of panicking.
    pub fn truncate_to_token_prefix(&self, text: &str, max_tokens: u32) -> String {
        if max_tokens == 0 {
            return String::new();
        }
        let Some(encoder) = o200k_encoder() else {
            return heuristic_char_prefix(text, max_tokens);
        };
        // One encode — same encoder `count_text` uses, so the fast-path length
        // check is consistent with `count_text(text)`.
        let tokens = encoder.encode_with_special_tokens(text);
        if (tokens.len() as u32) <= max_tokens {
            return text.to_string();
        }
        let end = max_tokens as usize;
        match encoder.decode_bytes(&tokens[..end]) {
            // `decode_bytes` yields exactly the bytes of `text` spanned by the
            // first `end` tokens — a byte-prefix of `text`. A token boundary can
            // fall inside a multi-byte UTF-8 char, so trim any partial trailing
            // char: the result stays a valid-UTF-8 exact prefix of `text`.
            Ok(bytes) => valid_utf8_prefix(bytes),
            Err(_) => heuristic_char_prefix(text, max_tokens),
        }
    }

    /// Truncate `text` to at most `max_tokens` tokens, keeping the END.
    ///
    /// Symmetric to [`truncate_to_token_prefix`](Self::truncate_to_token_prefix):
    /// encodes once and decodes the **last** `max_tokens` tokens. Same budget /
    /// fast-path / fallback semantics; the result is a valid-UTF-8 exact suffix
    /// of `text` (its END preserved) that re-counts to ≤ `max_tokens`.
    pub fn truncate_to_token_suffix(&self, text: &str, max_tokens: u32) -> String {
        if max_tokens == 0 {
            return String::new();
        }
        let Some(encoder) = o200k_encoder() else {
            return heuristic_char_suffix(text, max_tokens);
        };
        let tokens = encoder.encode_with_special_tokens(text);
        if (tokens.len() as u32) <= max_tokens {
            return text.to_string();
        }
        let start = tokens.len() - (max_tokens as usize);
        match encoder.decode_bytes(&tokens[start..]) {
            // The last `max_tokens` tokens span a byte-suffix of `text`; a
            // boundary may split a *leading* multi-byte char, so drop any partial
            // leading bytes to keep the result valid UTF-8 (still an exact suffix
            // of `text`).
            Ok(bytes) => valid_utf8_suffix(bytes),
            Err(_) => heuristic_char_suffix(text, max_tokens),
        }
    }
}

// ── Encode-once truncation helpers ───────────────────────────────────────────
//
// These are used only by `TiktokenTokenCounter::truncate_to_token_{prefix,suffix}`.

/// Conservative char-based prefix used solely when the BPE encoder is
/// unavailable (the issue #25 fallback). Sized so the `HeuristicTokenCounter`
/// estimate (chars/4 · 1.1) stays within budget.
fn heuristic_char_prefix(text: &str, max_tokens: u32) -> String {
    text.chars()
        .take(heuristic_char_budget(max_tokens))
        .collect()
}

/// Conservative char-based suffix — symmetric to [`heuristic_char_prefix`].
fn heuristic_char_suffix(text: &str, max_tokens: u32) -> String {
    let max_chars = heuristic_char_budget(max_tokens);
    let skip = text.chars().count().saturating_sub(max_chars);
    text.chars().skip(skip).collect()
}

/// Number of chars whose heuristic token estimate (ceil(chars/4 · 1.1)) is
/// ≤ `max_tokens`: solves ceil(c/4 · 1.1) ≤ max_tokens ⟺ c ≤ max_tokens·4/1.1.
fn heuristic_char_budget(max_tokens: u32) -> usize {
    ((max_tokens as f64) * 4.0 / 1.1).floor() as usize
}

/// Turn a byte-prefix of some valid UTF-8 text into a valid UTF-8 string,
/// trimming a partial trailing multi-byte char if the token boundary landed
/// mid-character. The result is still an exact prefix of the original text.
fn valid_utf8_prefix(bytes: Vec<u8>) -> String {
    let valid_up_to = match std::str::from_utf8(&bytes) {
        Ok(_) => bytes.len(),
        Err(e) => e.valid_up_to(),
    };
    // bytes[..valid_up_to] is valid UTF-8 → lossy is a zero-copy borrow.
    String::from_utf8_lossy(&bytes[..valid_up_to]).into_owned()
}

/// Turn a byte-suffix of some valid UTF-8 text into a valid UTF-8 string,
/// dropping leading bytes that belong to a partial multi-byte char. Because the
/// input is a contiguous suffix of valid UTF-8 text, the only possible
/// invalidity is a leading partial char (≤ 3 bytes), so this advances at most a
/// couple of times — O(N) overall.
fn valid_utf8_suffix(bytes: Vec<u8>) -> String {
    let mut start = 0;
    while start < bytes.len() {
        if std::str::from_utf8(&bytes[start..]).is_ok() {
            return String::from_utf8_lossy(&bytes[start..]).into_owned();
        }
        start += 1;
    }
    String::new()
}

/// Content-addressed memo for BPE token counts.
///
/// A single agent round counts the same immutable transcript many times:
/// `context_preparation` projects request usage for each retrieval-window stage,
/// and every projection re-flattens and re-counts the whole message list. BPE
/// encoding dominates that work, so identical text is counted once instead of
/// once per pass.
///
/// Entries are keyed on a content fingerprint (byte length plus a 64-bit hash),
/// never on `message.id`. A prepared message can carry different content under
/// the same id, and keying on the id alone would return a stale count.
struct TokenCountCache {
    counts: Cache<(u64, u32), u32>,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl TokenCountCache {
    fn new(capacity: usize) -> Self {
        Self {
            counts: Cache::new(capacity),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    fn get(&self, key: (u64, u32)) -> Option<u32> {
        let found = self.counts.get(&key);
        let counter = if found.is_some() {
            &self.hits
        } else {
            &self.misses
        };
        counter.fetch_add(1, Ordering::Relaxed);
        found
    }

    fn insert(&self, key: (u64, u32), tokens: u32) {
        self.counts.insert(key, tokens);
    }

    fn clear(&self) {
        self.counts.clear();
    }

    fn stats(&self) -> TokenCountCacheStats {
        TokenCountCacheStats {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            entries: self.counts.len(),
        }
    }
}

/// Keep the same entry budget and evict individual entries as it fills.
const CACHE_ENTRIES: usize = 65_536;

/// Texts below this size are cheaper to encode again than to hash and look up
/// (tool-call ids, function names). Only real payloads are memoized.
const CACHE_MIN_TEXT_BYTES: usize = 128;

// Projecting, fitting and reconciling the same request repeatedly sees
// the same tool IDs, names and argument fragments. Keep exact short keys
// local to that asynchronous request, including when it changes workers.
tokio::task_local! {
    static REQUEST_COUNTS: std::cell::RefCell<std::collections::HashMap<Box<str>,u32>>;
}

/// Share bounded short-token counts within a single request. Cancellation
/// drops the map. No text is added to the process-wide fingerprint cache.
pub async fn with_request_counts<F: std::future::Future>(future: F) -> F::Output {
    REQUEST_COUNTS.scope(Default::default(), future).await
}
const MAX_REQUEST_COUNTS: usize = 2048;

/// Observability snapshot for the token count memo.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TokenCountCacheStats {
    /// Lookups served without encoding.
    pub hits: u64,
    /// Lookups that had to encode.
    pub misses: u64,
    /// Entries currently retained across all shards.
    pub entries: usize,
}

impl TokenCountCacheStats {
    /// Total memo lookups (hits + misses).
    pub fn lookups(&self) -> u64 {
        self.hits.saturating_add(self.misses)
    }
}

static TOKEN_COUNT_CACHE: OnceLock<TokenCountCache> = OnceLock::new();

fn token_count_cache() -> &'static TokenCountCache {
    TOKEN_COUNT_CACHE.get_or_init(|| TokenCountCache::new(CACHE_ENTRIES))
}

/// Snapshot the process-wide token count memo counters.
///
/// Used by tests and diagnostics to prove repeated counting is served from the
/// memo instead of re-encoding the same transcript.
pub fn token_count_cache_stats() -> TokenCountCacheStats {
    token_count_cache().stats()
}

/// Drop every memoized token count.
///
/// The memo is content-addressed and therefore always safe to keep, but tests
/// and long-lived diagnostics use this to establish a clean baseline.
pub fn clear_token_count_cache() {
    token_count_cache().clear();
}

/// Whether `text` currently has a memoized count.
///
/// Test-only probe. Hit/miss counters are process-wide and shared with every
/// other test that counts text, so asserting on their deltas makes a test
/// depend on unrelated tests' traffic. Membership for one specific payload is
/// deterministic instead.
#[cfg(test)]
fn token_count_cache_contains(text: &str) -> bool {
    token_count_cache()
        .counts
        .get(&token_cache_key(text))
        .is_some()
}

/// Per-process randomized hash keys for the memo fingerprint.
///
/// Fixed-key hashing would let crafted text (tool output, model content) collide
/// on purpose and silently receive another text's count. `RandomState` derives
/// fresh keys per process, so collisions stay unpredictable.
static CACHE_HASH_KEYS: OnceLock<RandomState> = OnceLock::new();

/// Fingerprint used as the memo key: full-content hash plus byte length, so two
/// different texts cannot alias purely on a hash collision of equal length.
fn token_cache_key(text: &str) -> (u64, u32) {
    let state = CACHE_HASH_KEYS.get_or_init(RandomState::new);
    (state.hash_one(text), text.len() as u32)
}

impl Default for TiktokenTokenCounter {
    fn default() -> Self {
        Self {
            metadata_overhead: 10,
        }
    }
}

impl TokenCounter for TiktokenTokenCounter {
    fn count_message(&self, message: &Message) -> u32 {
        let content_tokens = self.count_text(&message.content);

        let tool_calls_tokens = message
            .tool_calls
            .as_ref()
            .map(|tc| {
                tc.iter()
                    .map(|c| {
                        let args_tokens = self.count_text(&c.function.arguments);
                        let id_tokens = self.count_text(&c.id);
                        let name_tokens = self.count_text(&c.function.name);
                        args_tokens
                            .saturating_add(id_tokens)
                            .saturating_add(name_tokens)
                            .saturating_add(5)
                    })
                    .fold(0u32, |acc, x| acc.saturating_add(x))
            })
            .unwrap_or(0);

        let tool_call_id_tokens = message
            .tool_call_id
            .as_ref()
            .map(|id| self.count_text(id).saturating_add(3))
            .unwrap_or(0);

        content_tokens
            .saturating_add(tool_calls_tokens)
            .saturating_add(tool_call_id_tokens)
            .saturating_add(self.metadata_overhead)
    }

    fn count_text(&self, text: &str) -> u32 {
        if text.is_empty() {
            return 0;
        }
        // Short payloads (tool-call ids, function names) cost less to encode than
        // to fingerprint, so they bypass the memo.
        if text.len() < CACHE_MIN_TEXT_BYTES {
            return REQUEST_COUNTS
                .try_with(|counts| {
                    if let Some(count) = counts.borrow().get(text) {
                        return *count;
                    }
                    let count = self.encode_text(text);
                    let mut counts = counts.borrow_mut();
                    if counts.len() < MAX_REQUEST_COUNTS {
                        counts.insert(text.into(), count);
                    }
                    count
                })
                .unwrap_or_else(|_| self.encode_text(text));
        }
        let cache = token_count_cache();
        let key = token_cache_key(text);
        if let Some(tokens) = cache.get(key) {
            return tokens;
        }
        let tokens = self.encode_text(text);
        cache.insert(key, tokens);
        tokens
    }
}

impl TiktokenTokenCounter {
    /// Encode without consulting the memo.
    ///
    /// This is the single place that turns text into tokens, so the memo in
    /// `count_text` can never change the value that is stored or returned.
    fn encode_text(&self, text: &str) -> u32 {
        match o200k_encoder() {
            // Accurate BPE count.
            Some(encoder) => encoder.encode_with_special_tokens(text).len() as u32,
            // Encoder unavailable — degrade to the char-based heuristic instead
            // of panicking. Reuses the existing HeuristicTokenCounter.
            None => HeuristicTokenCounter::default().count_text(text),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::{FunctionCall, ToolCall};

    #[test]
    fn heuristic_counter_counts_text() {
        let counter = HeuristicTokenCounter::default();

        // "Hello, world!" = 13 chars -> 13/4 * 1.1 ≈ 3.57 -> 4 tokens
        let tokens = counter.count_text("Hello, world!");
        assert!(
            (3..=5).contains(&tokens),
            "Expected ~4 tokens, got {}",
            tokens
        );
    }

    #[test]
    fn heuristic_counter_counts_empty_text() {
        let counter = HeuristicTokenCounter::default();
        assert_eq!(counter.count_text(""), 0);
    }

    #[test]
    fn heuristic_counter_counts_user_message() {
        let counter = HeuristicTokenCounter::default();
        let message = Message::user("Hello, world!");

        let tokens = counter.count_message(&message);
        // Should include content + metadata overhead (10)
        assert!(
            tokens >= 10,
            "Expected at least 10 tokens (content + metadata), got {}",
            tokens
        );
    }

    #[test]
    fn heuristic_counter_counts_tool_calls() {
        let counter = HeuristicTokenCounter::default();

        let tool_call = ToolCall {
            id: "call_123".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "search".to_string(),
                arguments: r#"{"query":"test"}"#.to_string(),
            },
        };

        let message = Message::assistant("Let me search", Some(vec![tool_call]));

        let tokens = counter.count_message(&message);
        // Should include content + tool call (id + name + args) + metadata
        assert!(tokens >= 15, "Expected at least 15 tokens, got {}", tokens);
    }

    #[test]
    fn heuristic_counter_counts_tool_result() {
        let counter = HeuristicTokenCounter::default();
        let message = Message::tool_result("call_123", "Search results here");

        let tokens = counter.count_message(&message);
        // Should include content + tool_call_id + metadata
        assert!(tokens >= 15, "Expected at least 15 tokens, got {}", tokens);
    }

    #[test]
    fn heuristic_counter_counts_multiple_messages() {
        let counter = HeuristicTokenCounter::default();
        let messages = vec![
            Message::system("You are helpful"),
            Message::user("Hello"),
            Message::assistant("Hi there", None),
        ];

        let total = counter.count_messages(&messages);
        let sum: u32 = messages.iter().map(|m| counter.count_message(m)).sum();

        assert_eq!(total, sum);
    }

    #[test]
    fn custom_chars_per_token() {
        let counter = HeuristicTokenCounter::new(2.0, 1.0, 0);
        // With 2 chars per token, "test" (4 chars) = 2 tokens
        let tokens = counter.count_text("test");
        assert_eq!(tokens, 2);
    }

    #[test]
    fn safety_margin_applied() {
        let counter_no_margin = HeuristicTokenCounter::new(4.0, 1.0, 0);
        let counter_with_margin = HeuristicTokenCounter::new(4.0, 1.1, 0);

        let text = "Hello world!"; // 12 chars
        let base = counter_no_margin.count_text(text);
        let adjusted = counter_with_margin.count_text(text);

        assert!(adjusted > base, "Safety margin should increase token count");
    }

    // --- TiktokenTokenCounter tests ---

    #[test]
    fn tiktoken_counter_counts_text() {
        let counter = TiktokenTokenCounter::default();
        let tokens = counter.count_text("Hello, world!");
        // "Hello, world!" is 4 tokens with o200k_base
        assert!(
            (3..=6).contains(&tokens),
            "Expected ~4 tokens, got {}",
            tokens
        );
    }

    #[test]
    fn tiktoken_counter_counts_empty_text() {
        let counter = TiktokenTokenCounter::default();
        assert_eq!(counter.count_text(""), 0);
    }

    #[test]
    fn provider_visible_tool_estimate_is_zero_for_no_segments() {
        let counter = TiktokenTokenCounter::default();
        assert_eq!(
            counter.estimate_provider_visible_tool_segments(std::iter::empty()),
            ProviderVisibleToolEstimate::default()
        );
    }

    #[test]
    fn provider_visible_tool_estimate_counts_each_ordered_position_once() {
        let counter = TiktokenTokenCounter::default();
        let segments = [
            r#"{"type":"function","function":{"#.to_string(),
            r#""name":"lookup","description":"café 工具","#.to_string(),
            r#""parameters":{"type":"object"}}}"#.to_string(),
        ];
        let estimate =
            counter.estimate_provider_visible_tool_segments(segments.iter().map(String::as_str));
        let expected_tokens = segments.iter().fold(0u32, |total, segment| {
            total.saturating_add(counter.count_text(segment))
        });
        let expected_bytes = segments.iter().map(String::len).sum::<usize>();
        let expected_chars = segments
            .iter()
            .map(|segment| segment.chars().count())
            .sum::<usize>();

        assert_eq!(estimate.input_tokens, expected_tokens);
        assert_eq!(estimate.serialized_bytes, expected_bytes);
        assert_eq!(estimate.serialized_chars, expected_chars);
    }

    #[test]
    fn provider_visible_tool_estimate_keeps_bpe_boundaries_between_positions() {
        let counter = TiktokenTokenCounter::default();
        let segments = ["a".to_string(), "b".to_string()];

        let estimate =
            counter.estimate_provider_visible_tool_segments(segments.iter().map(String::as_str));
        let separate = counter
            .count_text(&segments[0])
            .saturating_add(counter.count_text(&segments[1]));

        assert_eq!(estimate.input_tokens, separate);
        assert_ne!(estimate.input_tokens, counter.count_text("ab"));
    }

    #[test]
    fn larger_provider_visible_tool_segment_increases_every_measure() {
        let counter = TiktokenTokenCounter::default();
        let small = [r#"{"parameters":{}}"#.to_string()];
        let large = [format!(
            r#"{{"parameters":{{"description":"{}"}}}}"#,
            "provider visible parameter ".repeat(128)
        )];

        let small =
            counter.estimate_provider_visible_tool_segments(small.iter().map(String::as_str));
        let large =
            counter.estimate_provider_visible_tool_segments(large.iter().map(String::as_str));

        assert!(large.input_tokens > small.input_tokens);
        assert!(large.serialized_bytes > small.serialized_bytes);
        assert!(large.serialized_chars > small.serialized_chars);
    }

    #[test]
    fn tiktoken_counter_counts_cjk() {
        let counter = TiktokenTokenCounter::default();
        // CJK text: each character is typically 1-2 tokens
        let tokens = counter.count_text("你好世界");
        assert!(
            (2..=8).contains(&tokens),
            "Expected 2-8 tokens, got {}",
            tokens
        );
    }

    #[test]
    fn tiktoken_counter_counts_user_message() {
        let counter = TiktokenTokenCounter::default();
        let message = Message::user("Hello, world!");
        let tokens = counter.count_message(&message);
        // Should include content + metadata overhead (10)
        assert!(tokens >= 10, "Expected at least 10 tokens, got {}", tokens);
    }

    #[test]
    fn tiktoken_counter_counts_tool_calls() {
        let counter = TiktokenTokenCounter::default();
        let tool_call = ToolCall {
            id: "call_123".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "search".to_string(),
                arguments: r#"{"query":"test"}"#.to_string(),
            },
        };
        let message = Message::assistant("Let me search", Some(vec![tool_call]));
        let tokens = counter.count_message(&message);
        assert!(tokens >= 15, "Expected at least 15 tokens, got {}", tokens);
    }

    #[test]
    fn tiktoken_counter_more_accurate_than_heuristic() {
        let heuristic = HeuristicTokenCounter::default();
        let tiktoken = TiktokenTokenCounter::default();

        let text = "The quick brown fox jumps over the lazy dog.";
        let h_tokens = heuristic.count_text(text);
        let t_tokens = tiktoken.count_text(text);

        // Both should produce reasonable counts
        assert!(h_tokens > 0 && t_tokens > 0);
    }

    #[test]
    fn bundled_o200k_encoder_loads_successfully() {
        // Regression guard: if the bundled o200k_base vocabulary ever fails to
        // load (a build/link regression in tiktoken-rs), TiktokenTokenCounter
        // would silently fall back to heuristic counting. Assert the bundled
        // encoder actually loads so such a regression is caught here.
        assert!(
            o200k_base().is_ok(),
            "bundled o200k_base tokenizer failed to load; \
             suspected tiktoken-rs build/link regression"
        );
    }

    // ── Encode-once truncation (issue #24: O(N²) → O(N)) ──

    #[test]
    fn truncate_prefix_keeps_start_and_stays_within_budget() {
        let counter = TiktokenTokenCounter::default();
        let text = "The quick brown fox jumps over the lazy dog. ".repeat(50);
        // Sanity: text is well over the budget.
        assert!(counter.count_text(&text) > 30);

        let max_tokens = 30u32;
        let prefix = counter.truncate_to_token_prefix(&text, max_tokens);

        // (c) keep the START: prefix must be an exact prefix of `text`.
        assert!(
            text.starts_with(&prefix),
            "prefix must be the START of text"
        );
        assert!(
            !prefix.is_empty(),
            "prefix should not be empty under budget"
        );
        // (a) never exceed max_tokens.
        let count = counter.count_text(&prefix);
        assert!(
            count <= max_tokens,
            "prefix token count {count} exceeds budget {max_tokens}"
        );
    }

    #[test]
    fn truncate_suffix_keeps_end_and_stays_within_budget() {
        let counter = TiktokenTokenCounter::default();
        let text = "The quick brown fox jumps over the lazy dog. ".repeat(50);
        assert!(counter.count_text(&text) > 30);

        let max_tokens = 30u32;
        let suffix = counter.truncate_to_token_suffix(&text, max_tokens);

        // (c) keep the END: suffix must be an exact suffix of `text`.
        assert!(text.ends_with(&suffix), "suffix must be the END of text");
        assert!(
            !suffix.is_empty(),
            "suffix should not be empty under budget"
        );
        // (a) never exceed max_tokens.
        let count = counter.count_text(&suffix);
        assert!(
            count <= max_tokens,
            "suffix token count {count} exceeds budget {max_tokens}"
        );
    }

    #[test]
    fn truncate_returns_text_unchanged_when_within_budget() {
        let counter = TiktokenTokenCounter::default();
        let text = "Hello, world!"; // a handful of tokens
        assert!(counter.count_text(text) <= 1000);

        assert_eq!(counter.truncate_to_token_prefix(text, 1000), text);
        assert_eq!(counter.truncate_to_token_suffix(text, 1000), text);
    }

    #[test]
    fn truncate_max_tokens_zero_returns_empty() {
        let counter = TiktokenTokenCounter::default();
        // (a) with budget 0 the only value that never exceeds it is empty.
        assert_eq!(counter.truncate_to_token_prefix("Hello, world!", 0), "");
        assert_eq!(counter.truncate_to_token_suffix("Hello, world!", 0), "");
    }

    #[test]
    fn truncate_prefix_suffix_large_input_is_valid_and_within_budget() {
        // Correctness + perf sanity on a ~100KB input mixing ASCII, CJK, digits
        // and newlines — exercises multi-byte token-boundary alignment.
        let counter = TiktokenTokenCounter::default();
        let unit = "The quick brown fox 你好世界 jumps 1234567890 over.\n";
        let text = unit.repeat(2_500);
        assert!(text.len() > 100_000, "precondition: large input");
        assert!(counter.count_text(&text) > 500);

        let max_tokens = 500u32;

        let prefix = counter.truncate_to_token_prefix(&text, max_tokens);
        assert!(
            text.starts_with(&prefix),
            "prefix must be the START of text"
        );
        let pcount = counter.count_text(&prefix);
        assert!(
            pcount <= max_tokens,
            "prefix token count {pcount} exceeds budget {max_tokens}"
        );

        let suffix = counter.truncate_to_token_suffix(&text, max_tokens);
        assert!(text.ends_with(&suffix), "suffix must be the END of text");
        let scount = counter.count_text(&suffix);
        assert!(
            scount <= max_tokens,
            "suffix token count {scount} exceeds budget {max_tokens}"
        );
    }

    /// Serializes the memo-statistics tests. The memo is process-wide, so tests
    /// that assert on hit/miss deltas must not overlap with each other.
    static CACHE_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// A payload long enough to be memoized (`>= CACHE_MIN_TEXT_BYTES`).
    fn memoized_payload(seed: &str) -> String {
        let mut text = String::from(seed);
        while text.len() < CACHE_MIN_TEXT_BYTES * 2 {
            text.push_str(" lorem ipsum dolor sit amet consectetur adipiscing elit");
        }
        text
    }

    #[test]
    fn memoized_count_text_returns_the_uncached_count() {
        let _guard = CACHE_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        clear_token_count_cache();
        let counter = TiktokenTokenCounter::default();
        let text = memoized_payload("baseline");

        // The memo must be transparent: a memoized answer is byte-identical to
        // the encoder's own answer.
        let expected = counter.encode_text(&text);
        let first = counter.count_text(&text);
        let second = counter.count_text(&text);

        assert_eq!(first, expected, "memoized count must equal the BPE count");
        assert_eq!(second, expected, "repeat call must equal the BPE count");
    }

    #[test]
    fn repeated_counting_is_served_from_the_memo() {
        let _guard = CACHE_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        clear_token_count_cache();
        let counter = TiktokenTokenCounter::default();
        let messages = vec![
            Message::user(memoized_payload("first turn")),
            Message::user(memoized_payload("second turn")),
        ];

        let first_pass = counter.count_messages(&messages);
        // Membership (not the shared hit/miss counters) proves the cold pass
        // memoized each payload. Concurrent tests share those counters, so a
        // delta assertion would depend on their traffic.
        for message in &messages {
            assert!(
                token_count_cache_contains(&message.content),
                "cold pass must memoize every payload"
            );
        }

        // Re-counting the same immutable transcript — what an agent round does
        // for each projection — must not encode anything again.
        let second_pass = counter.count_messages(&messages);

        assert_eq!(first_pass, second_pass, "counts must not drift");
        // `hits` only ever grows, so a lower bound is safe under concurrent
        // tests while still proving the second pass was served from the memo.
        assert!(
            token_count_cache_stats().hits >= messages.len() as u64,
            "second pass must be served from the memo"
        );
    }

    #[test]
    fn memo_is_keyed_on_content_not_message_id() {
        let _guard = CACHE_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        clear_token_count_cache();
        let counter = TiktokenTokenCounter::default();

        // Same id and same length, different content: a key derived from the id
        // would hand the second body the first body's count.
        let mut a = Message::user(memoized_payload("alpha"));
        let mut b = Message::user(memoized_payload("bravo"));
        b.id = a.id.clone();
        assert_eq!(a.content.len(), b.content.len());
        assert_ne!(a.content, b.content);

        let count_b = counter.count_message(&b);

        // Rewriting `a`'s body to b's while keeping the id must now report b's
        // count, not the stale one cached under that id.
        a.content = b.content.clone();
        assert_eq!(
            counter.count_message(&a),
            count_b,
            "identical content under one id must return that content's count"
        );

        // And the cached answer must equal a cold recomputation.
        let cached = counter.count_message(&a);
        clear_token_count_cache();
        assert_eq!(
            cached,
            counter.count_message(&a),
            "memoized count must equal a cold recomputation"
        );
    }

    #[test]
    fn short_payloads_bypass_the_memo() {
        let _guard = CACHE_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        clear_token_count_cache();
        let counter = TiktokenTokenCounter::default();
        let short = "short";
        assert!(short.len() < CACHE_MIN_TEXT_BYTES);

        counter.count_text(short);
        counter.count_text(short);

        // Deterministic membership check: a shared hit/miss delta would be
        // perturbed by any concurrently running test.
        assert!(
            !token_count_cache_contains(short),
            "texts below the memo threshold must not be cached"
        );
    }

    #[test]
    fn cache_retains_hot_counts_under_scan_pressure() {
        let capacity = 64;
        let cache = TokenCountCache::new(capacity);
        let hot = (0, 128);
        cache.insert(hot, 7);
        for key in 1..=(capacity * 4) as u64 {
            cache.insert((key, 128), 1);
            assert_eq!(cache.get(hot), Some(7));
        }
        let stats = cache.stats();
        assert!(stats.entries <= capacity);
        assert_eq!(stats.hits, (capacity * 4) as u64);
        assert_eq!(stats.misses, 0);

        cache.clear();
        assert_eq!(cache.get(hot), None);
        assert_eq!(cache.stats().misses, 1);
    }

    /// Measures the real cost of re-counting one agent-round transcript six
    /// times (the number of `project_request_usage` call sites per round), with
    /// and without the memo.
    ///
    /// Ignored by default because it reports timings rather than asserting them.
    /// Run with: `cargo test -p bamboo-compression --lib -- --ignored --nocapture
    /// memo_speedup_on_round_transcript`
    #[test]
    #[ignore = "timing measurement, not an assertion"]
    fn memo_speedup_on_round_transcript() {
        use std::time::Instant;

        let _guard = CACHE_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let counter = TiktokenTokenCounter::default();

        // ~64 messages of ~2.5 KB reproduces the observed working set
        // (176k-token session) without needing a real session fixture.
        let body: String = "The quick brown fox jumps over the lazy dog. \
             Agents reconcile prompt context every round, re-reading the same \
             transcript segments repeatedly.\n"
            .repeat(25);
        let messages: Vec<Message> = (0..64).map(|_| Message::user(body.clone())).collect();

        // Cold path: encode everything, as the uncached code does on every pass.
        // Mirrors `count_message` exactly (these messages carry no tool calls),
        // so the two totals are directly comparable.
        clear_token_count_cache();
        let uncached_start = Instant::now();
        let mut uncached_total = 0u64;
        for _ in 0..6 {
            for message in &messages {
                uncached_total +=
                    (counter.encode_text(&message.content) + counter.metadata_overhead) as u64;
            }
        }
        let uncached_elapsed = uncached_start.elapsed();

        // Memoized path: exactly what a round now does.
        clear_token_count_cache();
        let cached_start = Instant::now();
        let mut cached_total = 0u64;
        for _ in 0..6 {
            cached_total += counter.count_messages(&messages) as u64;
        }
        let cached_elapsed = cached_start.elapsed();

        let stats = token_count_cache_stats();
        assert_eq!(
            uncached_total, cached_total,
            "memoization must not change the total token count"
        );

        let speedup = uncached_elapsed.as_secs_f64() / cached_elapsed.as_secs_f64().max(1e-9);
        println!(
            "\n--- token memo speedup (6 projections of 64 messages) ---\n\
             uncached: {:?}\n\
             memoized: {:?}\n\
             speedup:  {:.1}x\n\
             tokens:   {} (identical both ways)\n\
             cache:    hits={} misses={} entries={}",
            uncached_elapsed,
            cached_elapsed,
            speedup,
            cached_total,
            stats.hits,
            stats.misses,
            stats.entries
        );
    }
}

#[tokio::test]
async fn cancelled_request_does_not_share_short_counts_with_the_next_request() {
    let counter = TiktokenTokenCounter::default();
    let argument = r#"{"path":"会话.txt"}"#;
    let expected = counter.encode_text(argument);
    let (ready, started) = tokio::sync::oneshot::channel();
    let interrupted = with_request_counts(async {
        assert_eq!(counter.count_text(argument), expected);
        assert_eq!(
            REQUEST_COUNTS.with(|c| c.borrow().get(argument).copied()),
            Some(expected)
        );
        ready.send(()).unwrap();
        std::future::pending::<()>().await;
    });
    tokio::select! {
        _ = interrupted => panic!("request must remain pending"),
        result = started => result.unwrap(),
    }
    assert!(REQUEST_COUNTS.try_with(|_| ()).is_err());
    assert!(!token_count_cache_contains(argument));
    with_request_counts(async {
        assert!(REQUEST_COUNTS.with(|c| c.borrow().is_empty()));
        assert_eq!(counter.count_text(argument), expected);
    })
    .await;
}

#[tokio::test]
async fn short_counts_are_exact_bounded_and_request_scoped() {
    let counter = TiktokenTokenCounter::default();
    let expected = counter.count_text("call_1");
    with_request_counts(async {
        for _ in 0..4 {
            assert_eq!(counter.count_text("call_1"), expected);
        }
        assert_eq!(REQUEST_COUNTS.with(|c| c.borrow().len()), 1);
        for i in 0..MAX_REQUEST_COUNTS + 1 {
            let text = format!("call_{i}");
            assert_eq!(counter.count_text(&text), counter.encode_text(&text));
        }
        assert_eq!(
            REQUEST_COUNTS.with(|c| c.borrow().len()),
            MAX_REQUEST_COUNTS
        );
        with_request_counts(async {
            assert!(REQUEST_COUNTS.with(|c| c.borrow().is_empty()));
        })
        .await;
    })
    .await;
    assert!(REQUEST_COUNTS.try_with(|_| ()).is_err());
}

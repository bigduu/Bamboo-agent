//! Codex-style metadata search over the current host-eligible Deferred tools.
//!
//! Search-text construction and BM25 setup are adapted from OpenAI Codex at
//! 7f892275e31002f0422477c6219189284560e689, copyright 2025 OpenAI,
//! licensed under Apache-2.0. See this crate's third_party/codex/LICENSE
//! and third_party/codex/NOTICE. Eligibility, exact-first references and bounded
//! deterministic result projection are Bamboo host adaptations.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use bamboo_domain::{
    resolve_tool_reference_name, CapabilityLoadingClass, ClassifiedToolSchema, ToolSchema,
    MAX_DISCOVERY_QUERY_CHARS, MAX_DISCOVERY_RESULTS,
};
use bm25::{Document, Language, SearchEngine, SearchEngineBuilder};
use regex::Regex;
use serde_json::Value;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ToolSearchError {
    #[error("query must not be empty")]
    EmptyQuery,
    #[error("tool search query has {actual} characters; maximum is {maximum}")]
    QueryTooLong { actual: usize, maximum: usize },
    #[error("tool search limit must be between 1 and {MAX_DISCOVERY_RESULTS}; got {0}")]
    InvalidLimit(usize),
}

/// An immutable search snapshot, rebuilt from the current eligible registry.
/// Retains public search text and exact identities, without copying schemas.
/// Search grants no callable authority; the runner still validates results/history against its registry.
pub struct ToolSearchIndex {
    tools: Vec<String>,
    search_engine: SearchEngine<usize>,
}

impl ToolSearchIndex {
    pub fn from_resolved_catalog<'a>(
        catalog: impl IntoIterator<Item = &'a ClassifiedToolSchema>,
    ) -> Self {
        // Stable document order also makes equal-score results deterministic.
        let metadata = catalog
            .into_iter()
            .filter(|entry| entry.loading_class() == CapabilityLoadingClass::Deferred)
            .map(|entry| {
                (
                    entry.execution_name().to_string(),
                    default_tool_search_text(entry.schema()),
                )
            })
            .collect::<BTreeMap<_, _>>();
        let tools = metadata.keys().cloned().collect();
        let documents: Vec<Document<usize>> = metadata
            .into_values()
            .enumerate()
            .map(|(index, search_text)| Document::new(index, search_text))
            .collect();
        let search_engine =
            SearchEngineBuilder::<usize>::with_documents(Language::English, documents).build();
        Self {
            tools,
            search_engine,
        }
    }

    pub fn search(
        &self,
        query: &str,
        limit: Option<usize>,
    ) -> Result<Vec<String>, ToolSearchError> {
        let query = query.trim();
        if query.is_empty() {
            return Err(ToolSearchError::EmptyQuery);
        }
        let actual = query.chars().count();
        if actual > MAX_DISCOVERY_QUERY_CHARS {
            return Err(ToolSearchError::QueryTooLong {
                actual,
                maximum: MAX_DISCOVERY_QUERY_CHARS,
            });
        }
        let limit = limit.unwrap_or(MAX_DISCOVERY_RESULTS);
        if limit == 0 || limit > MAX_DISCOVERY_RESULTS {
            return Err(ToolSearchError::InvalidLimit(limit));
        }
        let reference = query
            .strip_prefix("tool:")
            .or_else(|| query.strip_prefix("tool/"))
            .unwrap_or(query);
        let exact = resolve_tool_reference_name(reference, |name| {
            self.tools.iter().any(|registered| registered == name)
        });
        // Ask BM25 for every hit before applying the bounded deterministic
        // tie-breaker; its internal equal-score ordering is not registry order.
        let mut results = self.search_engine.search(query, self.tools.len());
        // Never replace an exact reference or a literal phrase in native metadata.
        // A mixed request may have incidental English hits even when the intended
        // tool is absent ("打开 URL" also matches a URL shortener).
        if let Some((first, second, _)) = request_search_terms(query).filter(|(_, _, phrase)| {
            exact.is_none()
                && !results.iter().any(|hit| {
                    let text = &hit.document.contents;
                    (phrase.is_ascii() || !text.is_ascii())
                        && compact_phrase(text).contains(phrase.as_str())
                })
        }) {
            // Require both concepts on the same indexed document. Keep the
            // existing score ordering and tie-breaker for the intersection.
            let scores: BTreeMap<_, _> = self
                .search_engine
                .search(first, self.tools.len())
                .into_iter()
                .filter(|hit| first != TIMER_VERBS || !targeted_wait(&hit.document.contents))
                .map(|hit| (hit.document.id, hit.score))
                .collect();
            results = self
                .search_engine
                .search(second, self.tools.len())
                .into_iter()
                .filter_map(|mut hit| {
                    hit.score += scores.get(&hit.document.id)?;
                    Some(hit)
                })
                .collect();
        }
        results.sort_by(|left, right| {
            right
                .score
                .total_cmp(&left.score)
                .then_with(|| self.tools[left.document.id].cmp(&self.tools[right.document.id]))
        });
        let mut selected = Vec::new();
        if let Some(name) = exact {
            selected.push(name);
        }
        for result in results {
            if selected.len() == limit {
                break;
            }
            let name = &self.tools[result.document.id];
            if !selected.contains(name) {
                selected.push(name.clone());
            }
        }
        Ok(selected)
    }
}

// Mixed-language queries often separate the scripts with a space. Compare
// the literal phrase and the request grammar using the same normalization.
fn compact_phrase(text: &str) -> String {
    text.chars()
        .filter(|c| !c.is_whitespace())
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

// Preserve vendor timers described by other verbs. BM25 accepts any of these
// terms, so exclude waits whose duration is a deadline for a different job.
const TIMER_VERBS: &str = "pause sleep delay wait";

fn targeted_wait(text: &str) -> bool {
    static TARGET: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(concat!(
            r"(?i)(?:\b|_)(?:time[ _-]?outs?(?:\b|_)|",
            r"wait\s+up\s+to\b|(?:wait|delay)\s+(?:for\s+)?(?:(?:a|the)\s+)?",
            r"(?:jobs?|child|tasks?|process|retries|retry|reply|response)\b)"
        ))
        .expect("static targeted wait")
    });
    TARGET.is_match(text)
}

/// Map stand-alone requests to a pair of public metadata terms. Longer
/// instructions, bare nouns and unrelated actions retain ordinary search.
fn request_search_terms(query: &str) -> Option<(&'static str, &'static str, String)> {
    if !query
        .chars()
        .any(|ch| matches!(ch, '\u{4e00}'..='\u{9fff}'))
    {
        // A duration must describe the pause itself. A wait with a target
        // or timeout belongs to that operation's own searchable metadata.
        static PAUSE: LazyLock<Regex> = LazyLock::new(|| {
            let duration = concat!(
                r"(?:[0-9]+(?:\.[0-9]+)?(?:\s*|-)|",
                r"(?:a|one|two|three|four|five|six|seven|eight|nine|ten|a\s+few|half\s+a)(?:\s+|-))",
                r"(?:seconds?|secs?|s)",
            );
            Regex::new(&format!(
                r"(?ix)^(?:please\s+)?(?:actually\s+)?
                    ((?:wait|sleep|pause|delay)(?:\s+for)?\s+{duration}
                      |{duration}\s+(?:pause|delay|wait))$"
            ))
            .expect("static timed pause phrase")
        });
        let query = query.trim_end_matches(['.', '!', '?']).trim_end();
        let phrase = PAUSE.captures(query)?.get(1)?.as_str();
        return Some((TIMER_VERBS, "seconds", compact_phrase(phrase)));
    }
    static REQUESTS: LazyLock<[(Regex, &str, &str); 3]> = LazyLock::new(|| {
        let phrase = |pattern: &str| {
            Regex::new(&format!(
                r"^(?:请|請)?(?:帮我|幫我|给我|給我)?(?:{pattern})(?:吧|一下)?$"
            ))
            .expect("static discovery phrase")
        };
        [
            (
                phrase(concat!(
                    r"(?:打开|打開|访问|訪問|浏览|瀏覽|查看|读取|讀取|抓取|获取|獲取|fetch|open)",
                    r"(?:一下)?(?:这个|這個|该|該)?",
                    r"(?:网页|網頁|网址|網址|链接|連結|url)",
                    r"(?:的?(?:内容|內容|正文))?",
                )),
                "fetch",
                "url",
            ),
            (
                phrase(concat!(
                    r"(?:读取|讀取|读|讀|查看|查询|查詢|显示|顯示|read|show)?",
                    r"(?:一下)?(?:当前|當前|本次|本)?",
                    r"(?:会话|會話|对话|對話|session)的?",
                    r"(?:笔记|筆記|notes?)",
                )),
                "session",
                "notes",
            ),
            (
                phrase(concat!(
                    r"(?:实际|實際)?(?:等|等待|等候|暂停|暫停|停顿|停頓|休眠|延迟|延遲|延时|延時|",
                    r"sleep|wait|pause|delay)(?:一下)?[，,]?",
                    r"(?:[0-9]+(?:\.[0-9]+)?|半|[几幾数數一二两兩三四五六七八九十百]+)",
                    r"(?:秒[钟鐘]?|seconds?|secs?|s)",
                )),
                TIMER_VERBS,
                "seconds",
            ),
        ]
    });
    let mut phrase = compact_phrase(query);
    phrase.truncate(phrase.trim_end_matches(['。', '！', '？', '!', '?']).len());
    REQUESTS
        .iter()
        .find(|(pattern, _, _)| pattern.is_match(&phrase))
        .map(|&(_, first, second)| (first, second, phrase))
}

fn default_tool_search_text(schema: &ToolSchema) -> String {
    let mut parts = Vec::new();
    push_search_part(&mut parts, &schema.function.name);
    push_search_part(&mut parts, &schema.function.name.replace('_', " "));
    push_search_part(&mut parts, &schema.function.description);
    append_schema_search_text(&schema.function.parameters, &mut parts);
    parts.join(" ")
}

fn append_schema_search_text(schema: &Value, parts: &mut Vec<String>) {
    if let Some(description) = schema.get("description").and_then(Value::as_str) {
        push_search_part(parts, description);
    }
    if let Some(properties) = schema.get("properties").and_then(Value::as_object) {
        for (name, schema) in properties {
            push_search_part(parts, name);
            append_schema_search_text(schema, parts);
        }
    }
    if let Some(items) = schema.get("items") {
        append_schema_search_text(items, parts);
    }
    if let Some(variants) = schema.get("anyOf").and_then(Value::as_array) {
        for variant in variants {
            append_schema_search_text(variant, parts);
        }
    }
}

fn push_search_part(parts: &mut Vec<String>, part: &str) {
    let part = part.trim();
    if !part.is_empty() {
        parts.push(part.to_string());
    }
}

#[cfg(test)]
#[path = "tool_search_tests.rs"]
mod tests;

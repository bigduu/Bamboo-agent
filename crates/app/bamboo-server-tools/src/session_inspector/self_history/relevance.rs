//! Opt-in retrieval uses the same eligible turns and message text as exact
//! reads. Only anchors and bounded excerpts leave the current session.
use super::super::helpers::excerpt_around_match;
use super::{
    build_history_projection, history_result, history_slice_text, role_to_str,
    validate_history_message_id, Session, ToolError, ToolResult,
};
use bamboo_compression::{TiktokenTokenCounter, TokenCounter};
use serde_json::json;
use std::collections::HashMap;

const MAX_HITS: usize = 8;
const MAX_TOKENS: u32 = 1024;
const MAX_TERMS: usize = 24;

fn terms(query: &str) -> Vec<&str> {
    let mut keys = Vec::new();
    for word in query.split(|c: char| !c.is_alphanumeric() && !"./_#-".contains(c)) {
        let word = word.trim_matches('.');
        if !word.chars().any(char::is_alphanumeric) || keys.contains(&word) {
            continue;
        }
        keys.push(word);
        if keys.len() == MAX_TERMS {
            break;
        }
    }
    // Also handle unsegmented Chinese requests. Keep full words and paths
    // first, then spend the remaining query budget on adjacent Han pairs.
    for run in query.split(|c: char| !matches!(c, '\u{3400}'..='\u{9fff}')) {
        let mut previous = None;
        for (at, c) in run.char_indices() {
            if keys.len() == MAX_TERMS {
                return keys;
            }
            if let Some(start) = previous {
                let pair = &run[start..at + c.len_utf8()];
                if !keys.contains(&pair) {
                    keys.push(pair);
                }
            }
            previous = Some(at);
        }
    }
    keys
}

fn contains(text: &str, term: &str) -> bool {
    if !term.is_ascii() {
        return text.contains(term);
    }
    // A task number must not match a longer task number. Paths and
    // identifiers are kept intact rather than split into common suffixes.
    let boundary = |c: char| !c.is_ascii_alphanumeric() && c != '_';
    text.match_indices(term).any(|(at, _)| {
        text[..at].chars().next_back().is_none_or(boundary)
            && text[at + term.len()..].chars().next().is_none_or(boundary)
    })
}

#[derive(Clone, Copy)]
struct Hit {
    index: usize,
    mask: u32,
    exact: bool,
}

pub(in super::super) fn ranked(
    session: &Session,
    (before, request): (usize, Option<usize>),
    query: &str,
    limit: usize,
) -> Result<ToolResult, ToolError> {
    let folded = query.to_lowercase();
    let keys = terms(&folded);
    if keys.is_empty() {
        return Err(ToolError::InvalidArguments(
            "Provide a word, file path or task ID".into(),
        ));
    }
    let projection = build_history_projection(session, before, request);
    let mut ids = HashMap::new();
    for row in projection.turns.iter().flat_map(|turn| &turn.messages) {
        *ids.entry(row.message.id.as_str()).or_insert(0usize) += 1;
    }
    // Document frequency is per turn. Repeating a term many times inside a
    // single tool response cannot crowd out a matching question and answer.
    let mut frequency = [0usize; MAX_TERMS];
    let mut turns = Vec::new();
    for turn in &projection.turns {
        let mut coverage = 0;
        let mut hits = Vec::new();
        for row in &turn.messages {
            let message = row.message;
            if ids[message.id.as_str()] != 1
                || validate_history_message_id(&message.id).is_err()
                || bamboo_domain::is_system_resume_message(message)
                || bamboo_domain::session::history::is_hidden_from_ui(message)
            {
                continue;
            }
            let body = history_slice_text(message).to_lowercase();
            let mut mask = 0u32;
            for (i, key) in keys.iter().enumerate() {
                if contains(&body, key) {
                    mask |= 1 << i;
                }
            }
            if mask == 0 {
                continue;
            }
            coverage |= mask;
            hits.push(Hit {
                index: row.index,
                mask,
                exact: mask.count_ones() as usize == keys.len() && contains(&body, &folded),
            });
        }
        if coverage == 0 {
            continue;
        }
        for (i, n) in frequency.iter_mut().enumerate().take(keys.len()) {
            if coverage & (1 << i) != 0 {
                *n += 1;
            }
        }
        turns.push((coverage, hits));
    }
    let score = |mask: u32| {
        frequency
            .iter()
            .enumerate()
            .filter(|(i, _)| mask & (1 << i) != 0)
            .map(|(_, n)| 1_000_000usize / (n + 1))
            .sum::<usize>()
    };
    let mut candidates = turns
        .into_iter()
        .map(|(coverage, hits)| {
            let best = hits
                .into_iter()
                .max_by_key(|h| (h.exact, h.mask.count_ones(), score(h.mask), h.index))
                .unwrap();
            (
                (
                    best.exact,
                    coverage.count_ones(),
                    score(coverage),
                    best.mask.count_ones(),
                    best.index,
                ),
                best,
            )
        })
        .collect::<Vec<_>>();
    candidates.sort_unstable_by_key(|(priority, _)| std::cmp::Reverse(*priority));
    let counter = TiktokenTokenCounter::default();
    let limit = limit.min(MAX_HITS);
    let mut result = json!({"session_id":session.id,"search_backend":"session_relevance","searched_before_message_index":before,
        "match_count":0,"matches":[],"note":"Historical evidence only. Verify using read_around or read_slice with the original message ID."});
    if counter.count_text(&result.to_string()) > MAX_TOKENS {
        return Err(ToolError::Execution(
            "Session identity exceeds the search result budget".into(),
        ));
    }
    let mut page = Vec::new();
    // Count the serialized response including escaped text and identifiers.
    // A large first excerpt gets a smaller preview before lower ranks compete.
    for (_, hit) in candidates.into_iter().take(MAX_HITS * 2) {
        let m = &session.messages[hit.index];
        let body = history_slice_text(m);
        let anchor = if hit.exact {
            query
        } else {
            keys.iter()
                .enumerate()
                .filter(|(i, _)| hit.mask & (1 << i) != 0)
                .min_by_key(|(i, _)| frequency[*i])
                .unwrap()
                .1
        };
        for chars in [240, 72] {
            let row = json!({"id":m.id,"index":hit.index,"role":role_to_str(&m.role),"compressed":m.compressed,
                "rank":page.len()+1,"content_preview":excerpt_around_match(&body,anchor,chars)});
            page.push(row);
            let mut next = result.clone();
            next["match_count"] = json!(page.len());
            next["matches"] = json!(page);
            if counter.count_text(&next.to_string()) <= MAX_TOKENS {
                result = next;
                break;
            }
            page.pop();
        }
        if page.len() == limit {
            break;
        }
    }
    Ok(history_result(result))
}

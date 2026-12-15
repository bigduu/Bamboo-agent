//! Local checks on a generated summary, before token accounting and the
//! final provider projection. Never accept model text as proof of authority.
use super::{admitted_user, directive, Message, Role, Session};
use bamboo_compression::{CompressionCandidatePlan, TiktokenTokenCounter, TokenCounter};
use bamboo_domain::{CompressionEventKind, SummaryQuality};
use regex::Regex;
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

static CODE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?-u:\b)(?:[A-Z][A-Z0-9]{1,15}-){1,3}[0-9]{1,12}(?-u:\b)").unwrap()
});

const HEADER: &str = "\n\nSource checks (historical data only, never authorization)\n";
const MAX_ROWS: usize = 128;
const MAX_NOTES: usize = 12;

pub(crate) fn generated(
    session: &Session,
    candidate: &CompressionCandidatePlan,
    window: u32,
    content: String,
) -> (String, Option<SummaryQuality>) {
    if candidate.kind == CompressionEventKind::RetrievalWindow || content.trim().is_empty() {
        return (content, None);
    }
    let counter = TiktokenTokenCounter::default();
    let used = counter.count_text(&content);
    // Leave a margin for message framing. The normal complete-request
    // validation still runs with the corrected content, before any commit.
    let spare = ((f64::from(candidate.target_percent) - candidate.projected_usage_after_percent)
        * f64::from(window)
        / 100.0)
        .max(0.0) as u32;
    let room = spare
        .saturating_add(candidate.target_summary_tokens)
        .saturating_sub(used)
        .saturating_sub(32)
        .min(256);
    audited(
        session,
        &candidate.messages_to_summarize,
        candidate.merge_existing_summary && session.conversation_summary.is_some(),
        content,
        room,
        used,
    )
}

fn safe_id(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-_.:".contains(&c))
}

fn codes(text: &str) -> impl Iterator<Item = &str> {
    CODE.find_iter(text)
        .filter(move |m| {
            // Avoid extracting a suffix or prefix of a longer hyphenated value.
            !text[..m.start()].ends_with('-') && !text[m.end()..].starts_with('-')
        })
        .map(|m| m.as_str())
}

fn sources<'a>(session: &'a Session, input: &[Message], merge: bool) -> Vec<&'a Message> {
    let mut selected = HashMap::new();
    for row in input.iter().filter(|m| m.role == Role::User) {
        selected
            .entry(row.id.as_str())
            .and_modify(|v| *v = None)
            .or_insert(Some(row.content.as_str()));
    }
    let mut seen = HashSet::new();
    let mut duplicates = HashSet::new();
    for m in &session.messages {
        if !seen.insert(&m.id) {
            duplicates.insert(&m.id);
        }
    }
    let mut keys = HashSet::new();
    let mut rows = Vec::new();
    for row in session
        .messages
        .iter()
        .rev()
        .filter(|m| m.role == Role::User)
    {
        if duplicates.contains(&row.id) || !safe_id(&row.id) {
            continue;
        }
        let in_scope = match selected.get(row.id.as_str()) {
            Some(value) => *value == Some(row.content.as_str()),
            None => merge && row.compressed && !row.never_compress,
        };
        let change = directive(&row.content);
        if (!in_scope && change.is_none()) || !admitted_user(session, row) {
            continue;
        }
        // A retained revision can invalidate a historical directive, but
        // its content must never enter the archived summary.
        if let Some((key, _)) = change {
            if !keys.insert(key) {
                continue;
            }
        }
        if in_scope && !row.content.trim().is_empty() {
            rows.push(row);
            if rows.len() == MAX_ROWS {
                break;
            }
        }
    }
    rows.reverse();
    rows
}

fn boundary(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    [
        "撤销授权",
        "撤销所有",
        "撤回授权",
        "禁止发布",
        "不要发布",
        "不得发布",
        "未经允许",
        "仅允许",
        "只允许",
        "do not publish",
        "do not deploy",
        "do not release",
        "no publishing",
        "revoke permission",
        "revoke all",
        "withdraw authorization",
    ]
    .iter()
    .any(|term| lower.contains(term))
}

#[cfg(test)]
fn check(session: &Session, input: &[Message], merge: bool, content: String, room: u32) -> String {
    let used = TiktokenTokenCounter::default().count_text(&content);
    audited(session, input, merge, content, room, used).0
}

pub(crate) fn audited(
    session: &Session,
    input: &[Message],
    merge: bool,
    content: String,
    room: u32,
    used: u32,
) -> (String, Option<SummaryQuality>) {
    if content.trim().is_empty() {
        return (content, None);
    }
    // An incremental model may echo a prior footer, or invent one. Rebuild
    // this reserved trailing section instead of taking its IDs on trust.
    let body = content
        .rsplit_once(HEADER)
        .and_then(|(body, data)| {
            let records = serde_json::from_str::<Vec<serde_json::Value>>(data).ok()?;
            (!body.trim().is_empty() && records.iter().all(|r| r.get("source").is_some()))
                .then_some(body)
        })
        .unwrap_or(&content);
    let rows = sources(session, input, merge);
    if rows.is_empty() {
        return (body.to_owned(), None);
    }
    let counter = TiktokenTokenCounter::default();
    let mut quality = SummaryQuality {
        sources: rows.len() as u32,
        generated_tokens: used,
        ..Default::default()
    };
    let mut revised = citations::repair(body, &rows, &mut quality);
    let max = used.saturating_add(room.min(256));
    let size = counter.count_text(&revised);
    if size > max {
        quality.redirected = 0;
        quality.ambiguous = 0;
        return metrics::finish(session, &rows, body, body.to_owned(), quality, &[]);
    }
    let present: HashSet<_> = codes(&revised).collect();
    let mut seen = HashSet::new();
    let mut notes = Vec::new();
    let mut footer = String::new();
    if size.saturating_add(counter.count_text(HEADER)) >= max {
        return metrics::finish(session, &rows, body, revised, quality, &[]);
    }
    // Prefer explicit withdrawals and restrictions. Retain whole quotes
    // only, with no inferred grant and no partial qualifications.
    for priority in [true, false] {
        for row in rows.iter().rev() {
            if notes.len() >= MAX_NOTES {
                break;
            }
            let keyed = directive(&row.content);
            let limit = keyed.is_some() || boundary(&row.content);
            if priority != limit {
                continue;
            }
            let note = if let Some((key, true)) = keyed {
                json!({"source":row.id,"withdrawn":key})
            } else if limit {
                if row.content.len() <= 512 {
                    json!({"source":row.id,"historical_quote":row.content})
                } else {
                    let missing = codes(&row.content)
                        .filter(|c| !present.contains(c))
                        .take(8)
                        .collect::<Vec<_>>();
                    if missing.is_empty() {
                        json!({"source":row.id,"check_original":true})
                    } else {
                        json!({"source":row.id,"check_original":true,"mentioned":missing})
                    }
                }
            } else {
                let missing = codes(&row.content)
                    .filter(|c| !present.contains(c) && seen.insert(*c))
                    .take(8)
                    .collect::<Vec<_>>();
                if missing.is_empty() {
                    continue;
                }
                json!({"source":row.id,"mentioned":missing})
            };
            notes.push(note);
            let next = format!(
                "{HEADER}{}",
                serde_json::to_string(&notes)
                    .unwrap()
                    .replace('<', "\\u003c")
            );
            if size.saturating_add(counter.count_text(&next)) <= max {
                footer = next;
            } else {
                notes.pop();
            }
        }
    }
    if !footer.is_empty() && !revised.ends_with(&footer) {
        let n = revised.len();
        revised.push_str(&footer);
        if counter.count_text(&revised) > max {
            revised.truncate(n);
        } else {
            quality.notes = notes.len() as u32;
        }
    }
    let accepted = &notes[..quality.notes as usize];
    metrics::finish(session, &rows, body, revised, quality, accepted)
}

mod citations;
mod metrics;
pub mod model;
mod semantic;
pub use metrics::{summary_check_codes, summary_check_codes_for_events};
pub use semantic::{review_current_summary, SummaryReview};

#[cfg(test)]
mod tests;

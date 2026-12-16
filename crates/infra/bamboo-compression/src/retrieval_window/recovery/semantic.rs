//! Local reranking on lexical misses. Only the verified source turn can be
//! replayed. Search projections never become model messages.
use super::{
    plan, replay, visible_text, LogicalGroup, PreparedContext, Role, Session, TokenCounter,
};
use crate::minilm::{try_batch, DIM};
use std::time::Duration;

use super::MAX_SEMANTIC_SOURCES as MAX_SOURCES;
const MAX_ACTIVE: usize = 6;
const MAX_BYTES: usize = 1024;
const MIN_SIMILARITY: f32 = 0.55;
const MIN_MARGIN: f32 = 0.08;
static SLOT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);

/// A missing or busy local encoder is a normal miss in the engine. Offline
/// evaluation reports it separately so that a broken pack cannot look like
/// a successful negative example.
#[derive(Debug, thiserror::Error)]
#[error("local MiniLM unavailable, busy or timed out")]
pub struct Unavailable;

/// Same authority and final wire checks as recover_archived_turn. Never try
/// another match if the lexical winner could not be admitted.
pub async fn recover_with_semantics(
    session: &Session,
    prepared: &PreparedContext,
    allowance: u32,
    counter: &dyn TokenCounter,
) -> Result<Option<PreparedContext>, Unavailable> {
    let Some(plan) = plan(session, prepared, allowance) else {
        return Ok(None);
    };
    let selected = if let Some(index) = plan.lexical {
        Some(index)
    } else {
        let Some(batch) = Batch::new(&plan.groups, prepared) else {
            return Ok(None);
        };
        // Hold admission inside the worker even if the parent round is
        // cancelled. A timed-out inference cannot build a queue of retries.
        let permit = SLOT.try_acquire().map_err(|_| Unavailable)?;
        let work = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let vectors = try_batch(&batch.texts).ok_or(Unavailable)?;
            batch.select(&vectors)
        });
        tokio::time::timeout(Duration::from_millis(1200), work)
            .await
            .map_err(|_| Unavailable)?
            .map_err(|_| Unavailable)??
    };
    Ok(selected
        .and_then(|index| replay(&plan.groups[index], session, prepared, allowance, counter)))
}

struct Source {
    // None denotes a visible competitor, which may veto but never win.
    group: Option<usize>,
    full: usize,
    subject: Option<usize>,
}

struct Batch {
    texts: Vec<String>,
    sources: Vec<Source>,
}

impl Batch {
    fn new(groups: &[LogicalGroup<'_>], prepared: &PreparedContext) -> Option<Self> {
        let request = prepared
            .messages
            .iter()
            .rev()
            .find(|m| m.role == Role::User)?;
        let query = request.content.trim();
        if query.is_empty() || query.len() > 512 {
            return None;
        }
        let mut batch = Self {
            texts: vec![query.to_owned()],
            sources: Vec::new(),
        };
        for (index, group) in groups.iter().enumerate() {
            for row in group.messages.iter().rev() {
                if batch.sources.len() == MAX_SOURCES {
                    break;
                }
                if matches!(row.message.role, Role::User | Role::Tool) {
                    batch.add(Some(index), &row.message.content);
                }
            }
            if batch.sources.len() == MAX_SOURCES {
                break;
            }
        }
        if batch.sources.is_empty() {
            return None;
        }
        for row in prepared
            .messages
            .iter()
            .rev()
            .filter(|row| row.role != Role::System && row.id != request.id && visible_text(row))
            .take(MAX_ACTIVE)
        {
            batch.add(None, &row.content);
        }
        Some(batch)
    }

    fn add(&mut self, group: Option<usize>, content: &str) {
        let text = content[..content.floor_char_boundary(MAX_BYTES)].trim();
        if text.is_empty() {
            return;
        }
        let full = self.texts.len();
        self.texts.push(text.to_owned());
        let subject = subject_question(text).map(|question| {
            self.texts.push(question);
            self.texts.len() - 1
        });
        self.sources.push(Source {
            group,
            full,
            subject,
        });
    }

    fn select(&self, vectors: &[[f32; DIM]]) -> Result<Option<usize>, Unavailable> {
        if vectors.len() != self.texts.len() {
            return Err(Unavailable);
        }
        let cosine = |i: usize, j: usize| {
            vectors[i]
                .iter()
                .zip(&vectors[j])
                .map(|(x, y)| x * y)
                .sum::<f32>()
        };
        let mut ranked = Vec::with_capacity(self.sources.len());
        for source in &self.sources {
            let full = cosine(0, source.full);
            let subject = source.subject.map(|i| cosine(0, i)).unwrap_or(full);
            if !full.is_finite() || !subject.is_finite() {
                return Err(Unavailable);
            }
            // A field name alone is insufficient support for a different fact.
            let score = if full >= 0.28 {
                full.max(subject)
            } else {
                full
            };
            ranked.push((source, score));
        }
        let Some(&(winner, score)) = ranked.iter().max_by(|a, b| a.1.total_cmp(&b.1)) else {
            return Ok(None);
        };
        let Some(index) = winner.group else {
            return Ok(None);
        };
        if score < MIN_SIMILARITY {
            return Ok(None);
        }
        // Competing versions can be much closer to each other than to a
        // paraphrased question. Compare the original records as well, even
        // when the winning score came from a derived subject.
        for (other, similarity) in ranked {
            if other.group == Some(index) {
                continue;
            }
            if score - similarity < MIN_MARGIN
                || (similarity >= 0.25 && cosine(winner.full, other.full) >= 0.52)
            {
                return Ok(None);
            }
        }
        // Dense similarity often treats different ticket and build identifiers
        // as interchangeable. Require their exact spelling on the source.
        let query = self.texts[0].to_lowercase();
        let evidence = self.texts[winner.full].to_lowercase();
        if asks_when(&query) && !has_time_reference(&evidence) {
            return Ok(None);
        }
        for key in query.split(|c: char| !c.is_ascii_alphanumeric() && !"#./_-".contains(c)) {
            let key = key.trim_matches('.');
            if key.bytes().any(|c| c.is_ascii_digit())
                && !crate::history_terms::contains(&evidence, key)
            {
                return Ok(None);
            }
        }
        Ok(Some(index))
    }
}

// Compare a question to the subject of a short key/value assertion as
// well as the full value. A leading Latin label stays in the original.
fn subject_question(text: &str) -> Option<String> {
    let line = text.lines().next()?;
    if line.contains("://") {
        return None;
    }
    let (key, value) = line
        .split_once(['为', '是', '：', ':', '='])
        .or_else(|| line.split_once(" is "))
        .or_else(|| line.split_once(" are "))?;
    let key = key.trim();
    if value.trim().is_empty() || !(4..=64).contains(&key.chars().count()) {
        return None;
    }
    if let Some(at) = key.find(|c| matches!(c, '\u{3400}'..='\u{9fff}')) {
        let name = &key[at..];
        return (name.chars().count() >= 4).then(|| format!("{name}是什么？"));
    }
    Some(format!("What is {key}?"))
}

// Topic similarity does not distinguish a release date from a release
// requirement. For explicit time questions insist on a temporal cue.
fn asks_when(query: &str) -> bool {
    crate::history_terms::contains(query, "when")
        || [
            "what time",
            "what date",
            "什么时候",
            "何时",
            "几时",
            "几点",
            "哪天",
            "哪一天",
        ]
        .iter()
        .any(|s| query.contains(s))
}

fn has_time_reference(text: &str) -> bool {
    [
        "年", "月", "日", "周", "天", "小时", "分钟", "点钟", "早上", "下午", "晚上", "明早",
    ]
    .iter()
    .any(|s| text.contains(s))
        || text.split(|c: char| !c.is_ascii_alphabetic()).any(|word| {
            matches!(
                word,
                "today"
                    | "yesterday"
                    | "tomorrow"
                    | "noon"
                    | "midnight"
                    | "hour"
                    | "hours"
                    | "minutes"
                    | "week"
                    | "weeks"
                    | "days"
                    | "month"
                    | "year"
                    | "monday"
                    | "tuesday"
                    | "wednesday"
                    | "thursday"
                    | "friday"
                    | "saturday"
                    | "sunday"
                    | "january"
                    | "february"
                    | "march"
                    | "april"
                    | "june"
                    | "july"
                    | "august"
                    | "september"
                    | "october"
                    | "november"
                    | "december"
            ) || (word == "may" && text.bytes().any(|b| b.is_ascii_digit()))
        })
        || text.as_bytes().windows(3).any(|w| {
            w[0].is_ascii_digit() && matches!(w[1], b':' | b'-' | b'/') && w[2].is_ascii_digit()
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vector(x: f32, axis: usize) -> [f32; DIM] {
        let mut row = [0.; DIM];
        row[0] = x;
        row[axis] = (1. - x * x).sqrt();
        row
    }

    fn batch(query: &str, text: &str) -> Batch {
        let mut b = Batch {
            texts: vec![query.into()],
            sources: Vec::new(),
        };
        b.add(Some(0), text);
        b
    }

    #[test]
    fn field_projection_is_only_a_ranking_hint() {
        let b = batch(
            "那个工程达到什么条件才能发布？",
            "Acme 青云项目的上线验收标准为完成两次同步。",
        );
        assert_eq!(b.texts[2], "青云项目的上线验收标准是什么？");
        let q = vector(1., 1);
        assert_eq!(
            b.select(&[q, vector(0.35, 1), vector(0.7, 2)]).unwrap(),
            Some(0)
        );
        assert_eq!(
            b.select(&[q, vector(0.1, 1), vector(0.7, 2)]).unwrap(),
            None
        );
        assert!(b.select(&[q]).is_err());
        assert!(b.select(&[q, vector(f32::NAN, 1), q]).is_err());
        assert!(subject_question("https://example.org").is_none());
    }

    #[test]
    fn ambiguity_corrections_and_visible_competitors_veto_replay() {
        let q = vector(1., 1);
        let mut b = batch("How can I restore it?", "Revert to the last snapshot.");
        b.add(Some(1), "Roll back the previous change.");
        assert_eq!(
            b.select(&[q, vector(0.73, 1), vector(0.72, 2)]).unwrap(),
            None
        );
        assert_eq!(
            b.select(&[q, vector(0.73, 1), vector(0.32, 1)]).unwrap(),
            None
        );
        b.sources[1].group = None;
        assert_eq!(
            b.select(&[q, vector(0.73, 1), vector(0.91, 2)]).unwrap(),
            None
        );
        assert_eq!(
            b.select(&[q, vector(0.73, 1), vector(0.31, 2)]).unwrap(),
            Some(0)
        );
        b.sources[1].group = Some(0);
        assert_eq!(
            b.select(&[q, vector(0.73, 1), vector(0.72, 2)]).unwrap(),
            Some(0)
        );
    }

    #[test]
    fn identifiers_and_explicit_time_questions_need_literal_support() {
        let q = vector(1., 1);
        for (question, source, expected) in [
            ("Explain task-41", "Check task-410", None),
            ("Explain task-41", "Check task-41", Some(0)),
            ("什么时候发布？", "两次验收后发布", None),
            ("When can we ship?", "We may ship after approval", None),
            ("When can we ship?", "We ship next Thursday", Some(0)),
        ] {
            assert_eq!(batch(question, source).select(&[q, q]).unwrap(), expected);
        }
    }
}

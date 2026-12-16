//! Local reranking on lexical misses. Only the verified source turn can be
//! replayed. Search projections never become model messages.
use super::{
    plan, replay, visible_text, LogicalGroup, PreparedContext, Role, Session, TokenCounter,
};
use crate::minilm::{try_batch, DIM};
use std::time::Duration;

use super::MAX_SEMANTIC_SOURCES as MAX_SOURCES;
mod signals;
use signals::{identifier_tokens, subject_question, supports_quantity, time_conflict};
const MAX_ACTIVE: usize = 6;
const MAX_BYTES: usize = 1024;
const MIN_SIMILARITY: f32 = 0.55;
const MIN_MARGIN: f32 = 0.08;
static SLOT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);

/// A missing or busy local encoder is a normal miss in the engine. Offline
/// evaluation reports it separately so that a broken pack cannot look like
/// a successful negative example.
#[derive(Debug, thiserror::Error, Clone, Copy, PartialEq, Eq)]
#[error("local MiniLM unavailable, busy or timed out")]
pub struct Unavailable;

/// Lives for one provider dispatch, including checkpoint repreparations.
/// Cache only the choice and a fingerprint, never text, vectors or permission.
#[derive(Default)]
pub struct SemanticRecovery {
    choice: tokio::sync::OnceCell<(String, Result<Option<usize>, Unavailable>)>,
}

impl SemanticRecovery {
    async fn decide(
        &self,
        key: String,
        infer: impl std::future::Future<Output = Result<Option<usize>, Unavailable>>,
    ) -> Result<Option<usize>, Unavailable> {
        let (original, choice) = self
            .choice
            .get_or_init(|| async { (key.clone(), infer.await) })
            .await;
        if original == &key {
            *choice
        } else {
            Ok(None)
        }
    }

    /// Recheck the current source, lexical precedence and budget on every
    /// pass, even if the first semantic inference missed or was unavailable.
    pub async fn recover(
        &self,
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
            let ids: Vec<_> = plan.groups.iter().map(|g| &g.user_message_id).collect();
            let key = bamboo_domain::sha256_hex(
                &serde_json::to_vec(&(
                    &session.id,
                    session.compression_events.last().map(|event| &event.id),
                    ids,
                    &batch,
                ))
                .map_err(|_| Unavailable)?,
            );
            self.decide(key, batch.infer()).await?
        };
        Ok(selected
            .and_then(|index| replay(&plan.groups[index], session, prepared, allowance, counter)))
    }
}

#[derive(serde::Serialize)]
struct Source {
    // None denotes a visible competitor, which may veto but never win.
    group: Option<usize>,
    full: usize,
    subject: Option<usize>,
}

#[derive(serde::Serialize)]
struct Batch {
    texts: Vec<String>,
    sources: Vec<Source>,
}

impl Batch {
    async fn infer(self) -> Result<Option<usize>, Unavailable> {
        // The worker keeps its permit even when the parent times out.
        let permit = SLOT.try_acquire().map_err(|_| Unavailable)?;
        let work = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let vectors = try_batch(&self.texts).ok_or(Unavailable)?;
            self.select(&vectors)
        });
        tokio::time::timeout(Duration::from_millis(1200), work)
            .await
            .map_err(|_| Unavailable)?
            .map_err(|_| Unavailable)?
    }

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
        let query = self.texts[0].to_lowercase();
        let evidence = self.texts[winner.full].to_lowercase();
        // A duration or amount with an explicit value is independently
        // checkable. Require direct support from the full text and widen
        // the margin before accepting a weaker match for these questions.
        let margin = if score >= MIN_SIMILARITY {
            MIN_MARGIN
        } else if cosine(0, winner.full) >= 0.45 && supports_quantity(&query, &evidence) {
            0.12
        } else {
            return Ok(None);
        };
        if time_conflict(&query, &evidence, score) {
            return Ok(None);
        }
        // Competing versions can be much closer to each other than to a
        // paraphrased question. Compare the original records as well, even
        // when the winning score came from a derived subject.
        for (other, similarity) in ranked {
            if other.group == Some(index) {
                continue;
            }
            if score - similarity < margin
                || (similarity >= 0.25 && cosine(winner.full, other.full) >= 0.52)
            {
                return Ok(None);
            }
        }
        // Dense similarity often treats different ticket and build identifiers
        // as interchangeable. Require their exact spelling on the source.
        for key in identifier_tokens(&query) {
            if key.bytes().any(|c| c.is_ascii_digit())
                && !identifier_tokens(&evidence).any(|token| token == key)
            {
                return Ok(None);
            }
        }
        Ok(Some(index))
    }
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

    #[tokio::test]
    async fn checkpoint_repreparation_freezes_hits_misses_and_unavailability() {
        for first in [Ok(Some(1)), Ok(None), Err(Unavailable)] {
            let round = SemanticRecovery::default();
            assert_eq!(round.decide("a".into(), async { first }).await, first);
            for next in [Err(Unavailable), Ok(Some(0))] {
                assert_eq!(round.decide("a".into(), async { next }).await, first);
            }
            assert_eq!(
                round
                    .decide("changed".into(), async { panic!("second inference") })
                    .await,
                Ok(None)
            );
        }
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
    fn weaker_matches_need_a_value_of_the_requested_kind_and_a_wider_margin() {
        let q = vector(1., 1);
        let mut b = batch(
            "How long do keys last?",
            "Credentials expire after 48 hours",
        );
        assert_eq!(b.select(&[q, vector(0.49, 1)]).unwrap(), Some(0));
        b.add(Some(1), "Paid accounts can renew.");
        assert_eq!(
            b.select(&[q, vector(0.49, 1), vector(0.39, 2)]).unwrap(),
            None
        );
        for (question, source, expected) in [
            ("How long do keys last?", "Costs 48 dollars", None),
            (
                "How many days?",
                "Published on the first business day",
                None,
            ),
            (
                "How long?",
                "v2 credentials expire after several days",
                None,
            ),
            ("Which status code?", "Plan 480 has a limit.", None),
            (
                "Which status code?",
                "The gateway returned HTTP 429.",
                Some(0),
            ),
            ("How long?", "Links expire in forty-eight hours.", Some(0)),
            ("一共几次？", "共重发三次", Some(0)),
        ] {
            assert_eq!(
                batch(question, source)
                    .select(&[q, vector(0.49, 1)])
                    .unwrap(),
                expected
            );
        }
    }

    #[test]
    fn identifiers_and_explicit_time_questions_need_literal_support() {
        let q = vector(1., 1);
        for (question, source, expected) in [
            ("Explain task-41", "Check task-410", None),
            ("Check v1.2", "See v1.2.3", None),
            ("Check v1.2", "See v1.2.", Some(0)),
            ("Explain task-41", "Check task-41", Some(0)),
            ("什么时候发布？", "两次验收后发布", None),
            ("几点发布？", "明天发布", None),
            ("几点发布？", "下午三点发布", Some(0)),
            ("What time is lunch?", "We eat at 1 pm.", Some(0)),
            ("When can we ship?", "We may ship after approval", None),
            ("When can we ship?", "We ship next Thursday", Some(0)),
        ] {
            assert_eq!(batch(question, source).select(&[q, q]).unwrap(), expected);
        }
    }
}

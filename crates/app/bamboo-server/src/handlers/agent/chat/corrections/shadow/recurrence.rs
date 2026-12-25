//! Compare a chosen correction with independent attempts in saved conversations.
//! No provider calls, lesson writes or background discovery.
use super::{
    candidate, owner_authorized, replay, resolve, saved_preview, AppState, CorrectionError,
    Resolved,
};
use actix_web::{http::StatusCode, web, HttpRequest, HttpResponse};
use bamboo_domain::{FinalReplyTurnStats, Message};
use bamboo_memory::memory_store::shadow::{exchanges, Turn};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

mod native;

#[derive(Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Metric {
    #[default]
    JsonFence,
    TestFailure,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Selection {
    revision: String,
    sessions: Vec<String>,
    #[serde(default)]
    metric: Metric,
}

#[derive(Default, Serialize)]
struct Period {
    evaluated: usize,
    fenced: usize,
    malformed: usize,
    abstained: usize,
    fence_rate: Option<f64>,
}

impl Period {
    fn record(&mut self, turn: &Turn<'_>) {
        match replay(&turn.request.content, &turn.reply.content) {
            None => self.abstained += 1,
            Some((raw, repairable)) => {
                // Use the same denominator as single-session shadow replay.
                self.evaluated += 1;
                self.malformed += usize::from(!repairable);
                self.fenced += usize::from(!raw && repairable);
                self.fence_rate = Some(self.fenced as f64 / self.evaluated as f64);
            }
        }
    }
}

#[derive(Default, Serialize)]
struct Comparison<P> {
    sessions: usize,
    before: P,
    after: P,
    overlapping: usize,
    corrections: usize,
    training_turns: usize,
}

fn completed(reply: &Message) -> Option<DateTime<Utc>> {
    let value = reply
        .metadata
        .as_ref()?
        .get(FinalReplyTurnStats::METADATA_KEY)?;
    let stats = FinalReplyTurnStats::deserialize(value).ok()?;
    (stats.completed_at >= reply.created_at).then_some(stats.completed_at)
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Interval {
    start: DateTime<Utc>,
    end: DateTime<Utc>,
}

impl Interval {
    fn anchor(view: &Resolved, selection: &Selection) -> Option<Self> {
        let saved = saved_preview(view)?;
        if !view.registered || saved.revision != selection.revision {
            return None;
        }
        Self::from_pair(view, saved.correction_start)
    }

    fn from_pair(view: &Resolved, index: usize) -> Option<Self> {
        let snapshot = exchanges(&view.session)?;
        let pair = snapshot
            .turns
            .windows(2)
            .find(|p| p[0].start == index && p[0].end == p[1].start)?;
        let start = pair[0].request.created_at;
        let original = completed(pair[0].reply)?;
        let correction = pair[1].request.created_at;
        let end = completed(pair[1].reply)?;
        (start <= original && original < correction && correction <= end)
            .then_some(Self { start, end })
    }
}

// Each metric defines its own admissible evidence and denominator. Both
// share peer selection, timing, duplicate rejection and snapshot rechecks.
trait Study: Sized + Send + Sync + Eq + 'static {
    type Evidence: Send + Eq + 'static;
    type Counts: Default + Serialize + Send + 'static;

    async fn load(
        state: &AppState,
        id: &str,
    ) -> Result<(Resolved, Self::Evidence), CorrectionError>;

    fn anchor(
        view: &Resolved,
        selection: &Selection,
        evidence: &Self::Evidence,
    ) -> Option<(Interval, Self)>;

    fn training(
        view: &Resolved,
        turns: &[Turn<'_>],
        evidence: &Self::Evidence,
    ) -> Option<HashSet<usize>>;

    fn record(&self, counts: &mut Self::Counts, turn: &Turn<'_>, evidence: &Self::Evidence);
}

#[derive(PartialEq, Eq)]
struct JsonFence;

impl Study for JsonFence {
    type Evidence = ();
    type Counts = Period;

    async fn load(state: &AppState, id: &str) -> Result<(Resolved, ()), CorrectionError> {
        Ok((resolve(state, id).await?, ()))
    }

    fn anchor(view: &Resolved, selection: &Selection, _: &()) -> Option<(Interval, Self)> {
        Some((Interval::anchor(view, selection)?, Self))
    }

    fn training(_: &Resolved, turns: &[Turn<'_>], _: &()) -> Option<HashSet<usize>> {
        Some(
            turns
                .windows(2)
                .filter_map(|pair| {
                    let (first, repair) = (&pair[0], &pair[1]);
                    (first.end == repair.start
                        && candidate(
                            &first.request.content,
                            &first.reply.content,
                            &repair.request.content,
                            &repair.reply.content,
                        )
                        .is_some())
                    .then_some(repair.start)
                })
                .collect(),
        )
    }

    fn record(&self, counts: &mut Period, turn: &Turn<'_>, _: &()) {
        counts.record(turn);
    }
}

impl<P> Comparison<P> {
    fn include<S: Study<Counts = P>>(
        &mut self,
        view: &Resolved,
        interval: &Interval,
        seen: &mut HashSet<String>,
        study: &S,
        evidence: &S::Evidence,
    ) -> Option<String> {
        let snapshot = exchanges(&view.session)?;
        self.sessions += 1;
        // Remove the same training pairs as shadow replay. A follow-up
        // queued before completion cannot confirm an observed error.
        let mut training = HashSet::new();
        let repaired = S::training(view, &snapshot.turns, evidence)?;
        for pair in snapshot.turns.windows(2) {
            let (first, repair) = (&pair[0], &pair[1]);
            if repaired.contains(&repair.start) {
                if completed(first.reply)? >= repair.request.created_at {
                    return None;
                }
                training.insert(first.start);
                training.insert(repair.start);
                self.corrections += 1;
            }
        }
        self.training_turns += training.len();
        for turn in &snapshot.turns {
            if !seen.insert(turn.request.id.clone()) || !seen.insert(turn.reply.id.clone()) {
                return None;
            }
            let start = turn.request.created_at;
            let end = completed(turn.reply)?;
            if end < start {
                return None;
            }
            if training.contains(&turn.start) {
                continue;
            }
            if end < interval.start {
                study.record(&mut self.before, turn, evidence);
            } else if start > interval.end {
                study.record(&mut self.after, turn, evidence);
            } else {
                self.overlapping += 1;
            }
        }
        Some(snapshot.revision)
    }
}

async fn measure<S: Study>(
    state: &AppState,
    id: &str,
    selection: &Selection,
) -> Result<Comparison<S::Counts>, CorrectionError> {
    let mut ids = HashSet::from([id]);
    if !(1..=8).contains(&selection.sessions.len())
        || selection.sessions.iter().any(|s| {
            s.is_empty()
                || s.len() > 256
                || s.trim() != s
                || s.contains(['/', '\\', '\0'])
                || s == "."
                || s.contains("..")
                || !ids.insert(s.as_str())
        })
    {
        return Err(CorrectionError::Stale);
    }
    let (anchor, source) = S::load(state, id).await?;
    let (interval, study) = S::anchor(&anchor, selection, &source).ok_or(CorrectionError::Stale)?;
    let study = std::sync::Arc::new(study);
    let mut seen = anchor
        .session
        .messages
        .iter()
        .map(|m| m.id.clone())
        .collect();
    let mut report = Comparison::default();
    let same_scope = |view: &Resolved| {
        view.registered
            && view.session.project_id_meta() == anchor.session.project_id_meta()
            && view.section == anchor.section
            && view.workspace == anchor.workspace
    };
    let mut revisions = Vec::with_capacity(selection.sessions.len());
    for other in &selection.sessions {
        let (view, evidence) = S::load(state, other).await?;
        if !same_scope(&view) {
            return Err(CorrectionError::Stale);
        }
        // Large snapshots are parsed and fingerprinted off the HTTP worker.
        let study = study.clone();
        let (updated, ids, revision) = tokio::task::spawn_blocking(move || {
            let revision =
                report.include(&view, &interval, &mut seen, study.as_ref(), &evidence)?;
            Some((report, seen, (revision, evidence)))
        })
        .await
        .map_err(|_| CorrectionError::Unavailable)?
        .ok_or(CorrectionError::Stale)?;
        report = updated;
        seen = ids;
        revisions.push(revision);
    }
    // Keep only digests between passes. Never return partial counts after
    // a peer changed scope, reset its conversation or edited its evidence.
    for (other, (revision, prior)) in selection.sessions.iter().zip(revisions) {
        let (view, evidence) = S::load(state, other).await?;
        if !same_scope(&view)
            || evidence != prior
            || !tokio::task::spawn_blocking(move || {
                exchanges(&view.session).is_some_and(|s| s.revision == revision)
            })
            .await
            .map_err(|_| CorrectionError::Unavailable)?
        {
            return Err(CorrectionError::Stale);
        }
    }
    let (current, latest) = S::load(state, id).await?;
    if !current.registered
        || current.workspace != anchor.workspace
        || latest != source
        || S::anchor(&current, selection, &latest)
            .is_none_or(|(window, rule)| window != interval || rule != *study)
    {
        return Err(CorrectionError::Stale);
    }
    Ok(report)
}

pub(crate) async fn compare(
    state: web::Data<AppState>,
    request: HttpRequest,
    id: web::Path<String>,
    selection: web::Json<Selection>,
) -> HttpResponse {
    if !owner_authorized(&state, &request).await {
        return crate::error::json_error(
            StatusCode::UNAUTHORIZED,
            "Host owner authentication required",
        );
    }
    match selection.metric {
        Metric::JsonFence => respond(measure::<JsonFence>(&state, &id, &selection).await),
        Metric::TestFailure => {
            respond(measure::<native::Regression>(&state, &id, &selection).await)
        }
    }
}

fn respond(result: Result<impl Serialize, CorrectionError>) -> HttpResponse {
    match result {
        Ok(report) => HttpResponse::Ok()
            .insert_header(("Cache-Control", "no-store"))
            .json(report),
        Err(error) => error.response(),
    }
}

#[cfg(test)]
mod tests;

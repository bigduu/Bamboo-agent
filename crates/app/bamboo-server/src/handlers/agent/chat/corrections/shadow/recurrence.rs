//! Count the same JSON fence error on independent saved conversations.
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Selection {
    revision: String,
    sessions: Vec<String>,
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
struct Comparison {
    sessions: usize,
    before: Period,
    after: Period,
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

#[derive(Clone, Copy)]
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
        let snapshot = exchanges(&view.session)?;
        let pair = snapshot
            .turns
            .windows(2)
            .find(|p| p[0].start == saved.correction_start)?;
        let start = pair[0].request.created_at;
        let original = completed(pair[0].reply)?;
        let correction = pair[1].request.created_at;
        let end = completed(pair[1].reply)?;
        (start <= original && original < correction && correction <= end)
            .then_some(Self { start, end })
    }
}

impl Comparison {
    fn include(
        &mut self,
        view: &Resolved,
        interval: &Interval,
        seen: &mut HashSet<String>,
    ) -> Option<String> {
        let snapshot = exchanges(&view.session)?;
        self.sessions += 1;
        // Remove the same training pairs as shadow replay. A follow-up
        // queued before completion cannot confirm an observed error.
        let mut training = HashSet::new();
        for pair in snapshot.turns.windows(2) {
            let (first, repair) = (&pair[0], &pair[1]);
            if first.end == repair.start
                && candidate(
                    &first.request.content,
                    &first.reply.content,
                    &repair.request.content,
                    &repair.reply.content,
                )
                .is_some()
            {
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
                self.before.record(turn);
            } else if start > interval.end {
                self.after.record(turn);
            } else {
                self.overlapping += 1;
            }
        }
        Some(snapshot.revision)
    }
}

async fn measure(
    state: &AppState,
    id: &str,
    selection: &Selection,
) -> Result<Comparison, CorrectionError> {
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
    let anchor = resolve(state, id).await?;
    let interval = Interval::anchor(&anchor, selection).ok_or(CorrectionError::Stale)?;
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
        let view = resolve(state, other).await?;
        if !same_scope(&view) {
            return Err(CorrectionError::Stale);
        }
        // Large snapshots are parsed and fingerprinted off the HTTP worker.
        let (updated, ids, revision) = tokio::task::spawn_blocking(move || {
            let revision = report.include(&view, &interval, &mut seen)?;
            Some((report, seen, revision))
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
    for (other, revision) in selection.sessions.iter().zip(revisions) {
        let view = resolve(state, other).await?;
        if !same_scope(&view)
            || !tokio::task::spawn_blocking(move || {
                exchanges(&view.session).is_some_and(|s| s.revision == revision)
            })
            .await
            .map_err(|_| CorrectionError::Unavailable)?
        {
            return Err(CorrectionError::Stale);
        }
    }
    let current = resolve(state, id).await?;
    if !current.registered
        || current.workspace != anchor.workspace
        || saved_preview(&current).is_none_or(|saved| saved.revision != selection.revision)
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
    match measure(&state, &id, &selection).await {
        Ok(report) => HttpResponse::Ok()
            .insert_header(("Cache-Control", "no-store"))
            .json(report),
        Err(error) => error.response(),
    }
}

#[cfg(test)]
mod tests;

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
            Some((_, false)) => self.malformed += 1,
            Some((raw, true)) => {
                self.evaluated += 1;
                self.fenced += usize::from(!raw);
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
}

fn completed(reply: &Message) -> Option<DateTime<Utc>> {
    let value = reply
        .metadata
        .as_ref()?
        .get(FinalReplyTurnStats::METADATA_KEY)?;
    let stats = FinalReplyTurnStats::deserialize(value).ok()?;
    Some(stats.completed_at.max(reply.created_at))
}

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
        (start <= original && original <= correction && correction <= end)
            .then_some(Self { start, end })
    }
}

impl Comparison {
    fn include(
        &mut self,
        view: &Resolved,
        interval: &Interval,
        seen: &mut HashSet<String>,
    ) -> Option<()> {
        let snapshot = exchanges(&view.session)?;
        self.sessions += 1;
        let mut prior: Option<&Turn<'_>> = None;
        for turn in &snapshot.turns {
            if !seen.insert(turn.request.id.clone()) || !seen.insert(turn.reply.id.clone()) {
                return None;
            }
            // A repeated failure still counts even when the user fixed it.
            // Its repair response is not an independent attempt.
            let repair = prior.is_some_and(|p| {
                p.end == turn.start
                    && candidate(
                        &p.request.content,
                        &p.reply.content,
                        &turn.request.content,
                        &turn.reply.content,
                    )
                    .is_some()
            });
            prior = Some(turn);
            let start = turn.request.created_at;
            let end = completed(turn.reply)?;
            if end < start {
                return None;
            }
            if repair {
                self.corrections += 1;
            } else if end < interval.start {
                self.before.record(turn);
            } else if start > interval.end {
                self.after.record(turn);
            } else {
                self.overlapping += 1;
            }
        }
        Some(())
    }
}

async fn measure(
    state: &AppState,
    id: &str,
    selection: &Selection,
) -> Result<Comparison, CorrectionError> {
    let mut ids = HashSet::from([id]);
    if !(1..=8).contains(&selection.sessions.len())
        || selection
            .sessions
            .iter()
            .any(|s| s.trim().is_empty() || s.len() > 256 || !ids.insert(s.as_str()))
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
    for other in &selection.sessions {
        let view = resolve(state, other).await?;
        if !view.registered
            || view.session.project_id_meta() != anchor.session.project_id_meta()
            || view.section != anchor.section
            || view.session.workspace_path_meta() != anchor.session.workspace_path_meta()
        {
            return Err(CorrectionError::Stale);
        }
        report
            .include(&view, &interval, &mut seen)
            .ok_or(CorrectionError::Stale)?;
    }
    // Peers are snapshots at read time. The owner must still be looking
    // at the same correction and registered destination after those reads.
    let current = resolve(state, id).await?;
    if !current.registered
        || current.session.workspace_path_meta() != anchor.session.workspace_path_meta()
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

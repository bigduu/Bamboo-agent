//! A cursor indexes one newest-first event or source stream. The archive
//! revision covers the session, messages, events and pins, so inserts and
//! rewrites invalidate offsets instead of moving records between pages.
use super::digest;
use crate::error::AppError;
use actix_web::Result;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryQuery {
    pub(super) limit: Option<usize>,
    pub(super) revision: Option<String>,
    pub(super) event: Option<String>,
    pub(super) cursor: Option<String>,
}

fn invalid() -> AppError {
    AppError::BadRequest("Invalid summary history page".into())
}

impl HistoryQuery {
    pub(super) fn validate(&self) -> Result<()> {
        let continuation = self.cursor.is_some() || self.event.is_some();
        let max = if self.event.is_some() { 128 } else { 32 };
        if continuation != self.revision.is_some()
            || (continuation && self.limit.is_none())
            || self.limit.is_some_and(|n| !(1..=max).contains(&n))
        {
            return Err(invalid().into());
        }
        Ok(())
    }

    fn cursor_at(&self, revision: &str, offset: usize) -> Result<String> {
        // A scope check for accidental cursor reuse, not an authorization token.
        let scope = digest((revision, &self.event, offset))?;
        Ok(format!("{offset}.{scope}"))
    }

    pub(super) fn page<T>(
        &self,
        rows: impl Iterator<Item = T>,
        revision: &str,
    ) -> Result<(Vec<T>, Option<String>)> {
        let limit = self.limit.ok_or_else(invalid)?;
        let offset = if let Some(cursor) = &self.cursor {
            let offset = cursor
                .split_once('.')
                .and_then(|(n, _)| n.parse::<usize>().ok())
                .ok_or_else(invalid)?;
            if offset == 0 || self.cursor_at(revision, offset)? != *cursor {
                return Err(invalid().into());
            }
            offset
        } else {
            0
        };
        let mut rows = rows.skip(offset).peekable();
        let page: Vec<_> = rows.by_ref().take(limit).collect();
        if offset != 0 && page.is_empty() {
            return Err(invalid().into());
        }
        let next = rows
            .peek()
            .map(|_| self.cursor_at(revision, offset + limit))
            .transpose()?;
        Ok((page, next))
    }
}

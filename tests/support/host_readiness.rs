//! Launch-scoped evidence for the synthetic Actor Host fixtures.
use std::{
    fmt::Display,
    io::{Read, Seek, SeekFrom},
    path::Path,
};

pub(crate) const LOG_TAIL_BYTES: u64 = 16 * 1024;

/// This state lives outside the readiness timeout. Cancelling a send must
/// distinguish an outstanding request from the last completed one.
#[derive(Default)]
pub(crate) struct HealthProbe {
    attempts: usize,
    in_flight: bool,
    last: String,
}

impl HealthProbe {
    pub(crate) async fn send(
        &mut self,
        request: reqwest::RequestBuilder,
    ) -> Result<reqwest::Response, reqwest::Error> {
        self.attempts += 1;
        self.in_flight = true;
        let response = request.send().await;
        self.in_flight = false;
        self.last = match &response {
            Ok(reply) => format!("status={}", reply.status()),
            Err(error) => format!("transport_error={error:?}")
                .chars()
                .take(1024)
                .collect(),
        };
        response
    }

    /// The Inbox fixture also observes a bounded error body. Preserve its
    /// existing evidence, but cap the entire rendered HTTP diagnostic.
    pub(crate) fn summary(&self, detail: Option<&dyn Display>) -> String {
        let result = match detail {
            Some(detail) => detail.to_string(),
            None if self.last.is_empty() => "no HTTP result captured".to_string(),
            None => self.last.clone(),
        };
        format!(
            "attempts={} in_flight={} last GET /api/v1/health: {result}",
            self.attempts, self.in_flight
        )
        .chars()
        .take(1024)
        .collect()
    }
}

pub(crate) fn current_log_tail(path: &Path, start: u64) -> std::io::Result<Vec<u8>> {
    let mut file = std::fs::File::open(path)?;
    let length = file.metadata()?.len();
    if length < start {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Host log was truncated after this launch started",
        ));
    }
    file.seek(SeekFrom::Start(
        start.max(length.saturating_sub(LOG_TAIL_BYTES)),
    ))?;
    let mut bytes = Vec::new();
    file.take(LOG_TAIL_BYTES).read_to_end(&mut bytes)?;
    Ok(bytes)
}

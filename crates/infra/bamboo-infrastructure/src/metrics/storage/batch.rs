use std::panic::{catch_unwind, AssertUnwindSafe};

use super::*;

impl SqliteMetricsStorage {
    pub(super) async fn apply_mutations(
        &self,
        mutations: Vec<MetricsWrite>,
        writer: Option<&collector_writer::WriterSlot>,
    ) -> MetricsResult<Vec<MetricsResult<()>>> {
        let mut results = Vec::with_capacity(mutations.len());
        let mut mutations = mutations.into_iter();
        loop {
            let segment = mutations
                .by_ref()
                .take(MAX_METRICS_BATCH_SIZE)
                .collect::<Vec<_>>();
            if segment.is_empty() {
                return Ok(results);
            }
            let path = self.db_path.clone();
            let writer = writer.cloned();
            let submitted = std::time::Instant::now();
            let completed = tokio::task::spawn_blocking(move || {
                #[cfg(test)]
                batch_probe::task_started(&path);
                let started = std::time::Instant::now();
                let items = segment.len();
                let mut connection = writer.as_ref().and_then(|slot| slot.take(&path));
                let reused = connection.is_some();
                let results = apply_segment(&path, segment, &mut connection);
                let written = std::time::Instant::now();
                let retained = match (writer, connection) {
                    (Some(slot), Some(connection)) if results.iter().all(Result::is_ok) => {
                        slot.put(&path, connection)
                    }
                    (_, other) => {
                        drop(other);
                        false
                    }
                };
                tracing::debug!(
                    target: "bamboo.metrics_sqlite",
                    phase = "metrics_segment",
                    items,
                    queue_us = started.duration_since(submitted).as_micros() as u64,
                    write_us = written.duration_since(started).as_micros() as u64,
                    release_us = written.elapsed().as_micros() as u64,
                    failures = results.iter().filter(|result| result.is_err()).count(),
                    reused, retained,
                    "SQLite metrics segment finished"
                );
                results
            })
            .await
            .map_err(|error| MetricsError::Task(error.to_string()))?;
            results.extend(completed);
        }
    }
}

fn apply_segment(
    path: &Path,
    mutations: Vec<MetricsWrite>,
    connection: &mut Option<Connection>,
) -> Vec<MetricsResult<()>> {
    let mut results = Vec::with_capacity(mutations.len());
    for mutation in mutations {
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            if connection.is_none() {
                *connection = Some(open_connection(path)?);
            }
            let connection = connection.as_ref().expect("connection just opened");
            writes::apply_write_on_connection(connection, mutation)?;
            if !connection.is_autocommit() {
                return Err(MetricsError::Task(
                    "metrics command left a transaction open".into(),
                ));
            }
            Ok(())
        }));
        let result = match outcome {
            Ok(result) => result,
            Err(payload) => {
                let detail = payload
                    .downcast_ref::<String>()
                    .map(String::as_str)
                    .or_else(|| payload.downcast_ref::<&str>().copied())
                    .unwrap_or("non-string panic");
                Err(MetricsError::Task(format!(
                    "metrics command panicked: {}",
                    detail.chars().take(512).collect::<String>()
                )))
            }
        };
        if result.is_err() {
            // A dropped connection rolls back anything left by a panic or
            // failed rollback. Reopen for the next item, without replaying any
            // command or letting it join the failed item's transaction.
            drop(connection.take());
        }
        results.push(result);
    }
    results
}

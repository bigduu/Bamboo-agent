use std::panic::{catch_unwind, AssertUnwindSafe};

use super::*;

impl SqliteMetricsStorage {
    pub(super) async fn apply_mutations(
        &self,
        mutations: Vec<MetricsWrite>,
        source: &'static str,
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
            let items = segment.len();
            let submitted =
                (cfg!(test) || timing::metrics_timing_enabled()).then(std::time::Instant::now);
            let completed = tokio::task::spawn_blocking(move || {
                let _scope = timing::Scope::new(&path, source, items, submitted);
                #[cfg(test)]
                batch_probe::task_started(&path);
                let mut timer = timing::Timer::new("segment");
                let results = apply_segment(&path, segment);
                if results.iter().all(Result::is_ok) {
                    timer.success();
                }
                results
            })
            .await
            .map_err(|error| MetricsError::Task(error.to_string()));
            timing::caller_wait(
                source,
                items,
                submitted,
                completed.as_ref().is_ok_and(|items| items.iter().all(Result::is_ok)),
            );
            results.extend(completed?);
        }
    }
}

fn apply_segment(path: &Path, mutations: Vec<MetricsWrite>) -> Vec<MetricsResult<()>> {
    let mut results = Vec::with_capacity(mutations.len());
    let mut connection = None;
    for mutation in mutations {
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            if connection.is_none() {
                connection = Some(timing::TimedConnection::open(path)?);
            }
            let connection = connection.as_ref().expect("connection just opened").get();
            timing::result("mutation_write", || {
                writes::apply_write_on_connection(connection, mutation)?;
                if !connection.is_autocommit() {
                    return Err(MetricsError::Task(
                        "metrics command left a transaction open".into(),
                    ));
                }
                Ok(())
            })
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

//! Shared, optional model data. No plugin installation, configuration edits,
//! inference session or caller-supplied source is involved.
use actix_web::HttpResponse;
use bamboo_compression::minilm;
use serde::Serialize;
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, LazyLock,
    },
};
use tokio::{sync::Mutex, task::JoinHandle};

mod pack;
#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Failure {
    Storage,
    Network,
    Integrity,
    Internal,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Missing,
    Invalid,
    Downloading,
    Ready,
    Failed,
}

#[derive(Debug, Serialize)]
struct Report {
    status: Status,
    received_bytes: u64,
    total_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<Failure>,
}

// One task for all Actix workers, independent of the requesting tab.
// Re-probe after completion so offline installs and manual removals are visible.
#[derive(Default)]
struct Installer {
    task: Option<JoinHandle<Result<(), Failure>>>,
    progress: Arc<AtomicU64>,
    failure: Option<Failure>,
}

impl Installer {
    async fn update(&mut self, dir: PathBuf, install: bool) -> Result<Status, Failure> {
        if let Some(task) = &mut self.task {
            if !task.is_finished() {
                return Ok(Status::Downloading);
            }
            self.failure = task.await.unwrap_or(Err(Failure::Internal)).err();
            self.task = None;
        }
        let path = dir.clone();
        let status = tokio::task::spawn_blocking(move || pack::inspect(&path))
            .await
            .map_err(|_| Failure::Internal)??;
        if status == Status::Ready {
            self.failure = None;
        } else if install {
            self.progress = Arc::default();
            self.failure = None;
            self.task = Some(tokio::spawn(pack::download(dir, self.progress.clone())));
            return Ok(Status::Downloading);
        } else if let Some(failure) = self.failure {
            return Err(failure);
        }
        Ok(status)
    }

    async fn report(&mut self, dir: Result<PathBuf, Failure>, install: bool) -> Report {
        let result = match dir {
            Ok(dir) => self.update(dir, install).await,
            Err(error) => Err(error),
        };
        let error = result.as_ref().err().copied();
        let status = result.unwrap_or(Status::Failed);
        Report {
            received_bytes: match status {
                Status::Ready => pack::SIZE,
                Status::Downloading => self.progress.load(Ordering::Relaxed),
                _ => 0,
            },
            total_bytes: pack::SIZE,
            status,
            error,
        }
    }
}

async fn respond(install: bool) -> HttpResponse {
    static JOB: LazyLock<Mutex<Installer>> = LazyLock::new(Mutex::default);
    let dir = minilm::model_dir().map_err(|_| Failure::Storage);
    let report = JOB.lock().await.report(dir, install).await;
    HttpResponse::Ok()
        .insert_header(("Cache-Control", "no-store"))
        .json(report)
}

pub(crate) async fn status() -> HttpResponse {
    respond(false).await
}

pub(crate) async fn install() -> HttpResponse {
    respond(true).await
}

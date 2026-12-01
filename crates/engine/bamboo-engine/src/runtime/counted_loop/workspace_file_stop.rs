use std::{io::ErrorKind, path::Path, time::Duration};

use bamboo_agent_core::Session;
use cap_std::{ambient_authority, fs::Dir};
use serde::{Deserialize, Serialize};

const MAX_RELATIVE_PATH_BYTES: usize = 1024;
const MAX_WORKSPACE_PATH_BYTES: usize = 32 * 1024;
const FILE_OBSERVATION_TIMEOUT: Duration = Duration::from_secs(5);

/// The relative file and its latest observation for one counted generation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceFileStop {
    pub relative_path: String,
    pub last_observation: Option<WorkspaceFileStopObservation>,
}

/// Evidence from the active Workspace at a completed iteration boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceFileStopObservation {
    pub iteration: u32,
    pub workspace_path: Option<String>,
    pub outcome: WorkspaceFileStopOutcome,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceFileStopOutcome {
    Missing,
    Present,
    Unavailable,
    TimedOut,
}

impl WorkspaceFileStopOutcome {
    pub(super) fn failure(self) -> Option<&'static str> {
        match self {
            Self::Missing | Self::Present => None,
            Self::Unavailable => Some("the Workspace file condition is unavailable"),
            Self::TimedOut => Some("checking the Workspace file condition timed out"),
        }
    }
}

impl WorkspaceFileStopObservation {
    pub(super) fn has_valid_workspace(&self) -> bool {
        match self.workspace_path.as_deref() {
            Some(path) => !path.is_empty() && path.len() <= MAX_WORKSPACE_PATH_BYTES,
            None => self.outcome == WorkspaceFileStopOutcome::Unavailable,
        }
    }
}

pub(super) fn valid_relative_path(path: &str) -> bool {
    path.len() <= MAX_RELATIVE_PATH_BYTES
        && !path.contains(['\\', ':'])
        && !path.chars().any(char::is_control)
        && path.split('/').all(|part| !matches!(part, "" | "." | ".."))
}

pub(super) async fn observe(
    session: &Session,
    relative_path: &str,
    iteration: u32,
) -> WorkspaceFileStopObservation {
    use WorkspaceFileStopOutcome::Unavailable;

    let workspace_path = session
        .workspace_path_meta()
        .filter(|path| path.len() <= MAX_WORKSPACE_PATH_BYTES && Path::new(path).is_absolute());
    let outcome = match workspace_path.clone() {
        Some(workspace) => {
            let relative_path = relative_path.to_owned();
            let check = tokio::task::spawn_blocking(move || check_file(&workspace, &relative_path));
            match tokio::time::timeout(FILE_OBSERVATION_TIMEOUT, check).await {
                Ok(result) => result.unwrap_or(Unavailable),
                Err(_) => WorkspaceFileStopOutcome::TimedOut,
            }
        }
        None => Unavailable,
    };
    WorkspaceFileStopObservation {
        iteration,
        workspace_path,
        outcome,
    }
}

fn check_file(workspace: &str, relative_path: &str) -> WorkspaceFileStopOutcome {
    use WorkspaceFileStopOutcome::{Missing, Present, Unavailable};

    let Ok(directory) = Dir::open_ambient_dir(workspace, ambient_authority()) else {
        return Unavailable;
    };
    match directory.metadata(relative_path) {
        Ok(metadata) if metadata.is_file() => Present,
        Ok(_) => Missing,
        Err(error) if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            Missing
        }
        Err(_) => Unavailable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::{
        config::AgentLoopConfig,
        counted_loop::{
            before_round, begin, finish, read_loop_state, terminal, CountedLoopConfig, LoopStatus,
            TerminalDecision,
        },
    };
    use bamboo_agent_core::AgentError;
    use bamboo_domain::RuntimeSessionPersistence;
    use std::sync::{Arc, Mutex};
    use tokio_util::sync::CancellationToken;

    #[derive(Default)]
    struct Checkpoint(Mutex<Option<Session>>);

    #[async_trait::async_trait]
    impl RuntimeSessionPersistence for Checkpoint {
        async fn save_runtime_session(&self, session: &mut Session) -> std::io::Result<()> {
            *self.0.lock().unwrap() = Some(session.clone());
            Ok(())
        }
    }

    #[test]
    fn pending_file_check_respects_timeout_stop_and_cancellation_at_the_iteration_boundary() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            for expected in [LoopStatus::Failed, LoopStatus::Stopped, LoopStatus::Cancelled] {
                let workspace = tempfile::tempdir().unwrap();
                std::fs::write(workspace.path().join("ready"), "artifact\n").unwrap();
                let mut session = Session::new("file-condition", "fixture");
                session.set_workspace_path_meta(workspace.path().to_string_lossy());
                let counted = CountedLoopConfig::new(3, 4).until_workspace_file_exists("ready");
                let checkpoint = Arc::new(Checkpoint::default());
                let config = AgentLoopConfig {
                    counted_loop: Some(counted.clone()),
                    persistence: Some(checkpoint.clone()),
                    ..AgentLoopConfig::default()
                };
                let generation = begin(&mut session, &config, "execution", "Wait for the artifact")
                    .await
                    .unwrap()
                    .unwrap();
                assert!(before_round(&mut session, &config, "execution").await.unwrap());

                // Hold the only blocking thread so the real metadata job stays
                // pending at the counted terminal gate. Dropping the sender
                // releases the thread even if the test panics.
                let (occupied, check_occupied) = tokio::sync::oneshot::channel();
                let (release, released) = std::sync::mpsc::channel::<()>();
                let slot = tokio::task::spawn_blocking(move || {
                    occupied.send(()).unwrap();
                    let _ = released.recv();
                });
                check_occupied.await.unwrap();
                let cancel = CancellationToken::new();
                let result = {
                    let decision = terminal(&mut session, &config, &cancel);
                    tokio::pin!(decision);
                    assert!(futures::poll!(decision.as_mut()).is_pending());
                    match expected {
                        LoopStatus::Failed => tokio::time::advance(FILE_OBSERVATION_TIMEOUT + Duration::from_millis(1)).await,
                        LoopStatus::Stopped => counted.stop(),
                        LoopStatus::Cancelled => cancel.cancel(),
                        _ => unreachable!(),
                    }
                    let std::task::Poll::Ready(result) = futures::poll!(decision.as_mut()) else {
                        panic!("{expected:?} must settle with the metadata job still pending");
                    };
                    result
                };
                drop(release);
                slot.await.unwrap();

                let expected_observation = match expected {
                    LoopStatus::Failed => {
                        assert!(matches!(result, Err(AgentError::Tool(reason)) if reason.contains("timed out")));
                        Some(WorkspaceFileStopOutcome::TimedOut)
                    }
                    LoopStatus::Stopped => {
                        assert!(matches!(result, Ok(TerminalDecision::Stop)));
                        None
                    }
                    LoopStatus::Cancelled => {
                        assert!(matches!(result, Err(AgentError::Cancelled)));
                        finish(&mut session, &config, Some(&generation), &Err(AgentError::Cancelled))
                            .await
                            .unwrap();
                        None
                    }
                    _ => unreachable!(),
                };
                let saved = checkpoint.0.lock().unwrap().clone().unwrap();
                let state = read_loop_state(&saved).unwrap().unwrap();
                assert_eq!(state.status, expected);
                assert_eq!(state.iterations_started, 1);
                assert_eq!(
                    state.workspace_file_stop.unwrap().last_observation.map(|value| (value.iteration, value.outcome)),
                    expected_observation.map(|outcome| (1, outcome)),
                );
                assert!(!before_round(&mut session, &config, "execution").await.unwrap());
            }
        });
    }
}

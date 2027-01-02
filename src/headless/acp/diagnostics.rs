//! Per-connection ACP lifecycle markers, including failures before a run exists.

use std::fs::{self, File};
use std::future::Future;
use std::io::{self, Write};
use std::path::Path;
use std::sync::Arc;

use agent_client_protocol::v1::schema::SessionId;
use chrono::Utc;
use parking_lot::Mutex;
use serde::Serialize;
use uuid::Uuid;

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Stage {
    Startup,
    ModelResolution,
    Connection,
    Initialize,
    SessionNew,
    SessionResume,
    ModelSelection,
    PromptAdmission,
    PromptExecution,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Outcome {
    Started,
    Succeeded,
    Failed,
    Cancelled,
}

impl Outcome {
    pub(super) fn from_result<T, E>(result: &Result<T, E>) -> Self {
        match result {
            Ok(_) => Self::Succeeded,
            Err(_) => Self::Failed,
        }
    }
}

// Limit the schema to fixed labels and Bamboo-generated identifiers. In
// particular, neither JSON-RPC request IDs nor error strings are safe to emit.
#[derive(Serialize)]
struct Marker {
    schema_version: u8,
    timestamp: chrono::DateTime<Utc>,
    stage: Stage,
    outcome: Outcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    turn_id: Option<Uuid>,
}

#[derive(Clone, Default)]
pub(super) struct Diagnostics(Option<Arc<Mutex<File>>>);

impl Diagnostics {
    pub(super) fn open(directory: Option<&Path>) -> Self {
        let Some(directory) = directory else {
            return Self::default();
        };
        match Self::create(directory) {
            Ok(file) => Self(Some(Arc::new(Mutex::new(file)))),
            Err(_) => {
                eprintln!("Bamboo could not open the ACP diagnostics file");
                Self::default()
            }
        }
    }

    fn create(directory: &Path) -> io::Result<File> {
        fs::create_dir_all(directory)?;
        let (file, _) = tempfile::Builder::new()
            .prefix("acp-")
            .suffix(".jsonl")
            .tempfile_in(directory)?
            .keep()?;
        Ok(file)
    }

    pub(super) async fn track<T, E>(
        &self,
        stage: Stage,
        operation: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        self.record(stage, Outcome::Started, None, None);
        let result = operation.await;
        self.record(stage, Outcome::from_result(&result), None, None);
        result
    }

    pub(super) fn record(
        &self,
        stage: Stage,
        outcome: Outcome,
        session: Option<&SessionId>,
        turn_id: Option<Uuid>,
    ) {
        let Some(file) = &self.0 else { return };
        let mut file = file.lock();
        let marker = Marker {
            schema_version: 1,
            timestamp: Utc::now(),
            stage,
            outcome,
            session_id: session.and_then(|id| id.0.parse().ok()),
            turn_id,
        };
        if write_marker(&mut file, &marker).is_err() {
            eprintln!("Bamboo could not write an ACP diagnostic marker");
        }
    }
}

fn write_marker(file: &mut File, marker: &Marker) -> io::Result<()> {
    let mut line = serde_json::to_vec(marker)?;
    line.push(b'\n');
    file.write_all(&line)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::headless::acp::{serve, AcpArgs};
    use serde_json::Value;

    #[tokio::test]
    async fn startup_failure_is_visible_before_prompt_and_redacted() {
        let root = tempfile::tempdir().unwrap();
        let artifacts = root.path().join("diagnostics");
        let args = AcpArgs {
            data_dir: None,
            isolated: false,
            allow_system_prompt: false,
            ask_client: false,
            mcp_allowlist: None,
            project_id: None,
            read_root: Vec::new(),
            session_dir: None,
            model: None,
            provider: None,
            permission_mode: Some("private-token".into()),
            reasoning_effort: None,
            skill_mode: None,
            timeout: None,
            protect_workspace_originals: None,
            artifacts_dir: Some(artifacts.clone()),
            recovery_dir: None,
            recovery_root: Vec::new(),
        };
        let error = serve(args, root.path().join("data")).await.unwrap_err();
        assert!(error.contains("private-token"));
        let files = fs::read_dir(artifacts)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(files.len(), 1);
        let path = files[0].path();
        let filename = path.file_name().unwrap().to_str().unwrap();
        assert!(filename.starts_with("acp-") && filename.ends_with(".jsonl"));
        let trace = fs::read_to_string(path).unwrap();
        assert!(!trace.contains("private-token"));
        let markers: Vec<Value> = trace
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(markers.len(), 2);
        assert_eq!(markers[0]["stage"], "startup");
        assert_eq!(markers[0]["outcome"], "started");
        assert_eq!(markers[1]["stage"], "startup");
        assert_eq!(markers[1]["outcome"], "failed");
        assert!(markers[1].get("session_id").is_none());
    }

    #[test]
    fn connections_do_not_clobber_and_prompt_markers_correlate() {
        let root = tempfile::tempdir().unwrap();
        let first = Diagnostics::open(Some(root.path()));
        let second = Diagnostics::open(Some(root.path()));
        let session = SessionId::new(Uuid::new_v4().to_string());
        let turn = Uuid::new_v4();
        first.record(Stage::SessionNew, Outcome::Succeeded, Some(&session), None);
        second.record(Stage::ModelSelection, Outcome::Failed, None, None);
        first.clone().record(
            Stage::PromptExecution,
            Outcome::Cancelled,
            Some(&session),
            Some(turn),
        );
        let traces: Vec<_> = fs::read_dir(root.path())
            .unwrap()
            .map(|p| {
                fs::read_to_string(p.unwrap().path())
                    .unwrap()
                    .lines()
                    .map(|line| serde_json::from_str::<Value>(line).unwrap())
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(traces.len(), 2);
        let first = traces.iter().find(|events| events.len() == 2).unwrap();
        assert_eq!(first[0]["session_id"], session.0.as_ref());
        assert_eq!(first[1]["session_id"], first[0]["session_id"]);
        assert_eq!(first[1]["turn_id"], turn.to_string());
        assert_eq!(first[1]["outcome"], "cancelled");
        let second = traces.iter().find(|events| events.len() == 1).unwrap();
        assert_eq!(second[0]["stage"], "model_selection");
        assert!(second[0].get("session_id").is_none());
    }

    #[test]
    fn rejected_requests_can_only_reference_an_issued_session() {
        let mut sessions = super::super::Sessions::default();
        let dir = tempfile::tempdir().unwrap();
        let issued = sessions
            .create(
                crate::headless::acp::workspace::Workspace::new(dir.path().to_owned(), vec![], &[])
                    .unwrap(),
                None,
            )
            .unwrap();
        assert_eq!(sessions.known_id(&issued), Some(issued));
        assert!(sessions
            .known_id(&SessionId::new(Uuid::new_v4().to_string()))
            .is_none());
    }

    #[test]
    fn disabled_or_unavailable_directory_keeps_diagnostics_optional() {
        assert!(Diagnostics::open(None).0.is_none());
        let file = tempfile::NamedTempFile::new().unwrap();
        assert!(Diagnostics::open(Some(file.path())).0.is_none());
    }
}

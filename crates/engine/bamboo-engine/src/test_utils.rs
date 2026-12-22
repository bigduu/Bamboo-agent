//! Feature-gated support for cross-crate runtime regressions.
//! Helpers exercise the canonical persistence and terminal seal paths.

use crate::execution::ChildCompletionSource;
use bamboo_domain::Session;
use std::collections::HashSet;

/// Stage the production seal in a caller-owned terminal snapshot before saving.
pub fn prepare_child_completion_source(
    session: &mut Session,
    activation_run_id: &str,
    prior_message_ids: &HashSet<String>,
) {
    ChildCompletionSource::prepare(session, activation_run_id, prior_message_ids);
}

/// Validate the production seal on the caller's successfully committed snapshot.
pub fn committed_child_completion_source(session: &Session) -> Option<ChildCompletionSource> {
    ChildCompletionSource::from_committed_session(session)
}

type CheckpointFixture =
    Box<dyn for<'a> FnOnce(&'a mut Session, &'a str) -> futures::future::BoxFuture<'a, ()> + Send>;
type Fixtures =
    std::collections::HashMap<(String, chrono::DateTime<chrono::Utc>), CheckpointFixture>;

fn checkpoints() -> &'static std::sync::Mutex<Fixtures> {
    static FIXTURES: std::sync::OnceLock<std::sync::Mutex<Fixtures>> = std::sync::OnceLock::new();
    FIXTURES.get_or_init(Default::default)
}

/// Simulate a historical writer once, while the exact session still owns its final save.
pub fn register_checkpoint_fixture(session: &Session, fixture: CheckpointFixture) {
    let key = (session.id.clone(), session.created_at);
    assert!(checkpoints().lock().unwrap().insert(key, fixture).is_none());
}

pub(crate) async fn apply_checkpoint_fixture(session: &mut Session, run: &str) {
    let key = (session.id.clone(), session.created_at);
    let fixture = checkpoints().lock().unwrap().remove(&key);
    if let Some(fixture) = fixture {
        fixture(session, run).await;
    }
}

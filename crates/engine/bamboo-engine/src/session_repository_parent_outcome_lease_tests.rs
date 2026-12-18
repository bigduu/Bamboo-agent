use std::{io, sync::Arc, time::Duration};

use bamboo_agent_core::tools::context::{root_actor_tool_writer, with_root_actor_tool_writer};
use bamboo_domain::{
    ActorActivation, ActorActivationFinish, ActorActivationStatus, ActorDirectoryPort, Message,
    RootActorExecutionBinding, RuntimeSessionPersistence, Session, Storage,
};
use bamboo_storage::{LockedSessionStore, SessionStoreV2};
use chrono::Utc;
use tokio::sync::oneshot;

use crate::{read_cached_session, SessionRepository, SessionSnapshot};

#[path = "../tests/support/root_parent_outcome_fixture.rs"]
mod fixture;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn surviving_old_runtime_scope_cannot_borrow_successor_or_publish_main_and_cache() {
    let lease = Duration::from_secs(5);
    let f = fixture::Fixture::with_repositories(|store| {
        fixture::repository(store).with_root_lease_override(lease)
    })
    .await;
    fixture::assert_stale_runtime_is_fenced(f, lease).await;
}

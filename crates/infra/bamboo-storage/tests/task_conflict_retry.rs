use bamboo_domain::{Session, Storage};
use bamboo_storage::LockedSessionStore;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;

#[derive(Default)]
struct ContendedStore {
    attempts: AtomicUsize,
}

#[async_trait::async_trait]
impl Storage for ContendedStore {
    async fn save_session(&self, session: &Session) -> io::Result<()> {
        let attempt = self.attempts.fetch_add(1, SeqCst);
        assert_eq!(session.task_list_version_meta(), Some(attempt.to_string()));
        Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            format!(
                "Task control-plane changed while saving session {}",
                session.id
            ),
        ))
    }

    async fn load_session(&self, id: &str) -> io::Result<Option<Session>> {
        let mut session = Session::new(id, "test");
        session.set_task_list_version_meta(self.attempts.load(SeqCst).to_string());
        Ok(Some(session))
    }

    async fn delete_session(&self, _: &str) -> io::Result<bool> {
        unreachable!()
    }
}

#[tokio::test]
async fn exhausted_task_retries_still_adopt_the_last_durable_version() {
    for runtime_only in [false, true] {
        let storage = Arc::new(ContendedStore::default());
        let store = LockedSessionStore::new(storage.clone());
        let mut session = Session::new("contended", "test");
        session.set_task_list_version_meta("0");
        let result = if runtime_only {
            store.save_runtime_only(&mut session).await
        } else {
            store.merge_save_runtime(&mut session).await
        };
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::WouldBlock);
        assert_eq!(storage.attempts.load(SeqCst), 4);
        assert_eq!(session.task_list_version_meta().as_deref(), Some("4"));
    }
}

//! Private, bounded evidence for complete native runs, including those
//! without a repair. The scope digest binds a record set to its owner.
use super::*;
use bamboo_domain::storage::{DerivedSessionScope, TestAttempt};
use sha2::{Digest, Sha256};

pub(super) const FILE: &str = "test-attempts-v1.json";
const LIMIT: usize = 64;
const MAX_BYTES: u64 = 80 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Attempts {
    owner: [u8; 32],
    records: Vec<TestAttempt>,
}

impl Attempts {
    fn read(path: &Path, owner: [u8; 32]) -> io::Result<Self> {
        use std::io::Read;
        let empty = Self {
            owner,
            records: vec![],
        };
        let meta = match std::fs::symlink_metadata(path) {
            Ok(m) if m.is_file() && m.len() <= MAX_BYTES => m,
            Ok(_) => return Err(io::ErrorKind::InvalidData.into()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(empty),
            Err(e) => return Err(e),
        };
        let mut bytes = Vec::with_capacity(meta.len() as usize);
        std::fs::File::open(path)?
            .take(MAX_BYTES + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() as u64 > MAX_BYTES {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let rows: Self = serde_json::from_slice(&bytes).map_err(|_| io::ErrorKind::InvalidData)?;
        let mut calls = std::collections::HashSet::new();
        if rows.records.len() > LIMIT || rows.records.iter().any(|r| !calls.insert(r.call)) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(if rows.owner == owner { rows } else { empty })
    }

    fn insert(&mut self, record: TestAttempt) -> io::Result<bool> {
        if let Some(prior) = self.records.iter().find(|r| r.call == record.call) {
            if prior != &record {
                return Err(io::ErrorKind::InvalidData.into());
            }
            return Ok(false);
        }
        if self.records.len() == LIMIT {
            self.records.remove(0);
        }
        self.records.push(record);
        Ok(true)
    }
}

impl SessionStoreV2 {
    pub(super) async fn test_attempts(
        &self,
        scope: &DerivedSessionScope,
        project: &str,
        insert: Option<TestAttempt>,
    ) -> io::Result<Vec<TestAttempt>> {
        let owner = Sha256::digest(serde_json::to_vec(&(
            &scope.session_id,
            scope.generation(),
            project,
        ))?)
        .into();
        let project = project.to_owned();
        self.with_derived_file(scope, FILE, move |path, bound| {
            if bound.as_deref() != Some(&project) {
                return Ok(vec![]);
            }
            let mut rows = Attempts::read(&path, owner)?;
            if let Some(record) = insert {
                if rows.insert(record)? {
                    let bytes = serde_json::to_vec(&rows)?;
                    if bytes.len() as u64 > MAX_BYTES {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                    durable_atomic_write_blocking(&path, &bytes, |_| Ok(()))?;
                }
            }
            Ok(rows.records)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::{storage::RepairRunner, Message};

    fn attempt(n: u8) -> TestAttempt {
        TestAttempt {
            runner: RepairRunner::Typescript,
            section: Some([255; 32]),
            workspace: [255; 32],
            task: [255; 32],
            call: [n; 32],
            tests: [255; 32],
            suite: [255; 32],
            failure: Some([255; 32]),
        }
    }

    #[test]
    fn bounded_calls_are_immutable_and_invalid_files_fail_closed() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let path = home.path().join(FILE);
        let mut rows = Attempts::read(&path, [1; 32])?;
        for n in 0..=LIMIT as u8 {
            assert!(rows.insert(attempt(n))?);
        }
        assert_eq!(rows.records.len(), LIMIT);
        assert_eq!(rows.records[0], attempt(1));
        assert!(!rows.insert(attempt(1))?);
        assert!(rows
            .insert(TestAttempt {
                failure: None,
                ..attempt(1)
            })
            .is_err());
        std::fs::write(&path, serde_json::to_vec(&rows)?)?;
        assert_eq!(Attempts::read(&path, rows.owner)?.records, rows.records);
        rows.records.push(attempt(0));
        std::fs::write(&path, serde_json::to_vec(&rows)?)?;
        assert!(Attempts::read(&path, rows.owner).is_err());
        rows.records = vec![attempt(2), attempt(2)];
        std::fs::write(&path, serde_json::to_vec(&rows)?)?;
        assert!(Attempts::read(&path, rows.owner).is_err());
        std::fs::write(&path, vec![b' '; MAX_BYTES as usize + 1])?;
        assert!(Attempts::read(&path, rows.owner).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn attempts_are_private_to_session_generation_and_project() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().into()).await?;
        let mut root = Session::new("attempt-owner", "model");
        root.set_project_id_meta("atlas");
        let anchor = Message::user("private question");
        let id = anchor.id.clone();
        root.add_message(anchor);
        store.save_session(&root).await?;
        let scope = DerivedSessionScope::for_session(&root).unwrap();
        store.save_test_attempt(&scope, "atlas", attempt(1)).await?;
        store.save_test_attempt(&scope, "other", attempt(2)).await?;
        assert!(store.load_test_attempts(&scope, "other").await?.is_empty());
        assert_eq!(
            store.load_test_attempts(&scope, "atlas").await?,
            vec![attempt(1)]
        );
        let (fork, guard) = store
            .fork_session_with_projection_guard(&root.id, "fork", &id)
            .await
            .unwrap()
            .unwrap();
        drop(guard);
        let fork_scope = DerivedSessionScope::for_session(&fork).unwrap();
        assert!(store
            .load_test_attempts(&fork_scope, "atlas")
            .await?
            .is_empty());
        assert!(!store
            .session_json_path(&fork.id)
            .await?
            .unwrap()
            .with_file_name(FILE)
            .exists());

        let path = store
            .session_json_path(&root.id)
            .await?
            .unwrap()
            .with_file_name(FILE);
        let original = std::fs::read_to_string(&path)?;
        for excluded in ["attempt-owner", "atlas", "private question"] {
            assert!(!original.contains(excluded));
        }
        assert!(store.clear_session(&root.id).await?);
        store.save_test_attempt(&scope, "atlas", attempt(3)).await?;
        assert!(!path.exists());
        std::fs::write(&path, original)?;
        let fresh = DerivedSessionScope::for_session(&store.load_session(&root.id).await?.unwrap())
            .unwrap();
        assert!(store.load_test_attempts(&scope, "atlas").await?.is_empty());
        assert!(store.load_test_attempts(&fresh, "atlas").await?.is_empty());
        store.save_test_attempt(&fresh, "atlas", attempt(4)).await?;
        assert_eq!(
            store.load_test_attempts(&fresh, "atlas").await?,
            vec![attempt(4)]
        );
        assert!(store.delete_session(&root.id).await?);
        assert!(!path.exists());
        Ok(())
    }
}

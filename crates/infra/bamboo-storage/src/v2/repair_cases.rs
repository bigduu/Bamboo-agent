//! Session-local, inert evidence. Never returned in a transcript or copied to a fork.
use super::*;
use bamboo_domain::storage::{DerivedSessionScope, RepairCase};

pub(super) const FILE: &str = "repair-cases-v1.json";
const LIMIT: usize = 16;
const MAX_BYTES: u64 = 64 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cases {
    session: String,
    epoch: [u8; 32],
    project: String,
    records: Vec<RepairCase>,
}

fn validate(case: &RepairCase) -> io::Result<()> {
    if case.before == case.after
        || case.failed_call == case.passed_call
        || case
            .changed_files
            .is_some_and(|n| !(1..=RepairCase::MAX_CHANGED_FILES).contains(&n))
    {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(())
}

impl Cases {
    fn contains(&self, case: &RepairCase) -> bool {
        self.records
            .iter()
            .any(|r| r.evidence == case.evidence || r.task == case.task)
    }
}

impl SessionStoreV2 {
    pub(super) async fn with_derived_file<T: Send + 'static>(
        &self,
        scope: &DerivedSessionScope,
        file: &'static str,
        job: impl FnOnce(PathBuf, Option<String>) -> io::Result<Vec<T>> + Send + 'static,
    ) -> io::Result<Vec<T>> {
        let id = &scope.session_id;
        validate_session_id(id)?;
        let lifecycle = self.lock_default_writer_lifecycle().await?;
        let runtime_task = self.lock_runtime_task_sidecar_shared().await?;
        let writer = self.acquire_session_maintenance_lock(id).await?;
        let guards = DefaultWriterGuards::shared(lifecycle, runtime_task, writer);
        let Some(entry) = self.get_index_entry(id).await else {
            return Ok(vec![]);
        };
        let dir = self.abs_path_from_rel(&entry.rel_path);
        let Some(current) = self
            .load_session_from_dir_strict_view(&dir, id, entry.kind, &entry.root_session_id, true)
            .await?
        else {
            return Ok(vec![]);
        };
        // A delayed map must never resurrect an old generation after a reset.
        if DerivedSessionScope::for_session(&current).as_ref() != Some(scope) {
            return Ok(vec![]);
        }
        let project = current.project_id_meta();
        Self::default_writer_job(&guards, move || job(dir.join(file), project)).await
    }

    pub(super) async fn repair_cases(
        &self,
        scope: &DerivedSessionScope,
        project: &str,
        insert: Option<RepairCase>,
    ) -> io::Result<Vec<RepairCase>> {
        let project = project.to_owned();
        let session = scope.session_id.clone();
        let epoch = *scope.generation();
        self.with_derived_file(scope, FILE, move |path, bound| {
            if bound.as_deref() != Some(&project) {
                return Ok(Vec::new());
            }
            let mut rows = Cases {
                session,
                epoch,
                project,
                records: Vec::new(),
            };
            match std::fs::symlink_metadata(&path) {
                Ok(m) if m.is_file() && m.len() <= MAX_BYTES => {
                    use std::io::Read;
                    // Bound the read itself in case the file grows after stat.
                    // Avoid a separate read syscall for each byte of JSON.
                    let mut bytes = Vec::with_capacity(m.len() as usize);
                    std::fs::File::open(&path)?
                        .take(MAX_BYTES + 1)
                        .read_to_end(&mut bytes)?;
                    if bytes.len() as u64 > MAX_BYTES {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                    let prior: Cases =
                        serde_json::from_slice(&bytes).map_err(|_| io::ErrorKind::InvalidData)?;
                    if prior.records.len() > LIMIT {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                    if prior.session == rows.session
                        && prior.project == rows.project
                        && prior.epoch == epoch
                    {
                        for case in prior.records {
                            validate(&case)?;
                            if rows.contains(&case) {
                                return Err(io::ErrorKind::InvalidData.into());
                            }
                            rows.records.push(case);
                        }
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                _ => return Err(io::ErrorKind::InvalidData.into()),
            }
            if let Some(case) = insert {
                validate(&case)?;
                if !rows.contains(&case) {
                    if rows.records.len() >= LIMIT {
                        rows.records.remove(0);
                    }
                    rows.records.push(case);
                    let bytes = serde_json::to_vec(&rows)?;
                    if bytes.len() as u64 > MAX_BYTES {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                    durable_atomic_write_blocking(&path, &bytes, |_| Ok(()))?;
                }
            }
            // Keep legacy observations for deduplication, never for attribution.
            rows.records.retain(|row| row.changed_files.is_some());
            Ok(rows.records)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn observation() -> RepairCase {
        RepairCase {
            runner: bamboo_domain::storage::RepairRunner::Go,
            evidence: [1; 32],
            task: [2; 32],
            section: None,
            tests: [3; 32],
            before: [4; 32],
            after: [5; 32],
            changed_files: Some(1),
            regression: [6; 32],
            controls: [7; 32],
            failed_call: [8; 32],
            passed_call: [9; 32],
        }
    }

    #[tokio::test]
    async fn private_cases_deduplicate_and_expire_with_the_source() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().into()).await?;
        let mut root = Session::new("case-owner", "model");
        root.set_project_id_meta("atlas");
        store.save_session(&root).await?;
        let scope = DerivedSessionScope::for_session(&root).unwrap();
        let row = observation();
        for value in [
            row.clone(),
            RepairCase {
                task: [10; 32],
                ..row.clone()
            },
            RepairCase {
                evidence: [11; 32],
                ..row.clone()
            },
        ] {
            store.save_repair_case(&scope, "atlas", value).await?;
        }
        drop(store);
        let store = SessionStoreV2::new(home.path().into()).await?;
        assert_eq!(store.load_repair_cases(&scope, "atlas").await?, vec![row]);
        assert!(store.load_repair_cases(&scope, "birch").await?.is_empty());
        let path = store
            .session_json_path(&root.id)
            .await?
            .unwrap()
            .with_file_name(FILE);
        let original = std::fs::read(&path)?;
        assert!(store.clear_session(&root.id).await?);
        assert!(!path.exists());
        // Simulate a restored old file. Both the stale reader and the new
        // reader must reject it, even though its session ID is still valid.
        std::fs::write(&path, original)?;
        let fresh = DerivedSessionScope::for_session(&store.load_session(&root.id).await?.unwrap())
            .unwrap();
        assert!(scope != fresh);
        assert!(store.load_repair_cases(&scope, "atlas").await?.is_empty());
        assert!(store.load_repair_cases(&fresh, "atlas").await?.is_empty());
        store
            .save_repair_case(&fresh, "atlas", observation())
            .await?;
        assert_eq!(store.load_repair_cases(&fresh, "atlas").await?.len(), 1);
        std::fs::write(&path, vec![b' '; MAX_BYTES as usize + 1])?;
        assert_eq!(
            store
                .load_repair_cases(&fresh, "atlas")
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
        assert!(store.delete_session(&root.id).await?);
        assert!(!path.exists());
        Ok(())
    }

    #[tokio::test]
    async fn excludes_legacy_and_rejects_invalid_evidence() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().into()).await?;
        let mut root = Session::new("case-reader", "model");
        root.set_project_id_meta("atlas");
        store.save_session(&root).await?;
        let scope = DerivedSessionScope::for_session(&root).unwrap();
        let path = store
            .session_json_path(&root.id)
            .await?
            .unwrap()
            .with_file_name(FILE);
        let write = |records| {
            let rows = Cases {
                session: root.id.clone(),
                epoch: *scope.generation(),
                project: "atlas".into(),
                records,
            };
            std::fs::write(&path, serde_json::to_vec(&rows)?)
        };
        let row = observation();
        let other = RepairCase {
            task: [10; 32],
            evidence: [11; 32],
            ..row.clone()
        };
        write(vec![
            row.clone(),
            RepairCase {
                changed_files: None,
                ..other.clone()
            },
        ])?;
        assert_eq!(
            store.load_repair_cases(&scope, "atlas").await?,
            vec![row.clone()]
        );
        for values in [
            vec![
                row.clone(),
                RepairCase {
                    changed_files: Some(0),
                    ..other.clone()
                },
            ],
            vec![RepairCase {
                changed_files: Some(RepairCase::MAX_CHANGED_FILES + 1),
                ..row.clone()
            }],
            vec![RepairCase {
                after: row.before,
                ..row.clone()
            }],
            vec![RepairCase {
                passed_call: row.failed_call,
                ..row.clone()
            }],
            vec![row.clone(), row.clone()],
            (0..=LIMIT as u8)
                .map(|n| RepairCase {
                    evidence: [n; 32],
                    task: [n; 32],
                    ..row.clone()
                })
                .collect(),
        ] {
            write(values)?;
            assert_eq!(
                store
                    .load_repair_cases(&scope, "atlas")
                    .await
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidData
            );
        }
        Ok(())
    }
}

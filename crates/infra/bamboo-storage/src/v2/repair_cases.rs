//! Session-local, inert evidence. Never returned in a transcript or copied to a fork.
use super::*;
use bamboo_domain::storage::{DerivedSessionScope, RepairCase};

pub(super) const FILE: &str = "repair-cases-v1.json";
const LIMIT: usize = 16;
const MAX_BYTES: u64 = 64 * 1024;

#[derive(Serialize, Deserialize)]
struct Cases {
    session: String,
    epoch: [u8; 32],
    project: String,
    records: Vec<RepairCase>,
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
                    let prior: Cases = serde_json::from_slice(&bytes)?;
                    if prior.session == rows.session
                        && prior.project == rows.project
                        && prior.epoch == epoch
                    {
                        rows.records = prior.records;
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                _ => return Err(io::ErrorKind::InvalidData.into()),
            }
            if let Some(case) = insert {
                if !rows
                    .records
                    .iter()
                    .any(|r| r.evidence == case.evidence || r.task == case.task)
                {
                    if rows.records.len() >= LIMIT {
                        rows.records.remove(0);
                    }
                    rows.records.push(case);
                    durable_atomic_write_blocking(&path, &serde_json::to_vec(&rows)?, |_| Ok(()))?;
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

    #[tokio::test]
    async fn private_cases_deduplicate_and_expire_with_the_source() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().into()).await?;
        let mut root = Session::new("case-owner", "model");
        root.set_project_id_meta("atlas");
        store.save_session(&root).await?;
        let scope = DerivedSessionScope::for_session(&root).unwrap();
        let row = RepairCase {
            evidence: [1; 32],
            task: [2; 32],
            section: None,
            tests: [3; 32],
            before: [4; 32],
            after: [5; 32],
            regression: [6; 32],
            controls: [7; 32],
            failed_call: [8; 32],
            passed_call: [9; 32],
        };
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
        assert_eq!(store.repair_cases(&scope, "atlas", None).await?, vec![row]);
        assert!(store.repair_cases(&scope, "birch", None).await?.is_empty());
        let path = store
            .session_json_path(&root.id)
            .await?
            .unwrap()
            .with_file_name(FILE);
        assert!(path.exists());
        std::fs::write(&path, vec![b' '; MAX_BYTES as usize + 1])?;
        assert_eq!(
            store
                .repair_cases(&scope, "atlas", None)
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
        assert!(store.delete_session(&root.id).await?);
        assert!(!path.exists());
        Ok(())
    }
}

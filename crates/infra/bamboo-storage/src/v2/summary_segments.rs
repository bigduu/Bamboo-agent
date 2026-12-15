//! Optional map results live inside the session directory, outside Main,
//! runtime snapshots, conversation exports and search indexes.
use super::*;
use bamboo_domain::storage::{SummarySegment, SummarySegmentScope};
use sha2::{Digest, Sha256};

pub(super) const FILE: &str = "summary-segments-v1.json";
const MAX_RECORDS: usize = 128;
const MAX_BYTES: usize = 2 * 1024 * 1024;
const MAX_PART_BYTES: usize = 128 * 1024;

#[derive(serde::Serialize, serde::Deserialize)]
struct Record {
    segment: SummarySegment,
    digest: [u8; 32],
}

fn digest(scope: &SummarySegmentScope, segment: &SummarySegment) -> io::Result<[u8; 32]> {
    let bytes = serde_json::to_vec(&(&scope.session_id, scope.generation(), segment))?;
    Ok(Sha256::digest(bytes).into())
}

fn valid(segment: &SummarySegment) -> bool {
    segment.units > 0
        && segment.content.len() <= MAX_PART_BYTES
        && !segment.content.trim().is_empty()
}

fn read(path: &Path, scope: &SummarySegmentScope) -> io::Result<Vec<Record>> {
    use std::io::Read;
    let meta = match std::fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    if !meta.is_file() || meta.len() > MAX_BYTES as u64 {
        return Ok(Vec::new());
    }
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(MAX_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    let Ok(mut rows) = serde_json::from_slice::<Vec<Record>>(&bytes) else {
        return Ok(Vec::new());
    };
    if rows.len() > MAX_RECORDS {
        return Ok(Vec::new());
    }
    rows.retain(|row| {
        valid(&row.segment) && digest(scope, &row.segment).is_ok_and(|d| d == row.digest)
    });
    Ok(rows)
}

impl SessionStoreV2 {
    pub(super) async fn summary_segments(
        &self,
        scope: &SummarySegmentScope,
        insert: Option<SummarySegment>,
    ) -> io::Result<Vec<SummarySegment>> {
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
        if SummarySegmentScope::for_session(&current).as_ref() != Some(scope) {
            return Ok(vec![]);
        }
        let scope = scope.clone();
        let path = dir.join(FILE);
        Self::default_writer_job(&guards, move || {
            let mut rows = read(&path, &scope)?;
            let Some(segment) = insert else {
                return Ok(rows.into_iter().map(|row| row.segment).collect());
            };
            if !valid(&segment) {
                return Ok(vec![]);
            }
            rows.retain(|r| {
                r.segment.namespace != segment.namespace || r.segment.start != segment.start
            });
            rows.push(Record {
                digest: digest(&scope, &segment)?,
                segment,
            });
            // Count serialized bytes including JSON escapes and metadata.
            let mut size = 2;
            let mut keep = 0;
            for row in rows.iter().rev().take(MAX_RECORDS) {
                size += serde_json::to_vec(row)?.len() + 1;
                if size > MAX_BYTES {
                    break;
                }
                keep += 1;
            }
            let data = serde_json::to_vec(&rows[rows.len() - keep..])?;
            durable_atomic_write_blocking(&path, &data, |_| Ok(()))?;
            Ok(vec![])
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn part(id: u8) -> SummarySegment {
        SummarySegment {
            namespace: [2; 32],
            prompt: [id; 32],
            start: [id; 32],
            units: 1,
            content: format!("derived-only-{id}"),
        }
    }

    #[tokio::test]
    async fn summary_segments_survive_restart_and_fail_closed_on_corruption_and_clear(
    ) -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let session = Session::new("segment-owner", "model");
        let scope = SummarySegmentScope::for_session(&session).unwrap();
        let store = SessionStoreV2::new(temp.path().into()).await?;
        store.save_session(&session).await?;
        tokio::try_join!(
            store.save_summary_segment(&scope, part(1)),
            store.save_summary_segment(&scope, part(2))
        )?;
        let current = store.load_session(&session.id).await?.unwrap();
        assert!(!serde_json::to_string(&current)?.contains("derived-only"));
        drop(store);
        let store = SessionStoreV2::new(temp.path().into()).await?;
        assert_eq!(store.load_summary_segments(&scope).await?.len(), 2);
        let path = store
            .session_json_path(&session.id)
            .await?
            .unwrap()
            .with_file_name(FILE);
        let raw = std::fs::read_to_string(&path)?;
        std::fs::write(&path, raw.replace("derived-only-1", "edited"))?;
        let rows = store.load_summary_segments(&scope).await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].content, "derived-only-2");
        std::fs::write(&path, b"{")?;
        assert!(store.load_summary_segments(&scope).await?.is_empty());
        store.save_summary_segment(&scope, part(3)).await?;
        assert!(store.clear_session(&session.id).await?);
        store.save_summary_segment(&scope, part(4)).await?;
        assert!(!path.exists());
        let fresh =
            SummarySegmentScope::for_session(&store.load_session(&session.id).await?.unwrap())
                .unwrap();
        store.save_summary_segment(&fresh, part(5)).await?;
        assert!(path.exists());
        assert!(store.delete_session(&session.id).await?);
        store.save_summary_segment(&fresh, part(6)).await?;
        assert!(!path.exists());
        Ok(())
    }

    #[tokio::test]
    async fn summary_segments_bound_escaped_size_and_replace_old_versions() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let store = SessionStoreV2::new(temp.path().into()).await?;
        let session = Session::new("bounded-segments", "model");
        store.save_session(&session).await?;
        let scope = SummarySegmentScope::for_session(&session).unwrap();
        for id in [1, 1, 2, 3, 4] {
            let mut segment = part(id);
            segment.content = "\u{1}".repeat(MAX_PART_BYTES);
            store.save_summary_segment(&scope, segment).await?;
        }
        let rows = store.load_summary_segments(&scope).await?;
        assert_eq!(
            rows.iter().map(|r| r.prompt[0]).collect::<Vec<_>>(),
            vec![3, 4]
        );
        let mut large = part(5);
        large.content = "a".repeat(MAX_PART_BYTES + 1);
        store.save_summary_segment(&scope, large).await?;
        assert_eq!(store.load_summary_segments(&scope).await?.len(), 2);
        Ok(())
    }
}

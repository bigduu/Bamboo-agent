//! Scope-aware candidate selection for the background dedup gardener.

use std::collections::HashSet;
use std::io;

use jiandu_memory::memory_store::{derive_summary, DuplicateClusterMember};

use super::{
    DuplicateCluster, DuplicateScanReport, DurableMemoryDocument, DurableMemoryStatus,
    DurableMemoryType, MemoryScope, MemoryStore,
};

impl MemoryStore {
    /// Rank Global duplicates after excluding documents that cannot be written
    /// back into Global scope. The second result counts those active documents.
    pub async fn scan_global_duplicate_clusters(
        &self,
        min_score: f64,
        max_members_per_cluster: usize,
        limit: usize,
    ) -> io::Result<(DuplicateScanReport, usize)> {
        let documents = self
            .store
            .list_memory_documents(MemoryScope::Global, None)
            .await?;
        Ok(cluster_global_memories(
            &documents,
            min_score,
            max_members_per_cluster,
            limit,
        ))
    }
}

struct Candidate<'a> {
    document: &'a DurableMemoryDocument,
    keywords: HashSet<&'a str>,
}

/// Jiandu's pinned scanner takes a whole scope and claims members greedily.
/// Use its document order and keyword Jaccard ranking after screening legacy
/// entries, so those entries cannot reserve a compatible partner.
fn cluster_global_memories(
    documents: &[DurableMemoryDocument],
    min_score: f64,
    max_members_per_cluster: usize,
    limit: usize,
) -> (DuplicateScanReport, usize) {
    let threshold = min_score.clamp(0.0, 1.0);
    let max_partners = max_members_per_cluster.max(2) - 1;
    let mut candidates = Vec::new();
    let mut scanned = 0;
    let mut skipped_unscoped = 0;

    for document in documents {
        let metadata = &document.frontmatter;
        if metadata.status != DurableMemoryStatus::Active {
            continue;
        }
        scanned += 1;
        if metadata.scope != MemoryScope::Global
            || metadata.project_key.is_some()
            || metadata.r#type == DurableMemoryType::Project
        {
            skipped_unscoped += 1;
            continue;
        }
        if !metadata.retrieval.keywords.is_empty() {
            candidates.push(Candidate {
                document,
                keywords: metadata
                    .retrieval
                    .keywords
                    .iter()
                    .map(String::as_str)
                    .collect(),
            });
        }
    }

    let mut used = vec![false; candidates.len()];
    let mut clusters = Vec::new();
    let mut clustered = 0;
    for (index, seed) in candidates.iter().enumerate() {
        if used[index] {
            continue;
        }
        let mut partners: Vec<_> = candidates
            .iter()
            .enumerate()
            .skip(index + 1)
            .filter(|(other, _)| !used[*other])
            .filter_map(|(other, candidate)| {
                let intersection = seed.keywords.intersection(&candidate.keywords).count();
                if intersection == 0 {
                    return None;
                }
                let union = seed.keywords.len() + candidate.keywords.len() - intersection;
                let score = intersection as f64 / union as f64;
                (score >= threshold).then_some((other, score))
            })
            .collect();
        partners.sort_by(|(left, left_score), (right, right_score)| {
            right_score.total_cmp(left_score).then_with(|| {
                candidates[*left]
                    .document
                    .frontmatter
                    .id
                    .cmp(&candidates[*right].document.frontmatter.id)
            })
        });
        partners.truncate(max_partners);
        let Some((_, best_score)) = partners.first() else {
            continue;
        };

        let members: Vec<_> = std::iter::once(index)
            .chain(partners.iter().map(|(other, _)| *other))
            .map(|member| {
                used[member] = true;
                let document = candidates[member].document;
                DuplicateClusterMember {
                    id: document.frontmatter.id.clone(),
                    title: document.frontmatter.title.clone(),
                    r#type: document.frontmatter.r#type,
                    snippet: derive_summary(&document.body, 200),
                }
            })
            .collect();
        clustered += members.len();
        clusters.push(DuplicateCluster {
            members,
            max_score: (best_score * 100.0).round() / 100.0,
        });
    }

    clusters.sort_by(|left, right| {
        right
            .max_score
            .total_cmp(&left.max_score)
            .then_with(|| right.members.len().cmp(&left.members.len()))
            .then_with(|| left.members[0].id.cmp(&right.members[0].id))
    });
    clusters.truncate(limit.max(1));
    (
        DuplicateScanReport {
            scope: MemoryScope::Global,
            project_key: None,
            scanned,
            clustered,
            threshold,
            clusters,
        },
        skipped_unscoped,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn write_reference(
        memory: &MemoryStore,
        title: &str,
        body: &str,
    ) -> DurableMemoryDocument {
        memory
            .write_memory(
                MemoryScope::Global,
                None,
                DurableMemoryType::Reference,
                title,
                body,
                &[],
                None,
                "fixture",
                false,
                None,
            )
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn an_unscoped_project_seed_cannot_claim_a_compatible_partner() {
        let home = tempfile::tempdir().unwrap();
        let memory = MemoryStore::new(home.path());
        let mut invalid = write_reference(&memory, "Legacy", "Synthetic source").await;
        let mut first = write_reference(&memory, "First", "First matching fact").await;
        let mut second = write_reference(&memory, "Second", "Second matching fact").await;
        // Represent old Global metadata in the input snapshot so only the
        // clustering decision uses this invalid source.
        invalid.frontmatter.r#type = DurableMemoryType::Project;
        invalid.frontmatter.retrieval.keywords = vec!["x".into(), "y".into()];
        first.frontmatter.retrieval.keywords = vec!["x".into(), "y".into(), "z".into()];
        second.frontmatter.retrieval.keywords = vec!["y".into(), "z".into()];
        let expected = vec![first.frontmatter.id.clone(), second.frontmatter.id.clone()];

        let (report, skipped) = cluster_global_memories(&[invalid, first, second], 0.6, 2, 1);
        assert_eq!(skipped, 1);
        assert_eq!(report.scanned, 3);
        assert_eq!(report.clustered, 2);
        assert_eq!(report.clusters.len(), 1);
        let ids: Vec<_> = report.clusters[0]
            .members
            .iter()
            .map(|member| member.id.clone())
            .collect();
        assert_eq!(ids, expected);
    }

    #[tokio::test]
    async fn compatible_globals_keep_jiandus_cluster_order_and_limits() {
        let home = tempfile::tempdir().unwrap();
        let memory = MemoryStore::new(home.path());
        for (title, body) in [
            (
                "Freeze v1",
                "Mobile release freeze begins Tuesday for the cut.",
            ),
            (
                "Freeze v2",
                "Mobile release freeze starts Tuesday for the release cut.",
            ),
            ("Freeze v3", "The mobile release cut freezes on Tuesday."),
            (
                "Windows v1",
                "Support rotates Windows installation reviews on Monday.",
            ),
            (
                "Windows v2",
                "Windows installation reviews rotate on Monday.",
            ),
        ] {
            write_reference(&memory, title, body).await;
        }

        let original = memory
            .scan_duplicate_clusters(MemoryScope::Global, None, 0.3, 2, 1)
            .await
            .unwrap();
        assert!(!original.clusters.is_empty());
        let (screened, skipped) = memory
            .scan_global_duplicate_clusters(0.3, 2, 1)
            .await
            .unwrap();
        assert_eq!(skipped, 0);
        assert_eq!(screened, original);
    }
}

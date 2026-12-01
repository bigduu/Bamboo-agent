use serde::Deserialize;
use std::collections::HashSet;

const START: &str = "<!-- bamboo-git-delivery:v1 -->";
const END: &str = "<!-- /bamboo-git-delivery:v1 -->";
const MAX_REPORT_BYTES: usize = 64 * 1024;
const MAX_CLAIM_BYTES: usize = 8 * 1024;
const MAX_PATHS: usize = 8;
const MAX_PATH_BYTES: usize = 512;

pub(super) const WORKER_GIT_DELIVERY_GUIDANCE: &str = concat!(
    "If reporting integrated Git work, include this block in your final result. ",
    "Supply the full submitted commit ID and up to eight repository-relative file paths. ",
    "Keep test runs and any worktree-only evidence in the detailed report.\n\n",
    "<!-- bamboo-git-delivery:v1 -->\n",
    "{\"revision\":\"full commit ID\",\"paths\":[\"relative/path\"]}\n",
    "<!-- /bamboo-git-delivery:v1 -->"
);

/// Claims from the retained Worker result. The host verifies their Git tree.
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitDeliveryClaim {
    pub revision: String,
    pub paths: Vec<String>,
}

impl GitDeliveryClaim {
    pub fn from_report(report: &str) -> Option<Self> {
        if report.len() > MAX_REPORT_BYTES {
            return None;
        }

        let mut lines = report.lines();
        if lines.by_ref().find(|line| matches!(*line, START | END))? != START {
            return None;
        }
        let encoded = lines.next()?;
        if encoded.len() > MAX_CLAIM_BYTES
            || lines.next()? != END
            || lines.any(|line| matches!(line, START | END))
        {
            return None;
        }

        let claim: Self = serde_json::from_str(encoded).ok()?;
        claim.is_valid().then_some(claim)
    }

    fn is_valid(&self) -> bool {
        let mut paths = HashSet::new();
        matches!(self.revision.len(), 40 | 64)
            && self
                .revision
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
            && (1..=MAX_PATHS).contains(&self.paths.len())
            && self.paths.iter().all(|path| {
                path.len() <= MAX_PATH_BYTES
                    && !path.contains(['\\', ':'])
                    && !path.chars().any(char::is_control)
                    && path.split('/').all(|part| !matches!(part, "" | "." | ".."))
                    && paths.insert(path)
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn report(claim: Value) -> String {
        format!("Commit claimed.\n{START}\n{claim}\n{END}\nTest output follows.")
    }

    #[test]
    fn accepts_one_bounded_git_claim_and_rejects_ambiguous_reports() {
        let revision = "a".repeat(40);
        let valid = json!({"revision":revision,"paths":["src/[literal].rs","tests/space name.rs"]});
        let text = report(valid.clone());
        let claim = GitDeliveryClaim::from_report(&text).unwrap();
        assert_eq!(claim.revision, revision);
        assert_eq!(claim.paths, ["src/[literal].rs", "tests/space name.rs"]);
        assert!(GitDeliveryClaim::from_report(&format!("{text}\n{text}")).is_none());
        assert!(GitDeliveryClaim::from_report(&format!("{END}\n{text}")).is_none());
        assert!(GitDeliveryClaim::from_report(&report(json!({
            "revision": "topic",
            "paths": ["tests/check.rs"],
        })))
        .is_none());
        for path in ["../case.rs", "tests//case.rs", "/case.rs", "C:/case.rs"] {
            assert!(GitDeliveryClaim::from_report(&report(json!({
                "revision":revision, "paths":[path]
            })))
            .is_none());
        }
        assert!(GitDeliveryClaim::from_report(&report(json!({
            "revision":revision, "paths":["case.rs","case.rs"]
        })))
        .is_none());
        assert!(GitDeliveryClaim::from_report(&report(json!({
            "revision":revision, "paths":["case.rs"], "extra":true
        })))
        .is_none());
    }
}

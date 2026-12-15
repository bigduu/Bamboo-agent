//! Shared identity, admission and revision policy for task delivery.
use bamboo_domain::{ConditionKind as Kind, ConditionWait, DeliveryRequirement, DeliverySource};
use std::collections::HashSet;

fn component(s: &str) -> bool {
    !s.is_empty()
        && s != "."
        && s != ".."
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
}

fn path(s: &str, nested: bool) -> bool {
    let parts = s.split('/').count();
    s.len() <= 256
        && (if nested {
            (2..=20).contains(&parts)
        } else {
            parts == 2
        })
        && s.split('/').all(component)
}

fn hex(s: &str, len: usize) -> bool {
    s.len() == len
        && s.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

fn instance_valid(s: &str) -> bool {
    let Some(url) = url::Url::parse(&format!("https://{s}/")).ok() else {
        return false;
    };
    s.len() <= 200
        && url.host_str().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none()
        && url.as_str() == format!("https://{s}/")
        && s.split('/').skip(1).all(component)
        && !s.contains(['@', '\\', '%'])
}

pub(crate) fn validate(w: &ConditionWait, spec: &DeliveryRequirement) -> Result<(), &'static str> {
    if !w.delivery
        || w.delivery_task.is_none()
        || spec.revision == 0
        || spec.id.len() > 80
        || !component(&spec.id)
        || !crate::delivery_targets::validate_scope(w)
    {
        return Err("Use delivery=true, an existing delivery_task, a stable requirement id and a positive revision");
    }
    let id = &w.conditions[0].target;
    let mut kinds = HashSet::new();
    if w.conditions
        .iter()
        .any(|c| c.target != *id || !kinds.insert(c.kind))
    {
        return Err("Give distinct conditions for one exact delivery target");
    }
    let deployment = kinds.contains(&Kind::DeploymentSucceeded);
    let issue = kinds.contains(&Kind::IssueClosed);
    let nested = match &spec.source {
        DeliverySource::Host {} => {
            if w.repository.is_some()
                || w.head.is_some()
                || w.base.is_some()
                || w.checkout.is_some()
                || kinds.len() != 1
                || !kinds.contains(&Kind::ProcessSucceeded)
                || !component(id)
                || id.len() > 128
                || id == "unbound"
            {
                return Err("Use an owned non-interactive process_succeeded handle without repository fields");
            }
            return Ok(());
        }
        DeliverySource::Ticket {
            submission,
            sha256,
            report,
        } => {
            if w.repository.is_some()
                || w.checkout.is_some()
                || w.base.is_some()
                || w.head.is_some()
                || !component(id)
                || id.len() > 128
                || id == "unbound"
                || submission.len() > 128
                || !component(submission)
                || !kinds.iter().all(|k| {
                    matches!(
                        k,
                        Kind::TicketAccepted | Kind::ArtifactVerified | Kind::ReportPassed
                    )
                })
                || (kinds.contains(&Kind::ArtifactVerified) || kinds.contains(&Kind::ReportPassed))
                    != sha256.is_some()
                || sha256.as_deref().is_some_and(|s| !hex(s, 64))
                || kinds.contains(&Kind::ReportPassed) != report.is_some()
                || report.as_ref().is_some_and(|r| {
                    !hex(&r.head, 40)
                        || r.tests.is_empty()
                        || r.tests.len() > 64
                        || r.tests.iter().collect::<HashSet<_>>().len() != r.tests.len()
                        || r.tests.iter().any(|t| {
                            t.trim().is_empty() || t.len() > 120 || t.chars().any(char::is_control)
                        })
                })
            {
                return Err(
                    "Bind current Ticket submission and required artifact digest or test suite",
                );
            }
            return Ok(());
        }
        DeliverySource::Gitlab {
            instance,
            project_id,
            fork,
            environment_id,
            artifact_sha256,
        } => {
            if !instance_valid(instance)
                || *project_id == 0
                || deployment != environment_id.is_some()
                || *environment_id == Some(0)
                || artifact_sha256
                    .as_deref()
                    .is_some_and(|s| !deployment || !hex(s, 64))
                || fork.as_ref().is_some_and(|f| {
                    deployment
                        || issue
                        || f.project_id == 0
                        || f.project_id == *project_id
                        || !path(&f.repository, true)
                        || Some(&f.repository) == w.repository.as_ref()
                })
            {
                return Err("Use a canonical GitLab instance, project ID and appropriate source or environment");
            }
            true
        }
        DeliverySource::Github {} => false,
    };
    if !w.repository.as_deref().is_some_and(|s| path(s, nested))
        || !kinds.iter().all(|k| k.forge())
        || (issue || deployment) && kinds.len() != 1
        || deployment && !nested
    {
        return Err("Bind a single project and object type");
    }
    if w.unbound() {
        if issue || deployment || !spec.background || w.head.is_some() {
            return Err("Only background changes awaiting a number may use unbound without a head");
        }
    } else if !id
        .parse::<u32>()
        .is_ok_and(|v| v > 0 && v.to_string() == *id)
    {
        return Err("Use a positive project-local number");
    }
    if (if issue || w.unbound() {
        w.head.is_some()
    } else {
        !w.head.as_deref().is_some_and(|s| hex(s, 40))
    }) || (if issue || deployment {
        w.base.is_some()
    } else {
        !w.base.as_deref().is_some_and(|b| {
            !b.is_empty()
                && b.len() <= 128
                && !b.chars().any(|c| c.is_whitespace() || c.is_control())
        })
    }) {
        return Err(
            "Use the exact source SHA and target branch for a change, SHA only for deployment",
        );
    }
    Ok(())
}

/// The caller can strengthen a requirement and explicitly advance its revision,
/// but cannot silently change its kind, instance, branch or bound object.
pub(crate) fn retains(old: &ConditionWait, next: &ConditionWait) -> bool {
    let (Some(a), Some(b)) = (&old.delivery_v3, &next.delivery_v3) else {
        return false;
    };
    if old == next {
        return true;
    }
    let same_source = match (&a.source, &b.source) {
        (DeliverySource::Ticket { report: x, .. }, DeliverySource::Ticket { report: y, .. }) => {
            x.as_ref().is_none_or(|before| {
                y.as_ref()
                    .is_some_and(|after| before.tests.iter().all(|test| after.tests.contains(test)))
            })
        }
        (a, b) => a == b,
    };
    a.revision.checked_add(1) == Some(b.revision)
        && same_source
        && old.repository == next.repository
        && old.base == next.base
        && old.checkout == next.checkout
        && old.conditions.iter().all(|c| {
            next.conditions
                .iter()
                .any(|n| c.kind == n.kind && (c.target == n.target || old.unbound()))
        })
}

/// Match a configured instance exactly, including any HTTPS prefix and port.
/// An SSH remote may use scp syntax but does not supply an API address.
pub fn origin_matches(raw: &str, w: &ConditionWait) -> bool {
    let Some(repo) = w.repository.as_deref() else {
        return false;
    };
    let Some(DeliverySource::Gitlab { instance, fork, .. }) = w.source() else {
        return crate::status::repository_matches(raw, repo);
    };
    let expected = fork.as_ref().map_or(repo, |f| f.repository.as_str());
    let scp = raw
        .strip_prefix("git@")
        .and_then(|s| s.split_once(':'))
        .map(|(h, p)| format!("ssh://git@{h}/{p}"));
    let Ok(parsed) = url::Url::parse(scp.as_deref().unwrap_or(raw)) else {
        return false;
    };
    if !matches!(parsed.scheme(), "https" | "ssh")
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || parsed.password().is_some()
        || !matches!(parsed.username(), "" | "git")
        || raw.contains(['%', '\\'])
        || raw.split('/').any(|p| matches!(p, "." | ".."))
    {
        return false;
    }
    let Some(host) = parsed.host_str() else {
        return false;
    };
    let port = parsed.port().map(|p| format!(":{p}")).unwrap_or_default();
    let path = parsed.path().trim_end_matches('/');
    let path = path.strip_suffix(".git").unwrap_or(path);
    format!("{host}{port}{path}") == format!("{instance}/{expected}")
}

/// Only content returned by the scoped managed-artifact reader is admissible.
/// A valid digest of a report is not by itself evidence of passing tests.
pub fn report_status(
    requirement: &bamboo_domain::ReportRequirement,
    bytes: &[u8],
) -> bamboo_domain::Observation {
    use bamboo_domain::Observation::*;
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Report {
        head: String,
        tests: Vec<Case>,
    }
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Case {
        name: String,
        passed: bool,
    }
    let Ok(report) = serde_json::from_slice::<Report>(bytes) else {
        return Unavailable;
    };
    if report.head != requirement.head {
        return RevisionChanged;
    }
    let mut names = HashSet::new();
    for case in &report.tests {
        if !case.passed || !names.insert(case.name.as_str()) {
            return Failed;
        }
    }
    if names.is_empty()
        || requirement
            .tests
            .iter()
            .any(|t| !names.contains(t.as_str()))
    {
        return Failed;
    }
    Satisfied
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::Observation::*;
    #[test]
    fn report_needs_the_current_revision_and_every_test() {
        let r = bamboo_domain::ReportRequirement {
            head: "abc".into(),
            tests: vec!["login".into()],
        };
        let check = |cases: serde_json::Value| {
            report_status(
                &r,
                serde_json::json!({"head":"abc","tests":cases})
                    .to_string()
                    .as_bytes(),
            )
        };
        let pass = serde_json::json!({"name":"login","passed":true});
        assert_eq!(check(serde_json::json!([pass])), Satisfied);
        assert_eq!(check(serde_json::json!([pass, pass])), Failed);
        assert_eq!(check(serde_json::json!([])), Failed);
        assert_eq!(
            check(serde_json::json!([{"name":"other","passed":true}])),
            Failed
        );
        assert_eq!(
            check(serde_json::json!([{"name":"login","passed":false}])),
            Failed
        );
        assert_eq!(
            report_status(&r, br#"{"head":"old","tests":[]}"#),
            RevisionChanged
        );
        assert_eq!(report_status(&r, b"passed"), Unavailable);
    }
}

//! Upgrading an existing bundle requires explicit consent for both versions.
//! Initial install remains a non-replacing operation in the producer CLI.
use super::*;

#[cfg(target_os = "macos")]
mod macos;
#[cfg(target_os = "macos")]
mod stage;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppUpdateRequest {
    pub(super) artifact_id: String,
    pub(super) app_version: String,
}

fn version(value: &str) -> Option<[u64; 3]> {
    let mut parts = value.split('.');
    let mut numbers = [0; 3];
    for number in &mut numbers {
        let part = parts.next()?;
        if !part.bytes().all(|b| b.is_ascii_digit()) || (part.len() > 1 && part.starts_with('0')) {
            return None;
        }
        *number = part.parse().ok()?;
    }
    parts.next().is_none().then_some(numbers)
}

fn eligible(app: &AppReport, artifact: &AppArtifact) -> Result<(), &'static str> {
    if !app.success || app.state != AppStateKind::Installed {
        return Err("app_not_installed");
    }
    if app.signing.as_deref() != Some("ad_hoc") || app.development != Some(true) {
        return Err("app_not_managed");
    }
    let old = app.version.as_deref().and_then(version);
    if !matches!((old, version(&artifact.version)), (Some(a), Some(b)) if a < b) {
        return Err("app_not_older");
    }
    Ok(())
}

pub(super) fn availability(
    prerequisite: Option<&'static str>,
    app: Option<&AppReport>,
    artifact: Option<&AppArtifact>,
) -> Availability {
    let reason = prerequisite.or_else(|| {
        let (Some(app), Some(artifact)) = (app, artifact) else {
            return Some("app_status_unavailable");
        };
        if let Err(reason) = eligible(app, artifact) {
            return Some(reason);
        }
        #[cfg(target_os = "macos")]
        return macos::destination(app).err();
        #[cfg(not(target_os = "macos"))]
        Some("unsupported_host")
    });
    Availability {
        available: reason.is_none(),
        reason,
    }
}

impl AppUpdateRequest {
    pub(super) fn check<'a>(
        &self,
        setup: &'a Setup,
    ) -> Result<(&'a AppReport, &'a AppArtifact), &'static str> {
        if !setup.update.available {
            return Err(setup.update.reason.unwrap_or("setup_unavailable"));
        }
        let app = setup.app.as_ref().ok_or("app_changed")?;
        let artifact = setup.artifact.as_ref().ok_or("artifact_changed")?;
        if self.artifact_id != artifact.artifact_id {
            return Err("artifact_changed");
        }
        if app.version.as_ref() != Some(&self.app_version) {
            return Err("app_changed");
        }
        Ok((app, artifact))
    }
}

async fn update_locked(
    state: web::Data<AppState>,
    request: AppUpdateRequest,
) -> Result<Setup, &'static str> {
    let catalog = accepted_catalog();
    let setup = inspect_locked(&state, Host::detect(), &catalog)
        .await
        .map_err(|_| "invalid_registry")?
        .report;
    let (app, artifact) = request.check(&setup)?;
    #[cfg(target_os = "macos")]
    {
        let destination = macos::destination(app)?;
        destination.check_quit()?;
        let (_temporary, archive) = download_archive(artifact).await?;
        let prepared = stage::prepare(&archive, artifact, destination.applications()).await?;

        // Revalidate policy, installed package, current app and signed artifact after staging.
        let fresh = inspect_locked(&state, Host::detect(), &catalog)
            .await
            .map_err(|_| "invalid_registry")?
            .report;
        let (current, target) = request.check(&fresh)?;
        if target != artifact {
            return Err("artifact_changed");
        }
        if macos::destination(current)? != destination {
            return Err("app_changed");
        }
        let _service_lock = macos::lock_service()?;
        destination
            .replace(prepared, async {
                let status = inspect_locked(&state, Host::detect(), &catalog)
                    .await
                    .ok()?
                    .report;
                (confirmed(&status, artifact)
                    && status.artifact.as_ref() == Some(artifact)
                    && status.app.as_ref()?.path == app.path)
                    .then_some(status)
            })
            .await
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = (app, artifact);
        Err("unsupported_host")
    }
}

pub async fn update_nova_app(
    state: web::Data<AppState>,
    body: web::Json<AppUpdateRequest>,
) -> HttpResponse {
    match run_owned_operation(state.clone(), update_locked(state, body.into_inner())).await {
        Ok(Ok(report)) => HttpResponse::Ok().json(report),
        result => {
            let reason = match result {
                Ok(Err(reason)) => reason,
                _ => "update_failed",
            };
            HttpResponse::Conflict().json(serde_json::json!({
                "error": {"type": "official_nova_unavailable", "reason": reason}
            }))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_strictly_older_development_apps_are_candidates() {
        let mut artifact = accepted_catalog().app.unwrap();
        artifact.version = "0.3.10".into();
        let mut app: AppReport = serde_json::from_value(serde_json::json!({
            "state":"installed","success":true,"version":"0.3.9","signing":"ad_hoc","development":true,
            "connector_compatible":false,"message":"existing","next_action":"update"
        })).unwrap();
        assert!(eligible(&app, &artifact).is_ok());
        assert_eq!(
            availability(Some("publisher_not_trusted"), Some(&app), Some(&artifact)).reason,
            Some("publisher_not_trusted")
        );
        app.signing = Some("developer_id".into());
        assert_eq!(eligible(&app, &artifact), Err("app_not_managed"));
        app.signing = Some("ad_hoc".into());
        app.development = Some(false);
        assert_eq!(eligible(&app, &artifact), Err("app_not_managed"));
        app.development = Some(true);
        for value in [
            "0.3.10", "0.3.11", "0.4.0", "1.0.0", "0.3.2-rc", "0.3.1.0", "0.3.01", "0.3.+2",
            "0.3.", "0.3",
        ] {
            app.version = Some(value.into());
            assert_eq!(eligible(&app, &artifact), Err("app_not_older"));
        }
        app.state = AppStateKind::Missing;
        assert_eq!(eligible(&app, &artifact), Err("app_not_installed"));
    }
}

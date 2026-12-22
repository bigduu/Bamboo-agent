//! Jiandu's desktop application is independently installable. Its ZIP includes
//! its own helper and never writes to the managed npm connector or memory store.
#[cfg(target_os = "macos")]
use super::super::desktop_app::{download_archive, macos, stage, verification, Product};
use super::super::desktop_app::{run_owned_operation, AppArtifact};
use super::*;
use bamboo_plugin::release::stable;

pub(super) mod release;

#[derive(Serialize, PartialEq, Eq)]
#[serde(tag = "state", rename_all = "snake_case")]
enum App {
    Missing {
        path: std::path::PathBuf,
    },
    Installed {
        path: std::path::PathBuf,
        version: String,
        signing: &'static str,
        development: bool,
    },
}

#[derive(Serialize)]
pub(super) struct Desktop {
    launch_verification: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    launch_result: Option<&'static str>,
    local_signing: bool,
    app: Option<App>,
    artifact: Option<AppArtifact>,
    install: Availability,
    update: Availability,
}

fn policy(
    host: &Host,
    trust: &PluginTrustConfig,
    target: &AppArtifact,
) -> Result<(), &'static str> {
    if !host.supported || host.os != "macos" || !matches!(host.arch.as_str(), "aarch64" | "x86_64")
    {
        return Err("unsupported_host");
    }
    if let Some(reason) = trust_reason(trust, None, false) {
        return Err(reason);
    }
    if !trust.is_host_trusted(&target.url) {
        return Err("source_not_trusted");
    }
    Ok(())
}

fn report(result: Result<App, &'static str>, target: AppArtifact) -> Desktop {
    let availability = |reason: Option<&'static str>| Availability {
        available: reason.is_none(),
        reason,
    };
    let (install, update) = match &result {
        Err(reason) => (Some(*reason), Some(*reason)),
        Ok(App::Missing { .. }) => (None, Some("app_not_installed")),
        Ok(App::Installed { version, .. }) => {
            let older =
                matches!((stable(version),stable(&target.version)), (Some(a),Some(b)) if a < b);
            (Some("app_not_missing"), (!older).then_some("app_not_older"))
        }
    };
    Desktop {
        launch_verification: cfg!(target_os = "macos") && install != Some("unsupported_host"),
        launch_result: None,
        local_signing: cfg!(target_os = "macos"),
        app: result.ok(),
        artifact: (install != Some("unsupported_host")).then_some(target),
        install: availability(install),
        update: availability(update),
    }
}

#[cfg(target_os = "macos")]
async fn inspect(
    locations: &macos::Locations,
    create: bool,
) -> Result<(App, Option<macos::Destination>), &'static str> {
    let (path, destination) = locations.locate(Product::Jiandu, create)?;
    let app = if destination.is_some() {
        let version = stage::inspect_jiandu(&path).await?;
        App::Installed {
            path,
            version,
            signing: "ad_hoc",
            development: true,
        }
    } else {
        App::Missing { path }
    };
    Ok((app, destination))
}

pub(super) async fn observe(
    host: &Host,
    trust: &PluginTrustConfig,
    target: AppArtifact,
) -> Desktop {
    let status = async {
        policy(host, trust, &target)?;
        #[cfg(target_os = "macos")]
        return inspect(&macos::Locations::current()?, false)
            .await
            .map(|(app, _)| app);
        #[cfg(not(target_os = "macos"))]
        Err("unsupported_host")
    }
    .await;
    report(status, target)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstallRequest {
    artifact_id: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateRequest {
    artifact_id: String,
    app_version: String,
}

enum Action {
    Install(InstallRequest),
    Update(UpdateRequest),
}

impl Action {
    #[cfg(target_os = "macos")]
    fn check_destination(
        &self,
        destination: Option<&macos::Destination>,
    ) -> Result<(), &'static str> {
        // Never reinterpret a first install as permission to replace a copy
        // published by another installer after the passive status check.
        match (self, destination) {
            (Self::Install(_), None) => Ok(()),
            (Self::Update(_), Some(dest)) => dest.check_quit(),
            _ => Err("app_changed"),
        }
    }

    fn check(&self, setup: &Desktop) -> Result<(), &'static str> {
        let (id, status) = match self {
            Self::Install(req) => (&req.artifact_id, &setup.install),
            Self::Update(req) => (&req.artifact_id, &setup.update),
        };
        if !status.available {
            return Err(status.reason.unwrap_or("setup_unavailable"));
        }
        if setup.artifact.as_ref().is_none_or(|a| a.artifact_id != *id) {
            return Err("artifact_changed");
        }
        if let Self::Update(req) = self {
            if !matches!(&setup.app, Some(App::Installed{version,..}) if *version == req.app_version)
            {
                return Err("app_changed");
            }
        }
        Ok(())
    }
}

#[cfg(target_os = "macos")]
async fn validate_original(
    locations: &macos::Locations,
    desktop: &Desktop,
    original: Option<&macos::Destination>,
) -> Result<(), &'static str> {
    let (current, destination) = inspect(locations, false).await?;
    if destination.as_ref() != original || Some(&current) != desktop.app.as_ref() {
        return Err("app_changed");
    }
    Ok(())
}

async fn change(state: web::Data<AppState>, action: Action) -> Result<Setup, &'static str> {
    let host = Host::detect();
    let trust = state.config.read().await.plugin_trust.clone();
    let target = release::resolve(&state, &host).await;
    let desktop = observe(&host, &trust, target).await;
    action.check(&desktop)?;
    #[cfg(target_os = "macos")]
    {
        let locations = macos::Locations::current()?;
        let (path, original) = locations.locate(Product::Jiandu, true)?;
        action.check_destination(original.as_ref())?;
        let target = desktop.artifact.as_ref().ok_or("artifact_unavailable")?;
        let (_temp, archive) = download_archive(target).await?;
        let prepared = stage::prepare(
            Product::Jiandu,
            &archive,
            target,
            path.parent().ok_or("app_changed")?,
        )
        .await?;
        policy(&host, &state.config.read().await.plugin_trust, target)?;
        let (destination, update) = match original {
            Some(dest) => (dest, Some(prepared)),
            None => {
                validate_original(&locations, &desktop, None).await?;
                (
                    macos::install(
                        Product::Jiandu,
                        path.parent().ok_or("app_changed")?,
                        prepared,
                    )?,
                    None,
                )
            }
        };
        let check_policy = async || policy(&host, &state.config.read().await.plugin_trust, target);
        let (_, outcome) = verification::finish(
            &destination, update, &archive, target,
            async || {
                check_policy().await?;
                if matches!(action, Action::Update(_)) {
                    validate_original(&locations, &desktop, Some(&destination)).await
                } else {
                    let (current, dest) = inspect(&locations, false).await?;
                    if dest.as_ref() != Some(&destination) ||
                        !matches!(current, App::Installed{version,..} if version == target.version) {
                        return Err("app_changed");
                    }
                    Ok(())
                }
            },
            async || {
                check_policy().await?;
                locations.locate(Product::Jiandu, false)?;
                Ok(())
            },
        ).await?;
        let mut report = setup_locked(&state, host, &accepted_catalog(), Some(target.clone()))
            .await
            .map_err(|_| "invalid_registry")?;
        let verified = report.desktop.as_mut().ok_or("launch_unconfirmed")?;
        if !matches!(&verified.app, Some(App::Installed{version,..}) if version == &target.version)
        {
            return Err("launch_unconfirmed");
        }
        verified.launch_result = Some(outcome);
        Ok(report)
    }
    #[cfg(not(target_os = "macos"))]
    Err("unsupported_host")
}

async fn respond(state: web::Data<AppState>, action: Action) -> HttpResponse {
    let install = matches!(action, Action::Install(_));
    let failure = if install {
        "install_failed"
    } else {
        "update_failed"
    };
    match run_owned_operation(state.clone(), change(state, action))
        .await
        .unwrap_or(Err(failure))
    {
        Ok(report) if install => HttpResponse::Created().json(report),
        Ok(report) => HttpResponse::Ok().json(report),
        Err(reason) => HttpResponse::Conflict().json(
            serde_json::json!({"error":{"type":"official_jiandu_unavailable","reason":reason}}),
        ),
    }
}

pub async fn install_jiandu_app(
    state: web::Data<AppState>,
    body: web::Json<InstallRequest>,
) -> HttpResponse {
    respond(state, Action::Install(body.into_inner())).await
}

pub async fn update_jiandu_app(
    state: web::Data<AppState>,
    body: web::Json<UpdateRequest>,
) -> HttpResponse {
    respond(state, Action::Update(body.into_inner())).await
}

#[cfg(test)]
mod tests;

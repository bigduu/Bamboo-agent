//! A delivery is complete only after LaunchServices opens the exact published
//! executable. Only a definite, quiescent failure permits one fresh staging.
use super::{launch, macos, macos::Destination, stage, AppArtifact, Product};
use std::path::Path;
use tempfile::TempDir;

type Result<T> = std::result::Result<T, &'static str>;

pub(in super::super) async fn finish<T>(
    original: &Destination,
    update: Option<TempDir>,
    archive: &Path,
    artifact: &AppArtifact,
    authorize_swap: impl AsyncFn() -> Result<()>,
    confirm: impl AsyncFn() -> Result<T>,
) -> Result<(T, &'static str)> {
    let product = original.product();
    run(
        original,
        update,
        async || stage::prepare(product, archive, artifact, original.applications()).await,
        async || {
            authorize_swap().await?;
            launch::before_swap(product, &original.path())?;
            match product {
                Product::Nova => macos::lock_service().map(Some),
                Product::Jiandu => Ok(None),
            }
        },
        async |live, lock| {
            let path = live.path();
            if stage::inspect_installed(product, &path).await? != artifact.version {
                return Err("app_changed");
            }
            // Re-read publisher policy after the native checks, including on repair.
            let status = confirm().await?;
            live.unchanged()?;
            // Nova needs its own service lock while starting.
            drop(lock);
            launch::probe(product, &path).await?;
            live.unchanged()?;
            Ok(status)
        },
    )
    .await
}

// First installs have already been published exclusively. Updates keep the
// old bundle until launch is confirmed. A failed swap returns launch_failed
// only *after* the original has been atomically restored.
async fn run<T, Guard>(
    original: &Destination,
    update: Option<TempDir>,
    restage: impl AsyncFnOnce() -> Result<TempDir>,
    authorize: impl AsyncFn() -> Result<Option<Guard>>,
    check: impl AsyncFn(&Destination, Option<Guard>) -> Result<T>,
) -> Result<(T, &'static str)> {
    let swap = async |stage| {
        let guard = authorize().await?;
        original
            .replace(stage, async |live| check(live, guard).await)
            .await
    };
    let upgrading = update.is_some();
    let result = match update {
        Some(stage) => swap(stage).await,
        None => check(original, None).await,
    };
    match result {
        Ok(status) => return Ok((status, "opened")),
        Err("launch_failed") => (),
        Err(reason) => return Err(reason),
    }
    original.unchanged()?;
    original.check_quit().map_err(|_| "launch_unconfirmed")?;
    let prepared = restage().await?;
    match swap(prepared).await {
        Ok(status) => Ok((status, "repaired")),
        Err("launch_failed") if upgrading => Err("launch_rolled_back"),
        Err(reason) => Err(reason),
    }
}

#[cfg(test)]
mod tests;

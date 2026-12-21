use super::*;
use std::{cell::Cell, fs};

fn stage_fixture(root: &Path, product: Product, value: &str) -> TempDir {
    let stage = tempfile::tempdir_in(root).unwrap();
    let app = stage.path().join(product.bundle());
    fs::create_dir(&app).unwrap();
    fs::write(app.join("version"), value).unwrap();
    stage
}

async fn exercise(product: Product, update: bool, first: Result<()>, second: Result<()>) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let initial = if update { "previous" } else { "new" };
    let destination = macos::install(product, root, stage_fixture(root, product, initial)).unwrap();
    let version = || fs::read_to_string(destination.path().join("version")).unwrap();
    let prepared = update.then(|| stage_fixture(root, product, "new"));
    let attempts = Cell::new(0);
    let swaps = Cell::new(0);
    let result = run(
        &destination,
        prepared,
        async || {
            assert_eq!(attempts.get(), 1);
            assert_eq!(version(), initial);
            Ok(stage_fixture(root, product, "fresh"))
        },
        async || {
            swaps.set(swaps.get() + 1);
            Ok(Some(()))
        },
        async |live, guard| {
            live.unchanged()?;
            assert_eq!(live.path(), destination.path());
            assert_eq!(guard.is_some(), update || attempts.get() > 0);
            attempts.set(attempts.get() + 1);
            if attempts.get() == 1 {
                assert_eq!(version(), "new");
                first
            } else {
                assert_eq!(version(), "fresh");
                second
            }
        },
    )
    .await;
    let repaired = first == Err("launch_failed");
    assert_eq!(attempts.get(), 1 + i32::from(repaired));
    assert_eq!(swaps.get(), i32::from(update) + i32::from(repaired));
    match (first, second) {
        (Ok(_), _) => {
            assert_eq!(result, Ok(((), "opened")));
            assert_eq!(version(), "new");
        }
        (Err("launch_failed"), Ok(_)) => {
            assert_eq!(result, Ok(((), "repaired")));
            assert_eq!(version(), "fresh");
        }
        (Err("launch_failed"), Err("launch_failed")) => {
            assert_eq!(
                result,
                Err(if update {
                    "launch_rolled_back"
                } else {
                    "launch_failed"
                })
            );
            destination.unchanged().unwrap();
            assert_eq!(version(), initial);
        }
        (Err("launch_unconfirmed"), _) => {
            assert_eq!(result, Err("launch_unconfirmed"));
            assert_eq!(version(), "new");
            if update {
                let backup = fs::read_dir(root)
                    .unwrap()
                    .flatten()
                    .map(|entry| entry.path().join(product.bundle()).join("version"))
                    .find(|p| p.exists())
                    .unwrap();
                assert_eq!(fs::read_to_string(backup).unwrap(), "previous");
                return;
            }
        }
        _ => unreachable!(),
    }
    assert_eq!(fs::read_dir(root).unwrap().count(), 1);
}

#[tokio::test]
async fn both_products_verify_both_operations_and_only_repair_definite_failure_once() {
    for product in [Product::Nova, Product::Jiandu] {
        for update in [false, true] {
            exercise(product, update, Ok(()), Ok(())).await;
            exercise(product, update, Err("launch_failed"), Ok(())).await;
            exercise(product, update, Err("launch_failed"), Err("launch_failed")).await;
            exercise(product, update, Err("launch_unconfirmed"), Ok(())).await;
        }
    }
}

#[tokio::test]
async fn revoked_authorization_blocks_repair_and_keeps_the_original() {
    let dir = tempfile::tempdir().unwrap();
    let stage = |value| stage_fixture(dir.path(), Product::Jiandu, value);
    let dest = macos::install(Product::Jiandu, dir.path(), stage("old")).unwrap();
    let result = run(
        &dest,
        None,
        async || Ok(stage("new")),
        async || Err::<Option<()>, _>("publisher_not_trusted"),
        async |_, _| Err::<(), _>("launch_failed"),
    )
    .await;
    assert_eq!(result, Err("publisher_not_trusted"));
    dest.unchanged().unwrap();
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}

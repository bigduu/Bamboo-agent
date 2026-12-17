use super::*;

#[tokio::test]
async fn reports_offline_files_and_shares_running_task() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("pack");
    let path = || Ok(dir.clone());
    let mut job = Installer::default();
    let report = job.report(path(), false).await;
    assert_eq!(
        serde_json::to_value(report).unwrap(),
        serde_json::json!({
            "status": "missing", "received_bytes": 0, "total_bytes": 45_053_742
        })
    );
    assert!(!dir.exists());
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join("tokenizer.json"), b"partial").unwrap();
    assert_eq!(job.report(path(), false).await.status, Status::Invalid);
    let (tx, rx) = tokio::sync::oneshot::channel();
    job.task = Some(tokio::spawn(async move { rx.await.unwrap() }));
    job.progress.store(512, Ordering::Relaxed);
    for install in [false, true] {
        let report = job.report(path(), install).await;
        assert_eq!(report.status, Status::Downloading);
        assert_eq!(report.received_bytes, 512);
    }
    tx.send(Err(Failure::Network)).unwrap();
    while !job.task.as_ref().unwrap().is_finished() {
        tokio::task::yield_now().await;
    }
    let report = job.report(path(), false).await;
    assert_eq!(report.status, Status::Failed);
    assert_eq!(report.error, Some(Failure::Network));
}

#[tokio::test]
#[ignore = "downloads the public MiniLM release to a temporary directory"]
async fn download_release_and_repair_offline_pack() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("models/minilm-zh-en-v1");
    let path = || Ok(dir.clone());
    let mut job = Installer::default();
    for _ in 0..2 {
        assert_eq!(job.report(path(), true).await.status, Status::Downloading);
        loop {
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            let report = job.report(path(), false).await;
            if report.status != Status::Downloading {
                assert_eq!(report.status, Status::Ready, "{report:?}");
                break;
            }
        }
        assert_eq!(job.report(path(), true).await.status, Status::Ready);
        assert!(dir.join("LICENSE-2.0.txt").is_file());
        assert!(dir.join("SOURCE.txt").is_file());
        std::fs::write(dir.join("model.onnx"), b"damaged").unwrap();
        assert_eq!(job.report(path(), false).await.status, Status::Invalid);
        std::fs::write(dir.join("user-file"), b"keep").unwrap();
    }
    assert_eq!(std::fs::read(dir.join("user-file")).unwrap(), b"keep");
}

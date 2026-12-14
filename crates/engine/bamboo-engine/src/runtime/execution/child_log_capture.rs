pub(crate) struct ChildLogGuard {
    _capture: tracing::subscriber::DefaultGuard,
    _interest: tracing::Dispatch,
}

pub(crate) fn capture_child_log() -> (tempfile::NamedTempFile, ChildLogGuard) {
    // With just one registered dispatch, tracing-core 0.1.36 can cache
    // 'never' when an unscoped thread first hits a shared callsite. Keep
    // a second, disabled dispatch alive without installing it globally.
    let interest = tracing::Dispatch::new(
        tracing_subscriber::fmt()
            .with_max_level(tracing_subscriber::filter::LevelFilter::OFF)
            .with_writer(std::io::sink)
            .finish(),
    );
    let log = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_max_level(tracing::Level::INFO)
        .with_writer(std::sync::Mutex::new(log.reopen().unwrap()))
        .finish();
    let capture = tracing::subscriber::set_default(subscriber);
    (
        log,
        ChildLogGuard {
            _capture: capture,
            _interest: interest,
        },
    )
}

#[test]
fn child_log_capture_survives_first_use_on_an_unscoped_thread() {
    fn emit(child: &str) {
        tracing::warn!(child, "watchdog capture probe");
        tracing::info!(child, "cancellation capture probe");
    }

    let (log, capture) = capture_child_log();
    std::thread::spawn(|| emit("other-child")).join().unwrap();
    emit("observed-child");
    std::thread::spawn(|| emit("other-child")).join().unwrap();
    drop(capture);

    let output = std::fs::read_to_string(log.path()).unwrap();
    for message in ["watchdog capture probe", "cancellation capture probe"] {
        assert!(
            output
                .lines()
                .any(|line| line.contains("observed-child") && line.contains(message)),
            "missing {message} in {output:?}"
        );
    }
    assert!(!output.contains("other-child"), "{output}");
}

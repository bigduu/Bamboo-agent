//! Redirected headless traces can write hundreds of lines per request.
//! Keep stderr off the execution thread. A bounded queue applies backpressure
//! instead of dropping events. Stdout and interactive diagnostics are untouched.
use std::io::{self, BufWriter, Write};
use std::sync::{mpsc, OnceLock};
use std::time::{Duration, Instant};

enum Item {
    Bytes(Vec<u8>),
    Flush(mpsc::Sender<io::Result<()>>),
}

#[derive(Clone, Default)]
pub(super) struct Diagnostics(Option<mpsc::SyncSender<Item>>);

static SINK: OnceLock<Diagnostics> = OnceLock::new();

pub(super) fn writer(headless: bool) -> Diagnostics {
    #[cfg(unix)]
    {
        use std::os::fd::AsFd;
        if headless {
            return SINK
                .get_or_init(|| {
                    let Ok(fd) = io::stderr().as_fd().try_clone_to_owned() else {
                        return Diagnostics::default();
                    };
                    let file = std::fs::File::from(fd);
                    if file.metadata().is_ok_and(|m| m.is_file()) {
                        return Diagnostics::spawn(file).unwrap_or_default();
                    }
                    Diagnostics::default()
                })
                .clone();
        }
    }
    let _ = headless;
    Diagnostics::default()
}

pub(super) fn drain() {
    if let Some(sink) = SINK.get() {
        let _ = sink.clone().flush();
    }
}

impl Diagnostics {
    fn spawn(output: impl Write + Send + 'static) -> io::Result<Self> {
        let (tx, rx) = mpsc::sync_channel(128);
        std::thread::Builder::new()
            .name("bamboo-stderr".into())
            .spawn(move || {
                let mut output = BufWriter::with_capacity(64 * 1024, output);
                while let Ok(mut item) = rx.recv() {
                    let deadline = Instant::now() + Duration::from_millis(8);
                    loop {
                        match item {
                            Item::Bytes(bytes) => {
                                if output.write_all(&bytes).is_err() {
                                    return;
                                }
                            }
                            Item::Flush(ack) => {
                                let _ = ack.send(output.flush());
                                break;
                            }
                        }
                        let left = deadline.saturating_duration_since(Instant::now());
                        if !left.is_zero() {
                            if let Ok(next) = rx.recv_timeout(left) {
                                item = next;
                                continue;
                            }
                        }
                        if output.flush().is_err() {
                            return;
                        }
                        break;
                    }
                }
            })?;
        Ok(Self(Some(tx)))
    }
}

impl Write for Diagnostics {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if let Some(tx) = &self.0 {
            if tx.send(Item::Bytes(bytes.to_owned())).is_ok() {
                return Ok(bytes.len());
            }
        }
        io::stderr().write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        if let Some(tx) = &self.0 {
            let (ack, wait) = mpsc::channel();
            tx.send(Item::Flush(ack))
                .map_err(|_| io::ErrorKind::BrokenPipe)?;
            return wait.recv().map_err(|_| io::ErrorKind::BrokenPipe)?;
        }
        io::stderr().flush()
    }
}

#[test]
fn flush_includes_every_queued_record_in_order() -> io::Result<()> {
    use std::sync::{Arc, Mutex};
    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<u8>>>);
    impl Write for Capture {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let out = Capture::default();
    let mut sink = Diagnostics::spawn(out.clone())?;
    let bytes = (0..=255).cycle().take(130_000).collect::<Vec<u8>>();
    for part in bytes.chunks(171) {
        sink.write_all(part)?;
    }
    sink.clone().flush()?;
    assert_eq!(*out.0.lock().unwrap(), bytes);
    Ok(())
}

//! Run alone (process CPU clock and tracing subscriber are process-wide).
//! BAMBOO_BENCH_MIB=35 BAMBOO_BENCH_EVENTS=100 cargo test --locked --release
//! -p bamboo-engine --lib child_token_history_benchmark -- --ignored --nocapture
//! Set BAMBOO_BENCH_OBSERVER=0 to omit public projection, or BAMBOO_BENCH_SAVE_EVERY=10
//! to commit a new root generation before every tenth timed token.
use super::*;
use std::time::Instant;
use tracing::{field::Visit, Event, Subscriber};
use tracing_subscriber::{layer::Context, prelude::*, Layer};

#[derive(Default, Clone, Copy)]
struct Counts {
    checks: u64,
    reads: u64,
    bytes: u64,
}

impl Visit for Counts {
    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        match field.name() {
            "checks" => self.checks += value,
            "main_bytes" => {
                self.reads += 1;
                self.bytes += value;
            }
            _ => {}
        }
    }
    fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
}

struct Counter(Arc<Mutex<Counts>>);
impl<S: Subscriber> Layer<S> for Counter {
    fn enabled(&self, meta: &tracing::Metadata<'_>, _: Context<'_, S>) -> bool {
        meta.target() == "bamboo.child_proof"
    }

    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        event.record(&mut *self.0.lock().unwrap());
    }
}

struct Projection(mpsc::UnboundedSender<PublicActorEvent>);
impl ActorEventObserver for Projection {
    fn publish(&self, event: PublicActorEvent) {
        self.0.send(event).unwrap();
    }
}

#[cfg(windows)]
fn cpu() -> Duration {
    use windows_sys::Win32::Foundation::FILETIME;
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, GetProcessTimes};

    let mut created = FILETIME::default();
    let mut exited = FILETIME::default();
    let mut kernel = FILETIME::default();
    let mut user = FILETIME::default();
    // SAFETY: the pseudo-handle is for this process and all four outputs are live.
    let ok = unsafe {
        GetProcessTimes(
            GetCurrentProcess(),
            &mut created,
            &mut exited,
            &mut kernel,
            &mut user,
        )
    };
    assert_ne!(ok, 0, "{}", std::io::Error::last_os_error());
    let ticks = |t: FILETIME| (u64::from(t.dwHighDateTime) << 32) | u64::from(t.dwLowDateTime);
    Duration::from_nanos((ticks(kernel) + ticks(user)) * 100)
}

#[cfg(unix)]
fn cpu() -> Duration {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: ts is valid writable storage for the process CPU clock.
    assert_eq!(
        unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, &mut ts) },
        0
    );
    Duration::new(ts.tv_sec as u64, ts.tv_nsec as u32)
}

fn setting(name: &str, default: usize) -> usize {
    std::env::var(name).map_or(default, |s| s.parse().unwrap())
}

#[tokio::test]
#[ignore = "isolated release benchmark with synthetic Child and Root history"]
async fn child_token_history_benchmark() {
    let mib = setting("BAMBOO_BENCH_MIB", 35);
    let n = setting("BAMBOO_BENCH_EVENTS", 100);
    let observe = setting("BAMBOO_BENCH_OBSERVER", 1) != 0;
    let save_every = setting("BAMBOO_BENCH_SAVE_EVERY", 0);
    assert!(mib > 0 && n > 0);
    let counts = Arc::new(Mutex::new(Counts::default()));
    tracing::subscriber::set_global_default(
        tracing_subscriber::registry().with(Counter(counts.clone())),
    )
    .unwrap();
    let f = Fixture::with_history(None, mib).await;
    f.store.flush_search_index().await;
    let mut root = f
        .store
        .load_session(&f.owner.root_session_id)
        .await
        .unwrap()
        .unwrap();
    let (input, rx) = mpsc::channel(1);
    let (tx, mut output) = mpsc::channel(1);
    let (sink, mut projections) = mpsc::unbounded_channel();
    let observer = observe.then(|| Arc::new(Projection(sink)) as Arc<dyn ActorEventObserver>);
    let task = tokio::spawn(forward(
        f.store.clone(),
        f.owner.clone(),
        observer,
        rx,
        tx,
        f.cancel.clone(),
    ));
    if observe {
        let first = projections.recv().await.unwrap();
        assert_eq!(first.class, PublicActorEventClass::Lifecycle);
        assert_eq!(first.source_order.sequence, 1);
    }
    let mut times = Vec::with_capacity(n);
    let mut cpu_time = Duration::ZERO;
    let mut saves = Duration::ZERO;
    // Token zero primes the forwarder and both Main generations. Exclude setup,
    // lifecycle and warmup from steady-state counts, including without an observer.
    for i in 0..=n {
        if i > 0 && save_every > 0 && i % save_every == 0 {
            let start = Instant::now();
            root.add_message(Message::user(format!("checkpoint {i}")));
            root.updated_at = root.created_at + chrono::Duration::seconds(i as i64);
            f.store.save_session(&root).await.unwrap();
            f.store.flush_search_index().await;
            saves += start.elapsed();
        }
        let content = format!("token-{i}");
        let before = cpu();
        let start = Instant::now();
        input
            .send(AgentEvent::Token {
                content: content.clone(),
            })
            .await
            .unwrap();
        assert!(
            matches!(output.recv().await, Some(AgentEvent::Token { content: got }) if got == content)
        );
        if observe {
            let public = projections.recv().await.unwrap();
            assert_eq!(public.class, PublicActorEventClass::Ephemeral);
            assert_eq!(public.source_order.sequence, i as u64 + 2);
        }
        let elapsed = start.elapsed();
        if i == 0 {
            *counts.lock().unwrap() = Counts::default();
        } else {
            cpu_time += cpu() - before;
            times.push(elapsed.as_micros());
        }
    }
    drop(input);
    task.await.unwrap().unwrap();
    assert!(output.recv().await.is_none() && projections.recv().await.is_none());
    let counts = *counts.lock().unwrap();
    assert_eq!(counts.checks, n as u64 * if observe { 4 } else { 3 });
    times.sort_unstable();
    let pct = |p: usize| times[(p * n).div_ceil(100) - 1];
    println!(
        "CHILD_BENCH {}",
        serde_json::json!({
            "root_mib": mib, "child_mib": 1, "events": n, "observer": observe,
            "save_every": save_every, "save_us": saves.as_micros(),
            "checks": counts.checks, "main_reads": counts.reads, "main_bytes": counts.bytes,
            "cpu_us": cpu_time.as_micros(), "total_us": times.iter().sum::<u128>(),
            "p50_us": pct(50), "p95_us": pct(95), "p99_us": pct(99)
        })
    );
}

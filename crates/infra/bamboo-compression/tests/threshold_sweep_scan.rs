//! Run with cargo test --release -p bamboo-compression --test threshold_sweep_scan -- --ignored --nocapture.
use bamboo_compression::threshold_sweep::{jsonl::scan_session_logs, ThresholdSweepOptions};
use std::{
    fs,
    io::{BufWriter, Write},
    time::Instant,
};

#[test]
#[ignore = "writes 100 MB and measures uncached scans in an optimized build"]
fn scan_300_session_files() {
    let dir = tempfile::tempdir().unwrap();
    let mut bytes = 0;
    let mut rounds = 0;
    for n in 0..300 {
        let id = format!("session-{n}");
        let session = dir.path().join(&id);
        fs::create_dir(&session).unwrap();
        let mut writer =
            BufWriter::new(fs::File::create(session.join("token-usage.jsonl")).unwrap());
        let mut size = 0;
        let mut i = 0;
        while size < 333_334 {
            let row = serde_json::json!({
                "ts": format!("2026-12-01T00:{:02}:{:02}Z", i/60, i%60),
                "session_id": id, "provider":"offline", "model":"fixture", "message_count":i+1,
                "cache_creation_input_tokens":0,"cache_read_input_tokens":17000+(i%10)*1000,
                "cache_write_input_tokens":0,"input_tokens":1000,"output_tokens":100,"thinking_tokens":0,
                "system_tokens":1200,"summary_tokens":900,"window_tokens":16000,"total_tokens":18000+(i%10)*1000,
                "max_context_tokens":100000,"budget_limit":90000,"segments_removed":0,"truncation_occurred":false,
                "model_context_epoch":i/10,"model_context_reset_reason":"compression","context_management_strategy":"summary",
                "retrieval_archive_event_count":0,"latest_retrieval_archive_event_id":null
            }).to_string();
            writeln!(writer, "{row}").unwrap();
            size += row.len() + 1;
            i += 1;
        }
        writer.flush().unwrap();
        bytes += size;
        rounds += i;
    }

    let date = "2026-12-01".parse().unwrap();
    let mut samples = Vec::new();
    for _ in 0..20 {
        let start = Instant::now();
        let report =
            scan_session_logs(dir.path(), date, date, &ThresholdSweepOptions::default()).unwrap();
        let encoded = serde_json::to_vec(&report).unwrap();
        samples.push(start.elapsed());
        assert_eq!(report.groups[0].sessions, 300);
        assert_eq!(report.groups[0].rounds, rounds);
        assert!(!encoded.is_empty());
    }
    samples.sort();
    eprintln!("300 files, {bytes} bytes, {rounds} calls, 20 uncached scans with JSON serialization; p50 {:?}, p95 {:?}", samples[9],samples[18]);
}

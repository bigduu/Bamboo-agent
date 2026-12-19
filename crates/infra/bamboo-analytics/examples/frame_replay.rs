//! Compare prefix changes with reported cache reads in a local JSONL journal.
//! Use --paired with two annotated journals to compare matched experiments.
//! Add a benchmark object to each single-call usage row in the offline copies,
//! e.g. `{"source":"synthetic","case_id":"case-1","input_budget":100,"passed":true,"latency_ms":10}`.
//! Both the journal row and model_call must identify the provider and model.
//! Use the same case IDs, workload order, grading rules and latency definition
//! across runs. Use source "recorded" only for observations from real calls.

use bamboo_analytics::frame_replay::{replay, replay_paired, Rates};
use std::fs::File;
use std::io::BufReader;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let (path, candidate, read, creation) = match args.as_slice() {
        [path, read, creation] => (path, None, read, creation),
        [flag, path, candidate, read, creation] if flag == "--paired" => {
            (path, Some(candidate), read, creation)
        }
        _ => return Err(
            "usage: frame_replay <journal.jsonl> <read multiplier> <creation multiplier|read-only>\n       frame_replay --paired <baseline.jsonl> <candidate.jsonl> <read multiplier> <creation multiplier|read-only>"
                .into(),
        ),
    };
    let rates = Rates {
        read: read.parse()?,
        creation: match creation.as_str() {
            "read-only" => None,
            rate => Some(rate.parse()?),
        },
    };
    let baseline = BufReader::new(File::open(path)?);
    let output = if let Some(path) = candidate {
        let candidate = BufReader::new(File::open(path)?);
        serde_json::to_string_pretty(&replay_paired(baseline, candidate, rates)?)?
    } else {
        serde_json::to_string_pretty(&replay(baseline, rates)?)?
    };
    println!("{output}");
    Ok(())
}

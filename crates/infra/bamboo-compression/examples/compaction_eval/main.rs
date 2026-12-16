//! Offline, one-boundary compaction replay. See docs/guides/GETTING_STARTED.md.
mod replay;

use std::io::{self, Read};

fn main() -> Result<(), String> {
    let mut args = std::env::args().skip(1);
    let views = match (args.next().as_deref(), args.next()) {
        (None, None) => false,
        (Some("--views"), None) => true,
        _ => return Err("usage: compaction_eval [--views] < suite.json".into()),
    };
    let mut input = String::new();
    io::stdin()
        .read_to_string(&mut input)
        .map_err(|e| e.to_string())?;
    let output = replay::evaluate(&input, views)?;
    serde_json::to_writer_pretty(io::stdout().lock(), &output).map_err(|e| e.to_string())?;
    println!();
    Ok(())
}

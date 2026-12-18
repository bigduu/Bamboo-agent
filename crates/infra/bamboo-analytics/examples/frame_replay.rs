//! Compare prefix changes with reported cache reads in a local JSONL journal.

use bamboo_analytics::frame_replay::{replay, Rates};
use std::fs::File;
use std::io::BufReader;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let [path, read, creation] = args.as_slice() else {
        return Err(
            "usage: frame_replay <journal.jsonl> <read multiplier> <creation multiplier|read-only>"
                .into(),
        );
    };
    let rates = Rates {
        read: read.parse()?,
        creation: match creation.as_str() {
            "read-only" => None,
            rate => Some(rate.parse()?),
        },
    };
    let report = replay(BufReader::new(File::open(path)?), rates)?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

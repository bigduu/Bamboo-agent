"""Live isolated check of the Rust frame projection with cut notices at its input."""

from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
import json
from pathlib import Path
import subprocess
import tempfile

from team_recovery_benchmark import fingerprint, parse_args, run
from team_recovery_score import observations, success, usage


def compile_frame(folder):
    """Compile the engine's actual projection, without a server or simulated model."""
    module = (Path(__file__).resolve().parents[1] /
              "crates/engine/bamboo-engine/src/session_app/child_result_frame.rs")
    main = folder / "main.rs"
    exe = folder / "check"
    main.write_text('#[path = ' + json.dumps(str(module), ensure_ascii=False) + '] mod frame;\n' + """
use std::io::Read;
fn main() {
    let actor = std::env::args().nth(1).unwrap();
    let mut input = String::new();
    std::io::stdin().read_to_string(&mut input).unwrap();
    print!("{}", frame::clipped_result_notice(&input, &actor).expect("expected a cut result"));
}
""")
    subprocess.run(["rustc", "--edition=2021", str(main), "-o", str(exe)], check=True)

    @lru_cache(maxsize=8)
    def guard(text, actor):
        return subprocess.run([str(exe), actor], input=text, encoding="utf-8",
                              stdout=subprocess.PIPE, check=True).stdout
    return guard, fingerprint(module)


def capture(args):
    args.binary = args.binary.resolve(strict=True)
    if len(set(args.seeds)) != len(args.seeds):
        raise ValueError("Duplicate seed")
    with tempfile.TemporaryDirectory() as tmp, args.output.open("x") as out:
        guard, digest = compile_frame(Path(tmp))
        header = dict(schema="team-frame-v1", binary_sha256=fingerprint(args.binary), frame_sha256=digest,
                      model=args.model, seeds=args.seeds, jobs=args.jobs, limit=args.limit, timeout=args.timeout)
        print(json.dumps(header), file=out, flush=True)
        with ThreadPoolExecutor(args.jobs) as pool:
            for i, seed in enumerate(args.seeds):
                arms = ["clean", "cut", "guard"]
                group = [(arm, pool.submit(run, args, seed, "clean_sum" if arm == "clean" else "truncate",
                                           frame_check=guard if arm == "guard" else None))
                         for arm in arms[i % 3:] + arms[:i % 3]]
                records = {arm: task.result() for arm, task in group}
                clean = records["clean"]
                for arm, record in records.items():
                    row = record["row"]
                    if row["routes"] and row["routes"] != [args.model]:
                        raise ValueError("Unexpected model route")
                    if arm != "clean":
                        obs = next(observations({(seed, "clean_sum"): clean, (seed, "truncate"): record}))
                        record["observation"] = obs
                    print(json.dumps(dict(arm=arm, **record)), file=out, flush=True)
                    print(seed, arm, record["injected"], success(record), usage(row), row["seconds"],
                          row.get("recovery", {}).get("source"), flush=True)


if __name__ == "__main__":
    capture(parse_args(__doc__))

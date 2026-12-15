#!/usr/bin/env bash
# Reproduce the offline suite from the repo root. For a separate paid comparison
# with synthetic input only, explicitly set BAMBOO_SYNTHETIC_MAGPIE to
# http://127.0.0.1:48425/v1 and pass --magpie. Never run paid tests by default.
set -euo pipefail
cd "$(dirname "$0")/.."
export RUST_MIN_STACK="${RUST_MIN_STACK:-8388608}"

if [[ $# == 1 && $1 == --magpie ]]; then
    exec cargo test --locked -p bamboo-engine --lib -- magpie_summary_quality --ignored --nocapture
elif [[ $# != 0 ]]; then
    echo "Usage: $0 [--magpie]" >&2
    exit 2
fi

# Cumulative metrics after 10 and 50 commits, including two discarded candidates.
# Latencies are nearest-rank p50/p95 in microseconds. Generation includes scheduling
# and planning. Apply includes validation, live projection and storage of a successful
# checkpoint. JSON token estimates count request messages only, excluding wire framing.
cargo test --locked -p bamboo-engine --lib -- compaction_replay --nocapture --test-threads=1

# Exercise all nine ordered transitions on persisted sessions through the server.
cargo test --locked -p bamboo-server --test session_compaction -- --test-threads=1

# Additional cold/warm, hierarchy and large-source comparisons. Keep the filters
# explicit because other ignored tests can call real providers.
cargo test --locked -p bamboo-engine --lib -- segment_replay_benchmark \
    hierarchy_replay_benchmark large_source_replay_benchmark replay_summary_review \
    --ignored --test-threads=1 --nocapture

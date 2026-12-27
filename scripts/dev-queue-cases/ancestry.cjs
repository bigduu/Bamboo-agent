"use strict";

const assert = require("node:assert/strict");
const { test } = require("node:test");

module.exports = ({ automatedQueue, dev, run }) => {
  test("a registration follows dev only when its original base is a proven ancestor", () => {
    const x = automatedQueue();
    x.requests.splice(1);
    const original = "f".repeat(40);
    x.requests[0].head_sha = original;
    const comparison = { status: "ahead", base_commit: { sha: original }, merge_base_commit: { sha: original } };
    x.data["compare/" + original + "..." + dev + "?per_page=1"] = comparison;
    assert.match(run([], x.api), /#1 +sync/);
    comparison.merge_base_commit.sha = "0".repeat(40);
    assert.match(x.wake(), /No authorized work/);
    comparison.merge_base_commit.sha = original;
    comparison.status = "diverged";
    assert.match(x.wake(), /No authorized work/);
    assert.deepEqual(x.writes, []);
  });
};

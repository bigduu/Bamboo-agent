"use strict";

const assert = require("node:assert/strict");
const { test } = require("node:test");

module.exports = ({ automatedQueue, run, dev }) => {
  test("a fresh grant tolerates delayed GitHub mergeability but cannot block the next admission indefinitely", () => {
    const x = automatedQueue();
    x.nodes.forEach(node => node.mergeStateStatus = "BLOCKED");
    const later = x.requests.splice(1);
    const first = x.nodes[0];
    run(["--admit", "1", first.headRefOid, dev], x.api, x.admission);
    first.mergeStateStatus = "BLOCKED";
    x.requests.push(...later);
    assert.match(x.wake(), /Waiting for merge status on #1/);
    first.commits.nodes[0].commit.statusCheckRollup.contexts.nodes.at(-1).completedAt = x.times(3);
    assert.match(run([], x.api), /#2 +admit/);
    assert.deepEqual(x.writes.map(w => w.route), ["grant"]);
  });
};

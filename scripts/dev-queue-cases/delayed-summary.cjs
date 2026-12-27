"use strict";

const assert = require("node:assert/strict");
const { test } = require("node:test");

module.exports = ({ automatedQueue, run, dev }) => {
  test("a queued feature summary yields the turn and preserves the original request", () => {
    const x = automatedQueue();
    const rollup = x.nodes[0].commits.nodes[0].commit.statusCheckRollup;
    const summary = rollup.contexts.nodes.find(check => check.name === "Feature Unit and E2E");
    rollup.state = "PENDING";
    Object.assign(summary, { status: "QUEUED", conclusion: null });
    const waiting = run([], x.api);
    assert.match(waiting, /#1 +skip/);
    assert.match(waiting, /#2 +sync/);
    assert.deepEqual(x.writes, []);
    Object.assign(summary, { status: "COMPLETED", conclusion: "SUCCESS" });
    rollup.state = "SUCCESS";
    assert.match(x.wake(), /Opened batch #6/);
    assert.deepEqual(x.writes[1].parents, [dev, ...x.members.map(member => member.head)]);
  });
};

"use strict";

const assert = require("node:assert/strict");
const { test } = require("node:test");

module.exports = ({ automatedQueue }) => {
  test("a batch grant cannot outlive a member's approval between admission and merge", () => {
    for (const withdraw of [
      x => x.nodes[1].isDraft = true,
      x => x.nodes[1].labels.nodes = [],
      x => x.nodes[1].reviewThreads.nodes.push({ isResolved: false }),
      x => x.requests[1].id += 1000,
    ]) {
      const x = automatedQueue();
      assert.match(x.wake(), /Opened batch/);
      const dispatch = x.api.dispatch;
      x.api.dispatch = candidate => {
        const receipt = dispatch(candidate);
        withdraw(x);
        return receipt;
      };
      assert.throws(x.wake, /Queue changed/);
      assert.deepEqual(x.writes.map(w => w.route), ["git/trees", "git/commits", "git/refs", "pulls", "grant"]);
    }
  });
};

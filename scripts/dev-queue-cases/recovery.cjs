"use strict";

const assert = require("node:assert/strict");
const { test } = require("node:test");

module.exports = ({ automatedQueue }) => {
  test("a lost integration PR response resumes the same full acceptance on the next event", () => {
    const x = automatedQueue();
    const post = x.api.post;
    x.api.post = (route, data) => {
      const result = post(route, data);
      if (route === "pulls") throw new Error("connection lost after creation");
      return result;
    };
    assert.throws(x.wake, /connection lost after creation/);
    const checks = x.nodes.at(-1).commits.nodes[0].commit.statusCheckRollup;
    checks.state = "PENDING";
    checks.contexts.nodes[0].status = "IN_PROGRESS";
    assert.match(x.wake(), /Validating integration #6/);
    checks.state = "SUCCESS";
    checks.contexts.nodes[0].status = "COMPLETED";
    assert.match(x.wake(), /Merged #6/);
    assert.deepEqual(x.writes.map(w => w.route), ["git/trees", "git/commits", "git/refs", "pulls", "grant", "merge"]);
  });
};

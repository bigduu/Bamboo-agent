"use strict";

const assert = require("node:assert/strict");
const { test } = require("node:test");

module.exports = ({ automatedQueue, run }) => {
  test("a valid request on page two counts only with complete non-overlapping queue history", () => {
    const x = automatedQueue();
    const get = x.api.get;
    const first = Array.from({ length: 100 }, (_, i) => ({ id: 200 + i }));
    let last = [x.requests[0]];
    x.api.get = route => {
      if (!route.startsWith("actions/workflows/dev-request.yml/runs?")) return get(route);
      return { total_count: 101, workflow_runs: route.endsWith("&page=1") ? first : last };
    };
    assert.match(run([], x.api), /#1 +sync/);
    for (const page of [[], [first.at(-1)]]) {
      last = page;
      assert.throws(x.wake, /Incomplete dev queue history/);
    }
    assert.deepEqual(x.writes, []);
  });
};

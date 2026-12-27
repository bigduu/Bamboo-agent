"use strict";

const assert = require("node:assert/strict");
const { test } = require("node:test");

module.exports = ({ automatedQueue, run }) => {
  test("the scheduler rechecks each requester's current access without blocking other writers", () => {
    const x = automatedQueue();
    const get = x.api.get;
    x.requests[0].actor.login = "former-maintainer";
    x.api.get = path => path === "collaborators/former-maintainer/permission" ? { permission: "read" } : get(path);
    assert.match(run([], x.api), /#1 +skip +no current request/);
    assert.match(run([], x.api), /#2 +sync/);
    x.requests.splice(1);
    assert.match(x.wake(), /No authorized work/);
    assert.deepEqual(x.writes, []);
  });
};

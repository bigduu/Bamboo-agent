"use strict";

const assert = require("node:assert/strict");
const { test } = require("node:test");
const { github } = require("../dev-queue.cjs");

module.exports = ({ automatedQueue, run, dev }) => {
  function fixture() {
    const x = automatedQueue();
    assert.match(x.wake(), /Opened batch #6/);
    const current = "b".repeat(40);
    const user = { type: "Bot", login: "bamboo-dev-queue-bigduu[bot]" };
    const repo = { full_name: "bigduu/Bamboo-agent" };
    const batch = { number: 6, state: "open", draft: false, user, base: { ref: "dev", repo, sha: dev },
      head: { ref: x.nodes.at(-1).headRefName, repo, sha: x.head } };
    const commit = x.api.commit(x.head);
    const source = { sha: x.head, author: user, parents: commit.parents,
      commit: { message: commit.message, verification: { verified: true } } };
    const pages = [[batch]];
    const fresh = { ...structuredClone(batch), merged: false };
    const tip = { ref: "refs/heads/dev", object: { type: "commit", sha: current } };
    const comparisons = x.members.map(({ head }) => ({
      status: "ahead", base_commit: { sha: head }, merge_base_commit: { sha: head },
    }));
    const closed = [];
    const api = {
      get(route) {
        if (route.startsWith("pulls?")) return pages[Number(new URLSearchParams(route.slice(6)).get("page")) - 1];
        if (route === "pulls/6") return fresh;
        if (route === "git/ref/heads/dev") return tip;
        if (route === "commits/" + x.head + "?per_page=1") return source;
        const i = x.members.findIndex(m => route === "compare/" + m.head + "..." + current + "?per_page=1");
        assert.ok(i >= 0, route);
        return comparisons[i];
      },
      close(number) {
        closed.push(number);
        fresh.state = "closed";
        return fresh;
      },
    };
    const env = { ...x.scheduler, GITHUB_SHA: current, GITHUB_WORKFLOW_SHA: current };
    return { api, batch, fresh, source, tip, pages, comparisons, closed, env,
      clean: () => run(["--cleanup"], api, env) };
  }

  test("cleanup independently pages past 100 PRs and closes only a fully delivered batch once", () => {
    const x = fixture();
    x.pages.unshift(Array.from({ length: 100 }, (_, i) => ({ ...x.batch, number: i + 10, user: { type: "User" } })));
    assert.match(x.clean(), /#6/);
    x.clean();
    assert.deepEqual(x.closed, [6]);
  });

  test("overlapping pages stop before any writes and incomplete ancestry leaves the batch open", () => {
    const x = fixture();
    x.pages.unshift(Array.from({ length: 100 }, (_, i) => ({ ...x.batch, number: i + 1 })));
    assert.throws(x.clean, /Overlapping cleanup pages/);
    x.pages.shift();
    x.comparisons.at(-1).merge_base_commit = null;
    assert.match(x.clean(), /unconfirmed/i);
    assert.deepEqual(x.closed, []);
  });

  test("a partial delivery, stale snapshot or untrusted batch cannot trigger closure", () => {
    for (const change of [
      x => x.batch.user.type = "User",
      x => x.batch.user.login = "other[bot]",
      x => x.batch.head.repo = { full_name: "fork/Bamboo-agent" },
      x => x.batch.head.ref = "feature/6",
      x => x.batch.base.ref = "main",
      x => x.batch.draft = true,
      x => x.source.sha = dev,
      x => x.source.commit.message += "edited",
      x => x.source.commit.verification.verified = false,
      x => x.source.author = { type: "User", login: "someone" },
      x => x.source.parents.pop(),
      x => x.source.parents.reverse(),
      x => x.env.GITHUB_SHA = x.env.GITHUB_WORKFLOW_SHA = dev,
      x => x.comparisons.at(-1).status = "diverged",
      x => x.comparisons.at(-1).merge_base_commit.sha = dev,
      x => x.comparisons.at(-1).base_commit.sha = dev,
      x => x.tip.object.sha = dev,
      x => x.fresh.head.sha = dev,
      x => x.fresh.head.ref = "feature/6",
      x => x.fresh.user.login = "someone",
      x => x.fresh.draft = true,
      x => x.fresh.state = "closed",
      x => x.fresh.merged = true,
    ]) {
      const x = fixture();
      change(x);
      x.clean();
      assert.deepEqual(x.closed, [], String(change));
    }
  });

  test("only the protected scheduler can close, with no retry after an uncertain response", () => {
    for (const key of ["BAMBOO_QUEUE_TOKEN", "GITHUB_REF_PROTECTED", "GITHUB_WORKFLOW_REF", "GITHUB_SHA"]) {
      const x = fixture();
      x.env[key] = "";
      assert.throws(x.clean);
      assert.deepEqual(x.closed, []);
    }
    const x = fixture();
    const close = x.api.close;
    x.api.close = number => {
      close(number);
      throw new Error("dropped response");
    };
    assert.match(x.clean(), /unconfirmed/i);
    x.clean();
    assert.deepEqual(x.closed, [6]);
  });

  test("only the App writer patches the PR state", () => {
    const writes = [];
    const api = github(() => assert.fail("unexpected write using reader"), (...args) => {
      writes.push(args);
      return '{"state":"closed"}';
    });
    api.close(6);
    assert.deepEqual(writes, [["--method", "PATCH", "repos/bigduu/Bamboo-agent/pulls/6", "-f", "state=closed"]]);
  });

  test("cleanup runs separately after scheduling even when admission rejects a large queue", () => {
    const yaml = require("node:fs").readFileSync(".github/workflows/dev-schedule.yml", "utf8");
    assert.match(yaml, /--schedule\n +-[^\n]+\n +if: .* !cancelled\(\) && steps\.app\.outcome == 'success'/);
    assert.match(yaml, /continue-on-error: true[\s\S]+run: node scripts\/dev-queue\.cjs --cleanup/);
  });
};

"use strict";

const assert = require("node:assert/strict");
const { spawnSync } = require("node:child_process");
const { mkdtempSync, rmSync, writeFileSync } = require("node:fs");
const { tmpdir } = require("node:os");
const { dirname, join } = require("node:path");

const limit = 1024 * 1024;

function text(bytes) {
  const value = bytes.toString("utf8");
  assert.ok(bytes.length <= limit && !/[\x00-\x08\x0b\x0c\x0e-\x1f]/.test(value) &&
    Buffer.from(value).equals(bytes), "Expected bounded UTF-8 text");
  return value;
}

function reconcileFile(read, old, current, reviewed) {
  const files = [old, current, reviewed];
  for (const file of files) {
    assert.ok(file?.type === "blob" && ["100644", "100755"].includes(file.mode) && file.mode === old.mode &&
      typeof file.path === "string" && file.path && file.path === old.path &&
      typeof file.sha === "string" && /^[0-9a-f]{40}$/.test(file.sha), "Expected the same regular file");
  }
  assert.equal(new Set(files.map(f => f.sha)).size, 3, "Expected distinct inputs");

  const cwd = mkdtempSync(join(tmpdir(), "dev-merge-"));
  const env = {
    PATH: "/usr/bin:/bin", LC_ALL: "C", GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: "/dev/null",
    GIT_ATTR_NOSYSTEM: "1", GIT_CEILING_DIRECTORIES: dirname(cwd), BAMBOO_PLUGIN_OFFLINE: "1",
  };
  function git(args, status = 0) {
    const result = spawnSync("git", args, { cwd, env, timeout: 5000, maxBuffer: limit * 6 });
    assert.ok(!result.error && result.status === status, "Cannot prove a clean file merge");
    return result.stdout;
  }
  const hash = file => git(["hash-object", "--no-filters", file]).toString().trim();
  function hunks(from, to) {
    const diff = git(["diff", "--no-index", "--no-ext-diff", "--no-textconv", "--unified=3", from, to], 1);
    const lines = diff.toString("utf8").split("\n");
    const start = lines.findIndex(line => line.startsWith("@@ "));
    assert.ok(start >= 0, "Missing reviewed changes");
    return lines.slice(start).map(line => line.startsWith("@@ ") ? "@@" : line);
  }

  try {
    for (const [i, file] of files.entries()) {
      const blob = read("git/blobs/" + file.sha);
      assert.ok(blob?.sha === file.sha && !blob.truncated && blob.encoding === "base64" &&
        blob.size <= limit && typeof blob.content === "string" && blob.content.length <= limit * 2, "Invalid blob");
      const bytes = Buffer.from(blob.content, "base64");
      assert.ok(bytes.length === blob.size && bytes.toString("base64") === blob.content.replace(/[\r\n]/g, ""),
        "Incomplete or mismatched blob");
      const name = ["base", "dev", "reviewed"][i];
      writeFileSync(join(cwd, name), text(bytes));
      assert.equal(hash(name), file.sha, "Mismatched blob ID");
    }
    const merged = git(["merge-file", "--stdout", "dev", "base", "reviewed"]);
    const content = text(merged);
    writeFileSync(join(cwd, "merged"), merged);
    assert.deepEqual(hunks("dev", "merged"), hunks("base", "reviewed"), "Reviewed changes or context shifted");
    return { sha: hash("merged"), content };
  } finally {
    rmSync(cwd, { recursive: true, force: true });
  }
}

module.exports = { reconcileFile };

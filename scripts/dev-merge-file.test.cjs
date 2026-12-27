"use strict";

const assert = require("node:assert/strict");
const { execFileSync } = require("node:child_process");
const { test } = require("node:test");
const { reconcileFile } = require("./dev-merge-file.cjs");

const base = "start\none\ntwo\nthree\nfour\nfive\nsix\nseven\neight\nnine\nend\n";
const dev = "new line\n" + base;
const reviewed = base.replace("eight", "八");
const hash = input => execFileSync("git", ["hash-object", "--stdin"], { input, encoding: "utf8" }).trim();

function fixture(...inputs) {
  const blobs = new Map();
  const files = inputs.map(input => {
    const bytes = Buffer.from(input);
    const sha = hash(bytes);
    const content = bytes.toString("base64").replace(/.{60}/g, "$&\n");
    blobs.set("git/blobs/" + sha, { sha, encoding: "base64", size: bytes.length, content });
    return { path: "src/foo.rs", mode: "100644", type: "blob", sha };
  });
  const read = key => blobs.get(key);
  return { files, read, merge: () => reconcileFile(read, ...files) };
}

test("independent dev edits shift offsets but preserve every reviewed hunk and byte", () => {
  const text = reviewed.replace("end\n", "last");
  const expected = "new line\n" + text;
  const result = fixture(base, dev, text).merge();
  assert.deepEqual(result, { content: expected, sha: hash(expected) });
});

test("conflicts, changed context, already applied hunks and no-ops require a new review", () => {
  for (const current of [base.replace("eight", "8"), base.replace("five", "5"), "other\n" + reviewed, reviewed]) {
    assert.throws(fixture(base, current, reviewed).merge, assert.AssertionError);
  }
  assert.throws(fixture(base, dev, base).merge, assert.AssertionError);
  assert.throws(fixture(base, dev.replace("eight", "八"), reviewed.replace("end", "last")).merge, assert.AssertionError);
});

test("reject mismatched paths, file kinds, modes, identities, encodings and incomplete blobs", () => {
  for (const change of [
    f => { f.path = "other.rs"; }, f => { f.mode = "120000"; }, f => { f.mode = "100755"; },
    f => { f.type = "commit"; }, f => { f.sha = "invalid"; },
    (_, b) => { b.truncated = true; }, (_, b) => { b.encoding = "utf-8"; },
    (_, b) => { b.content += "!"; }, (_, b) => { b.size++; }, (_, b) => { b.sha = "0".repeat(40); },
    (_, b) => { b.content = "b".repeat(4) + b.content.slice(4); },
  ]) {
    const { files, read, merge } = fixture(base, dev, reviewed);
    change(files[0], read("git/blobs/" + files[0].sha));
    assert.throws(merge, assert.AssertionError);
  }
  for (const input of ["\0" + dev, Buffer.from([0xff]), "a".repeat(1024 * 1024 + 1)]) {
    assert.throws(fixture(base, input, reviewed).merge, assert.AssertionError);
  }
});

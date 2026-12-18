"""Resolve the promoted feature job and transfer its original Pages archive."""

import json
import os
from pathlib import Path
import re
import subprocess
import sys

from docs_site import LIMIT, TAR, file_hash, require, unpack, verify

REPO = "bigduu/Bamboo-agent"


def endpoint(route):
    return ["gh", "api", f"repos/{REPO}/{route}"]


def api(route):
    return json.loads(subprocess.check_output(endpoint(route)))


def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()


def one(rows):
    require(len(rows) == 1, "Expected one matching documentation record")
    return rows[0]


def records(route, key):
    result = api(route)
    require(len(result[key]) == result["total_count"], f"Incomplete {key} list")
    return result[key]


def current(source):
    branch = api("branches/main")
    require(branch["protected"] is True and branch["commit"]["sha"] == source,
            "Documentation requires the current protected main commit")


def pull_request(source, base):
    return one([pr for pr in api(f"commits/{source}/pulls?per_page=100")
                if pr["merged_at"] and pr["merge_commit_sha"] == source
                and pr["base"]["ref"] == base and pr["head"]["repo"]["full_name"] == REPO])


def promotion(source):
    current(source)
    main = pull_request(source, "main")
    cut = main["head"]["sha"]
    require(re.fullmatch("[a-f0-9]{40}", cut) and main["head"]["ref"] == "release/" + cut,
            "Expected a frozen release")
    feature = pull_request(cut, "dev")
    for commit, pr in [(source, main), (cut, feature)]:
        require(git("show", "-s", "--format=%P", commit).split() ==
                [pr["base"]["sha"], pr["head"]["sha"]], "Different merge parents")
    tree = git("rev-parse", cut + "^{tree}")
    require(tree == git("rev-parse", source + "^{tree}"), "Different release tree")
    release = one([r for r in api("releases?per_page=100")
                   if r["target_commitish"] == cut and r["published_at"] and not r["draft"]
                   and not r["prerelease"] and re.fullmatch(r"v[0-9]{4}\.[0-9]{1,2}\.[0-9]+", r["tag_name"])])
    tag = api("git/ref/tags/" + release["tag_name"])["object"]
    require(tag["type"] == "commit" and tag["sha"] == cut, "Changed release tag")
    return feature, tree


def upload(run, attempt, head, artifact):
    jobs = records(f"actions/runs/{run}/attempts/{attempt}/jobs?per_page=100", "jobs")
    job = one([j for j in jobs if j["name"] == "Documentation"])
    require(job["run_id"] == run and job["run_attempt"] == attempt and job["head_sha"] == head
            and job["conclusion"] == "success", "Unverified documentation producer")
    step = one([s for s in job["steps"] if s["name"] == "Upload feature documentation site"])
    require(step["conclusion"] == "success"
            and step["started_at"] <= artifact["created_at"] <= step["completed_at"],
            "Artifact outside original upload")
    log = subprocess.check_output(endpoint(f"actions/jobs/{job['id']}/logs")).decode("utf-8")
    lines = [line.partition(" ")[2] for line in log.splitlines()]
    name = re.escape(artifact["name"])
    def match(pattern):
        return one([m[1] for line in lines if (m := re.fullmatch(pattern, line))])
    physical_id = match(rf"Artifact {name} successfully finalized\. Artifact ID ([0-9]+)")
    digest = match(r"SHA256 digest of uploaded artifact is ([a-f0-9]{64})")
    require(str(artifact["id"]) == physical_id and artifact["digest"] == "sha256:" + digest,
            "Upload identity changed")
    return match(r"Rustdoc source ([a-f0-9]{40})")


def locate(source):
    feature, tree = promotion(source)
    head = feature["head"]["sha"]
    runs = records(f"actions/workflows/ci.yml/runs?event=pull_request&head_sha={head}"
                   "&status=success&per_page=100", "workflow_runs")
    accepted = [r for r in runs if r["head_sha"] == head and r["event"] == "pull_request"
                and r["conclusion"] == "success" and r["head_repository"]["full_name"] == REPO
                and r["updated_at"] <= feature["merged_at"]]
    require(accepted, "No successful pre-merge feature CI")
    run = max(accepted, key=lambda r: r["id"])
    rid = run["id"]
    sites = {}
    for item in records(f"actions/runs/{rid}/artifacts?per_page=100", "artifacts"):
        match = re.fullmatch(rf"documentation-{rid}-([1-9][0-9]*)", item["name"])
        if match:
            attempt = int(match[1])
            require(attempt <= run["run_attempt"] and attempt not in sites, "Ambiguous attempt")
            sites[attempt] = item
    require(sites, "Missing original documentation")
    attempt = max(sites)
    artifact = sites[attempt]
    direct = api(f"actions/artifacts/{artifact['id']}")
    for key in ("id", "name", "size_in_bytes", "created_at", "digest", "workflow_run", "expired"):
        require(direct[key] == artifact[key], "Changed documentation artifact")
    require(not direct["expired"] and 0 < direct["size_in_bytes"] <= LIMIT
            and direct["workflow_run"]["id"] == rid and direct["workflow_run"]["head_sha"] == head,
            "Invalid original artifact")
    tested = upload(rid, attempt, head, direct)
    merge = api(f"git/commits/{tested}")
    require(merge["sha"] == tested and merge["tree"]["sha"] == tree
            and [p["sha"] for p in merge["parents"]] == [feature["base"]["sha"], head],
            "Documentation was built from another merge")
    expected = dict(GITHUB_REPOSITORY=REPO, GITHUB_SHA=tested, tree=tree, GITHUB_RUN_ID=str(rid),
                    GITHUB_RUN_ATTEMPT=str(attempt), PR_NUMBER=str(feature["number"]), PR_HEAD_SHA=head)
    return {"id": direct["id"], "size": direct["size_in_bytes"], "digest": direct["digest"],
            "source": expected}


def main(mode):
    env = os.environ
    source = env["GITHUB_SHA"]
    require(env["GITHUB_REPOSITORY"] == REPO and env["GITHUB_EVENT_NAME"] == "push"
            and env["GITHUB_REF"] == "refs/heads/main" and env["GITHUB_REF_PROTECTED"] == "true"
            and source == env["GITHUB_WORKFLOW_SHA"] == git("rev-parse", "HEAD"),
            "Expected a protected main push")
    proof = locate(source)
    root = Path(env["RUNNER_TEMP"]) / "accepted-docs"
    record = root / "origin.json"
    if mode == "stage":
        root.mkdir()
        transport = root / "original.zip"
        with transport.open("xb") as output:
            subprocess.run(endpoint(f"actions/artifacts/{proof['id']}/zip"), stdout=output, check=True)
        require(transport.stat().st_size == proof["size"] and
                "sha256:" + file_hash(transport) == proof["digest"], "Changed original transport")
        unpack(transport, root, proof["source"])
        record.write_text(json.dumps(proof), encoding="utf-8")
        print("Verified original documentation", proof)
    elif mode == "recheck":
        require(proof == json.loads(record.read_bytes()), "Original upload changed")
        verify(root / TAR, proof["source"])
        current(source)
    else:
        raise ValueError("Invalid documentation operation")


if __name__ == "__main__":
    main(sys.argv[1])

"""Resolve the promoted feature job and transfer its original Pages archive."""

import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys

from docs_site import LIMIT, TAR, file_hash, require, unpack, verify

REPO = "bigduu/Bamboo-agent"


def endpoint(route):
    return ["gh", "api", "--hostname", "github.com", f"repos/{REPO}/{route}"]


def api(route):
    return json.loads(subprocess.check_output(endpoint(route), timeout=60))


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
    rows = api(f"commits/{source}/pulls?per_page=100")
    require(len(rows) < 100, "Incomplete documentation source history")
    matches = [pr for pr in rows if pr["merged_at"] and pr["merge_commit_sha"] == source
               and pr["base"]["ref"] == base and pr["head"]["repo"]["full_name"] == REPO]
    if len(matches) > 1 and base == "dev":
        parents = git("show", "-s", "--format=%P", source).split()
        require(len(parents) == 2, "Expected a dev merge")
        direct = one([pr for pr in matches if pr["head"]["sha"] == parents[1]])
        require(re.fullmatch(r"bamboo/batch/[a-f0-9]{64}", direct["head"]["ref"]), "Ambiguous feature source")
        group = git("show", "-s", "--format=%P", parents[1]).split()
        require(3 <= len(group) <= 6 and group[0] == parents[0] and len(set(group)) == len(group),
                "Unexpected batch parents")
        indirect = [pr["head"]["sha"] for pr in matches if pr is not direct]
        require(len(set(indirect)) == len(indirect) and set(indirect) <= set(group[1:]),
                "Unrelated feature in batch source")
        return direct
    return one(matches)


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
    return feature, tree, release


def accepted_run(release, feature, tree):
    """The publication selects the CI run. Never substitute a newer run on the same head."""
    asset = one([a for a in release["assets"] if a["name"] == "release-provenance.json"])
    require(asset["state"] == "uploaded" and 0 < asset["size"] <= 1024**2, "Invalid release evidence")
    raw = subprocess.check_output(endpoint(f"releases/assets/{asset['id']}") + [
        "-H", "Accept: application/octet-stream", "--allow-escape-sequences"], timeout=60)
    require(len(raw) == asset["size"] and asset["digest"] == "sha256:" + hashlib.sha256(raw).hexdigest(),
            "Different release provenance")
    receipt = json.loads(raw)
    cut = feature["merge_commit_sha"]
    require(receipt["completed"] is True and "v" + receipt["version"] == release["tag_name"]
            and receipt["identity"]["repository"] == REPO and receipt["identity"]["sourceRevision"] == cut,
            "Different publication")
    validation = receipt["validation"]
    require(validation["kind"] == "bamboo-frozen-dev-release/v1" and validation["repository"] == REPO
            and validation["sourceRevision"] == validation["cutRevision"] == validation["releaseHead"] == cut
            and validation["featurePr"] == feature["number"] and validation["sourceTree"] == tree
            and validation["baseRevision"] == feature["base"]["sha"], "Different accepted feature")
    accepted = validation["ciRun"]
    require(type(accepted["id"]) is int and accepted["id"] > 0, "Invalid CI run")
    run = api(f"actions/runs/{accepted['id']}")
    for key in ("id", "run_attempt", "workflow_id", "check_suite_id", "head_sha", "head_branch"):
        require(run[key] == accepted[key], "Accepted CI identity changed")
    require(run["head_sha"] == feature["head"]["sha"] and run["head_branch"] == feature["head"]["ref"]
            and run["path"] == ".github/workflows/ci.yml" and run["event"] == "pull_request"
            and run["status"] == "completed" and run["conclusion"] == "success"
            and run["repository"]["full_name"] == run["head_repository"]["full_name"] == REPO
            and run["updated_at"] <= feature["merged_at"], "Missing successful pre-merge CI")
    return run, validation["validatedRevision"]


def step_lines(job, step):
    require(step["conclusion"] == "success", "Missing successful documentation step")
    route = f"actions/jobs/{job['id']}/steps/{step['number']}/logs"
    raw = subprocess.check_output(endpoint(route) + [
        "-H", "X-GitHub-Api-Version: 2026-03-10", "--allow-escape-sequences"], timeout=60)
    require(0 < len(raw) <= 4 * 1024**2, "Invalid documentation step log size")
    return [line.partition(" ")[2] for line in raw.decode("utf-8-sig").splitlines()]


def upload(job, run, attempt, head, artifact):
    require(job["run_id"] == run and job["run_attempt"] == attempt and job["head_sha"] == head
            and job["conclusion"] == "success", "Unverified documentation producer")
    step = one([s for s in job["steps"] if s["name"] == "Upload feature documentation site"])
    require(step["conclusion"] == "success"
            and step["started_at"] <= artifact["created_at"] <= step["completed_at"],
            "Artifact outside original upload")
    lines = step_lines(job, step)
    name = re.escape(artifact["name"])

    def match(lines, pattern):
        return one([m[1] for line in lines if (m := re.fullmatch(pattern, line))])

    physical_id = match(lines, rf"Artifact {name} successfully finalized\. Artifact ID ([0-9]+)")
    digest = match(lines, r"SHA256 digest of uploaded artifact is ([a-f0-9]{64})")
    require(str(artifact["id"]) == physical_id and artifact["digest"] == "sha256:" + digest,
            "Upload identity changed")
    retained = one([s for s in job["steps"] if s["name"] == "Retain the exact feature documentation site"])
    return match(step_lines(job, retained), r"Rustdoc source ([a-f0-9]{40})")


def execution(job):
    """A partial rerun can replace the reported job ID but preserves execution times."""
    start, end = job["started_at"], job["completed_at"]
    require(job["conclusion"] == "success" and start <= end, "Unsuccessful documentation job")
    times = []
    for name in ("Retain the exact feature documentation site", "Upload feature documentation site"):
        step = one([s for s in job["steps"] if s["name"] == name])
        require(step["conclusion"] == "success"
                and start <= step["started_at"] <= step["completed_at"] <= end,
                "Invalid documentation step interval")
        times.append((step["number"], step["started_at"], step["completed_at"]))
    return job["runner_id"], start, end, times


def physical_job(run):
    rid = run["id"]
    jobs = records(f"actions/runs/{rid}/jobs?filter=latest&per_page=100", "jobs")
    latest = one([j for j in jobs if j["name"] == "Documentation"])
    identity = execution(latest)
    start, end = latest["started_at"], latest["completed_at"]
    require(latest["run_id"] == rid and latest["head_sha"] == run["head_sha"]
            and 0 < latest["run_attempt"] <= run["run_attempt"] and end <= run["updated_at"],
            "Invalid documentation execution")
    if start >= run["run_started_at"]:
        require(latest["run_attempt"] == run["run_attempt"], "Unexpected documentation attempt")
        return latest
    require(end < run["run_started_at"], "Overlapping documentation attempts")

    # Derive the original from execution records before looking at any available artifacts.
    matches = []
    for number in range(1, run["run_attempt"]):
        route = f"actions/runs/{rid}/attempts/{number}"
        prior = api(route)
        require(prior["run_attempt"] == number and prior["status"] == "completed"
                and all(prior[k] == run[k] for k in ("id", "head_sha", "check_suite_id", "workflow_id")),
                "Different original workflow run")
        if prior["run_started_at"] <= start and end <= prior["updated_at"]:
            for job in records(route + "/jobs?per_page=100", "jobs"):
                if (job["name"] == "Documentation" and job["run_id"] == rid
                        and job["run_attempt"] == number and job["head_sha"] == run["head_sha"]
                        and execution(job) == identity):
                    matches.append(job)
    return one(matches)


def locate(source):
    feature, tree, release = promotion(source)
    run, validated = accepted_run(release, feature, tree)
    rid, head = run["id"], run["head_sha"]
    job = physical_job(run)
    attempt = job["run_attempt"]
    require(0 < attempt <= run["run_attempt"] and job["completed_at"] <= feature["merged_at"],
            "Invalid documentation attempt")
    uploads = records(f"actions/runs/{rid}/artifacts?per_page=100", "artifacts")
    artifact = one([a for a in uploads if a["name"] == f"documentation-{rid}-{attempt}"])
    direct = api(f"actions/artifacts/{artifact['id']}")
    for key in ("id", "name", "size_in_bytes", "created_at", "digest", "workflow_run", "expired"):
        require(direct[key] == artifact[key], "Changed documentation artifact")
    require(not direct["expired"] and 0 < direct["size_in_bytes"] <= LIMIT
            and direct["workflow_run"]["id"] == rid and direct["workflow_run"]["head_sha"] == head,
            "Invalid original artifact")
    tested = upload(job, rid, attempt, head, direct)
    require(tested == validated, "Different tested feature merge")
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
            subprocess.run(endpoint(f"actions/artifacts/{proof['id']}/zip") + ["--allow-escape-sequences"],
                           stdout=output, check=True, timeout=300)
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

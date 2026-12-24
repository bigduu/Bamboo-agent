"""Check the published counts without calling a model or rerunning a task."""

import csv
import hashlib
import json
from pathlib import Path
from statistics import median

HERE = Path(__file__).resolve().parent
ROUTE = "opencode-go/deepseek-v4.1-flash"


def rows(name):
    with (HERE / name).open(encoding="utf8") as stream:
        return list(csv.DictReader(stream))


def require(ok, message):
    if not ok:
        raise ValueError(message)


def check_trials():
    trials = rows("trials.csv")
    require(len(trials) == 60, "trial count")
    groups = {}
    for arm in ("solo", "team", "areal", "unnamed", "codex", "default", "offline"):
        selected = [r for r in trials if r["arm"] == arm]
        group = {(r["kind"], int(r["seed"])): r for r in selected}
        groups[arm] = group
        seeds = (
            {("sum", i) for i in range(11, 16)}
            if arm in ("default", "offline")
            else {(kind, i) for kind in ("sum", "join") for i in range(1, 6)}
        )
        require(len(selected) == len(group) and group.keys() == seeds, arm)
        for r in selected:
            require(r["exit"] == "0" and r["cap"] == "False", arm)
            require((r["answer"] == "exact") == (r["correct"] == "True"), arm)
            require(
                int(r["route_matches"]) == int(r["wire_usage"]) <= int(r["requests"]),
                arm,
            )
            if arm == "team":
                require(
                    r["member_reads"] == "True" and r["peak_started"] == "2",
                    "team evidence",
                )
            complete = r["route_matches"] == r["requests"]
            require(
                r["complete_tokens"] == (r["known_tokens"] if complete else ""), arm
            )
        print(
            arm,
            sum(r["correct"] == "True" for r in selected),
            "of",
            len(selected),
            "median s",
            round(median(float(r["seconds"]) for r in selected), 2),
            "known tokens",
            sum(int(r["known_tokens"]) for r in selected),
            "matched",
            sum(int(r["route_matches"]) for r in selected),
            "of",
            sum(int(r["requests"]) for r in selected),
        )
    pairs = [(r, groups["team"][key]) for key, r in groups["solo"].items()]
    valid = [
        (int(a["complete_tokens"]), int(b["complete_tokens"]))
        for a, b in pairs
        if a["complete_tokens"] and b["complete_tokens"]
    ]
    solo = sum(a for a, _ in valid)
    team = sum(b for _, b in valid)
    print(
        "complete pairs",
        len(valid),
        "team / solo",
        team,
        "/",
        solo,
        round(team / solo, 2),
    )
    print(
        "slower teams", sum(float(a["seconds"]) < float(b["seconds"]) for a, b in pairs)
    )
    for arm in ("default", "offline"):
        print(
            arm,
            "median first request s",
            median(float(r["first_meter_s"]) for r in groups[arm].values()),
        )


def check_work():
    meter = rows("meter-check.csv")
    require(
        len(meter) == 5 and meter[0]["passed"] == "False" and not meter[0]["tokens"],
        "missing initial gap",
    )
    require(
        all(
            r["run"] == "2" and r["reported"] == r["requests"] and r["passed"] == "True"
            for r in meter[1:]
        ),
        "meter checks",
    )
    print(
        "meter rerun", sum(int(r["reported"]) for r in meter[1:]), "complete responses"
    )
    for name in ("strict.csv", "strict-recheck.csv"):
        check_strict(name)
    check_recovery()


def check_strict(name):
    strict = rows(name)
    require(
        len(strict) == 3 and {r["kind"] for r in strict} == {"sum", "join", "reuse"},
        "strict roster",
    )
    for r in strict:
        require(
            r["matched_receipts"] == r["requests"] == r["reported"]
            and int(r["requests"]) > 0,
            r["kind"],
        )
        require(r["members"] == "2" and r["exit_code"] == "0", r["kind"])
        require(
            all(
                r[k] == "True"
                for k in (
                    "correct",
                    "delivered",
                    "overlap",
                    "reports_verified",
                    "model_match",
                    "effort_match",
                    "passed",
                )
            ),
            r["kind"],
        )
    print(name, len(strict), "passed", sum(int(r["tokens"]) for r in strict), "tokens")


def check_recovery():
    work = json.loads((HERE / "recovery.json").read_text())
    require(len(work) == 2, "recovery runs")
    for run in work:
        require(
            run["passed"]
            and run["live"]
            and run["restart_replay"]
            and run["dependency_blocked"],
            "recovery",
        )
        require(
            [(a["work"], a["decision"]) for a in run["attempts"]]
            == [("A1", "reject"), ("A1", "accept"), ("A2", "accept"), ("B1", "accept")],
            "review order",
        )
        require(
            len({a["worker_session"] for a in run["attempts"]}) == 4, "reused worker"
        )
        for attempt, result in zip(run["attempts"], (0, 25, 13, 41)):
            expected = hashlib.sha256(f"RESULT={result}".encode()).hexdigest()
            require(
                attempt["sha256"] == [expected]
                and attempt["injected_fault"] is (result == 0),
                "artifact mismatch",
            )
        calls = run["calls"]
        require(run["matched_receipts"] == len(calls) == 7, "receipt count")
        require(
            all(
                c["served_model"] == ROUTE
                and c["prompt_tokens"] + c["completion_tokens"] == c["total_tokens"]
                for c in calls
            ),
            "route or usage",
        )
        require(sum(c["total_tokens"] for c in calls) == run["total_tokens"], "total")
        print("recovery", run["wall_seconds"], "s", run["total_tokens"], "tokens")


def check_startup():
    launches = rows("startup.csv")
    arms = ("previous", "default", "background")
    expected = {(str(seed), arm) for seed in range(11, 17) for arm in arms}
    require(
        len(launches) == 18 and {(r["seed"], r["arm"]) for r in launches} == expected,
        "startup roster",
    )
    orders = set()
    for start in range(0, 18, 3):
        block = launches[start : start + 3]
        require(len({r["seed"] for r in block}) == 1, "mixed startup inputs")
        orders.add(tuple(r["arm"] for r in block))
    require(len(orders) == 6, "startup order")
    for r in launches:
        require(0 < float(r["first_request_s"]) <= float(r["seconds"]), "clock")
        require(r["exit_code"] == "0" and r["timeout"] == "False", "startup exit")
        require(
            r["matched_receipts"] == r["reported"] == r["requests"]
            and 0 < int(r["requests"]) <= 22
            and int(r["tokens"]) > 0
            and r["model_match"] == r["effort_match"] == "True",
            "startup receipts",
        )
        require(r["correct"] == "True", "startup answer")
        require(
            (r["passed"], r["root_inputs"], r["evidence_failure"])
            in {
                ("True", "east.txt west.txt", ""),
                ("False", "", "outside_workspace"),
            },
            "startup evidence",
        )
    require(
        {(r["arm"], r["seed"]) for r in launches if r["passed"] == "False"}
        == {("previous", "11"), ("default", "15")},
        "startup failures",
    )
    for arm, requests in zip(arms, (25, 24, 12)):
        runs = [r for r in launches if r["arm"] == arm]
        require(sum(int(r["requests"]) for r in runs) == requests, "startup volume")
        print(
            arm,
            "startup",
            sum(r["passed"] == "True" for r in runs),
            "of 6",
            "median first request / exit s",
            *(
                round(median(float(r[k]) for r in runs), 4)
                for k in ("first_request_s", "seconds")
            ),
        )


def check_public():
    public, usage = rows("public.csv"), rows("usage.csv")
    expected = {
        "TB4.1": {"wal-recovery-ordering", "session-window-debug"},
        "FH1.1": {
            "fix-git",
            "cancel-async-tasks",
            "regex-log",
            "log-summary-date-ranges",
        },
    }
    require(
        {(r["suite"], r["task"]) for r in public}
        == {(suite, task) for suite, tasks in expected.items() for task in tasks},
        "changed roster",
    )
    require(len({r["task"] for r in public}) == len(public), "duplicate task")
    require(
        sum(int(r["requests"]) for r in public) == len(usage), "unassigned requests"
    )
    for r in public:
        task = r["task"]
        calls = [c for c in usage if c["task"] == task]
        require(
            [int(c["request"]) for c in calls]
            == list(range(1, int(r["requests"]) + 1)),
            task,
        )
        require(all(c["provider_matched"] == "True" for c in calls), task)
        require(sum(int(c["tokens"]) for c in calls) == int(r["tokens"]), task)
        require(r["reward_valid"] == "True" and r["reward"] in ("0", "1"), task)
        require((r["checks"] == r["reference"]) == (r["reward"] == "1"), task)
        print(
            task,
            "exit",
            r["exit"],
            "reward",
            r["reward"],
            "checks",
            r["checks"],
            "tokens",
            r["tokens"],
        )


if __name__ == "__main__":
    check_trials()
    check_work()
    check_startup()
    check_public()

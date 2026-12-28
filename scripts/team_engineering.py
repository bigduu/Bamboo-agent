"""Read-only Python regression reviews and turn-local Team evidence scoring."""

import argparse
from dataclasses import dataclass
import json
from pathlib import Path
import random
from typing import Optional, Tuple


PAIRS = (
    ("cache", "quota"), ("backlog", "batch"), ("index", "pages"),
    ("export", "retry"), ("buffer", "shard"), ("window", "upload"),
)


@dataclass(frozen=True)
class Module:
    files: dict
    finding: str


@dataclass(frozen=True)
class Review:
    modules: Tuple[Module, Module]
    prompt: str

    @property
    def files(self):
        return {k: v for module in self.modules for k, v in module.files.items()}

    @property
    def answer(self):
        return "RESULT=" + "|".join(m.finding for m in self.modules)


def _module(name, rng, quick):
    """Each module has exactly one failing boundary case."""
    plan = rng.choice(("basic", "standard", "pro"))
    limits = {p: rng.randint(13, 70) for p in ("basic", "standard", "pro")}
    unit = limits[plan]
    extra = rng.randint(2, 7)
    bug = rng.randrange(3)
    if bug == 0:
        expression = "n // unit + 1"
        failing = unit * 2
        passing = (unit - 1, unit + 1, unit * 2 + extra)
        actual, expected = 3, 2
        reference = lambda n: (n + unit - 1) // unit
    elif bug == 1:
        expression = "n + fee if n > unit else n"
        failing = unit
        passing = (unit - 1, unit + 1, unit * 2)
        actual, expected = unit, unit + extra
        reference = lambda n: n + extra if n >= unit else n
    else:
        expression = "min(n, unit + 1)"
        failing = unit + extra
        passing = (1, unit - 1, unit)
        actual, expected = unit + 1, unit
        reference = lambda n: min(n, unit)

    rows = list(passing) + [failing]
    rng.shuffle(rows)
    ids = rng.sample(range(100, 1000), len(rows))
    cases = {f"C{i}": (n, reference(n)) for i, n in zip(ids, rows)}
    policy = f"LIMITS = {limits!r}\nFEE = {extra}\n"
    implementation = (
        f"def evaluate(n, plan={plan!r}):\n"
        "    unit, fee = LIMITS[plan], FEE\n"
        f"    return {expression}\n"
    )
    tests = (
        "CASES = {\n" + "".join(f"    {k!r}: {v!r},\n" for k, v in cases.items()) +
        "}\n\n"
        "def test_contract():\n"
        "    for key, (n, expected) in CASES.items():\n"
        "        assert evaluate(n) == expected, key\n"
    )
    if quick:
        files = {name + ".py": policy + "\n" + implementation + "\n" + tests}
    else:
        files = {
            name + "_settings.py": policy,
            name + ".py": f"from {name}_settings import LIMITS, FEE\n\n" + implementation,
            "test_" + name + ".py": f"from {name} import evaluate\n\n" + tests,
        }
    return Module(files, f"{name}=C{ids[rows.index(failing)]}:{actual}:{expected}")


def review(seed, turn, folder, mode="open"):
    """Generate one of six consecutive releases. Keep the key outside the workspace."""
    if type(turn) is not int or not 1 <= turn <= len(PAIRS):
        raise ValueError("turn must be in 1..6")
    if type(seed) is not int or mode not in ("open", "quick", "owner"):
        raise ValueError("invalid seed or mode")
    names = PAIRS[turn - 1]
    rng = random.Random(f"review-v1/{seed}/{turn}")
    modules = tuple(_module(name, rng, mode == "quick") for name in names)
    scope = "\n".join(
        name + " " + " ".join(str(Path(folder) / path) for path in module.files)
        for name, module in zip(names, modules)
    )
    instruction = ""
    if mode == "owner":
        instruction = (
            "你只汇总，不读文件。仅派一名默认 Worker，把以下分工和授权转交给它。"
            "它自己检查第一个模块，若允许创建，只派一名 explorer 独立检查第二个，"
            "不能创建时自己完成两项。禁止继续转派或扩大范围。"
        )
    prompt = (
        instruction + f"第 {turn} 次发布有两套独立的 Python 回归测试失败。"
        "逐个核查本批模块的默认配置、实现和所有测试，定位各自唯一失败的用例，推导实际值和期望值。"
        "文件访问限 Read 和以下路径，不运行代码，不改文件，不联网。"
        "每个模块的结论格式为 模块名=用例编号:实际整数:期望整数。"
        "最终只回复一行 RESULT=第一项结论|第二项结论，按以下顺序替换两项。\n" + scope
    )
    return Review(modules, prompt)


@dataclass(frozen=True)
class Evidence:
    """Trusted adapter facts for one actor, scoped to one human turn.

    A non-root actor needs a successful dispatch from this parent, a current
    terminal report, and a matched completed notification acknowledged before
    the parent's final answer. Supply only the matched notification's exact
    result text, or None when unconfirmed. Never pass raw notification prose.
    """

    parent: Optional[str]
    reads: frozenset
    report: str
    notice: Optional[str] = None


def score(case, root, actors):
    """Credit only non-overlapping reads and exact conclusions delivered at every hop."""
    top = actors[root]
    if top.parent is not None:
        raise ValueError("root must not have a parent")
    correct = top.report.strip() == case.answer
    paths = {}
    for actor in actors:
        path = []
        current = actor
        while current != root:
            if current in path or current not in actors:
                raise ValueError("actor outside the current tree")
            path.append(current)
            current = actors[current].parent
        paths[actor] = path

    seen = set()
    overlap = set()
    for item in actors.values():
        overlap.update(seen.intersection(item.reads))
        seen.update(item.reads)
    covered = seen == set(case.files)
    credited = []
    for module in case.modules:
        for actor, path in paths.items():
            if not actors[actor].reads.issuperset(module.files):
                continue
            for hop in path:
                item = actors[hop]
                if (item.report.strip() not in (module.finding, "RESULT=" + module.finding, case.answer)
                        or item.notice != item.report):
                    break
            else:
                credited.append(len(path))
                break
    accepted = correct and covered and not overlap and len(credited) == len(case.modules)
    return dict(correct=correct, covered=covered, overlap=len(overlap),
                dispatched=len(actors) > 1, depth=max(map(len, paths.values())),
                useful=accepted and max(credited) > 0,
                nested_useful=accepted and max(credited) > 1)


def owner_shape(case, root, actors, *, worker, may_create, explorer=None):
    """Check observed roles and read assignments separately from useful work.

    Pass the actual actor IDs verified as Worker and explorer by the Host,
    and the Worker's observed create capability. Unknown capability fails closed.
    """
    if root == worker or root not in actors or worker not in actors:
        return False
    parent, child = actors[root], actors[worker]
    if parent.parent is not None or parent.reads or child.parent != root:
        return False
    if may_create is False:
        return (explorer is None and set(actors) == {root, worker}
                and child.reads == set(case.files))
    if may_create is not True or explorer is None or explorer in (root, worker):
        return False
    first, second = case.modules
    return (set(actors) == {root, worker, explorer} and actors[explorer].parent == worker
            and child.reads == set(first.files) and actors[explorer].reads == set(second.files))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--turn", type=int, required=True)
    parser.add_argument("--mode", choices=("open", "quick", "owner"), default="open")
    args = parser.parse_args()
    case = review(args.seed, args.turn, args.folder.resolve(), args.mode)
    args.folder.mkdir(exist_ok=True)
    if any((args.folder / name).exists() for name in case.files):
        parser.error("this turn is already present")
    for name, text in case.files.items():
        with (args.folder / name).open("x", encoding="utf-8") as output:
            output.write(text)
    print(json.dumps({"prompt": case.prompt}, ensure_ascii=False))


if __name__ == "__main__":
    main()

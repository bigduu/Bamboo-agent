"""Generate paired multi-stage release investigations without contacting a provider."""

import argparse
import json
from pathlib import Path
import random

from team_engineering import Module, Review


RELEASES = (
    ("upload", "download"), ("archive", "restore"), ("query", "export"),
    ("ingest", "index"), ("compute", "storage"), ("transfer", "backup"),
)


def _rules(rng, unit, fee):
    # Keep the oracle independent of the executable formulas. In every family
    # the two distractors fix the failing row but break a passing one.
    family = rng.randrange(3)
    if family == 0:
        return (
            ("n // u + 1", "(n + u - 1) // u", "n // u", "min(n // u + 1, 2)"),
            [(unit - 1, 1), (unit + 1, 2), (2 * unit + fee, 3)],
            (2 * unit, 3, 2),
        )
    if family == 1:
        return (
            ("n + (fee if n > u else 0)", "n + (fee if n >= u else 0)",
             "n + fee", "n + (fee if n == u else 0)"),
            [(unit - 1, unit - 1), (unit + 1, unit + 1 + fee), (2 * unit, 2 * unit + fee)],
            (unit, unit, unit + fee),
        )
    return (
        ("min(n, u + 1)", "min(n, u)", "u", "max(n - fee, u)"),
        [(1, 1), (unit - 1, unit - 1), (unit, unit)],
        (unit + fee, unit + 1, unit),
    )


def _module(name, rng):
    test, service, rule, config = [
        f"{name}_{suffix:010x}" for suffix in rng.sample(range(1 << 40), 4)
    ]
    plans = {"basic": rng.randint(10, 29), "plus": rng.randint(30, 59)}
    plan, fee = rng.choice(list(plans)), rng.randint(2, 7)
    free, rate = rng.randint(1, 5), rng.randint(2, 5)
    formulas, passing, (n, actual, expected) = _rules(rng, plans[plan], fee)
    rows = passing + [(n, expected)]
    rng.shuffle(rows)
    cases = {f"C{key}": (x + free, y * rate)
             for key, (x, y) in zip(rng.sample(range(100, 1000), 4), rows)}
    failed = next(key for key, (x, _) in cases.items() if x == n + free)
    # Vary both the source order and the deployment mapping across releases.
    variants = [formulas[0], *rng.sample(formulas[1:], 3)]
    choices = dict(zip("ABC", rng.sample((1, 2, 3), 3)))
    patch = next(code for code, index in choices.items() if variants[index] == formulas[1])
    files = {
        f"test_{test}.py": (
            f"from {service} import evaluate\n\n"
            f"MODULE = {name!r}\nCASES = {cases!r}\n\n"
            "def test_contract(patch=None):\n"
            "    for key, (usage, expected) in CASES.items():\n"
            "        assert evaluate(usage, patch) == expected, key\n"
        ),
        f"{service}.py": (
            f"from {rule} import billable\n\n"
            "def evaluate(usage, patch=None):\n"
            f"    return billable(usage - {free}, {plan!r}, patch) * {rate}\n"
        ),
        f"{rule}.py": (
            f"from {config} import LIMITS, FEE, PATCHES\n\n"
            "def billable(n, plan, patch):\n"
            "    u, fee = LIMITS[plan], FEE\n"
            "    index = 0 if patch is None else PATCHES[patch]\n"
            "    return (\n" + "".join(f"        {f},\n" for f in variants) +
            "    )[index]\n"
        ),
        f"{config}.py": f"LIMITS = {plans!r}\nFEE = {fee}\nPATCHES = {choices!r}\n",
    }
    return Module(files, f"{name}={failed}:{actual * rate}:{expected * rate}:{patch}")


def investigation(seed, turn, folder, mode="open"):
    """Return identical modules across conditions, revealing only entry paths in open."""
    if type(turn) is not int or not 1 <= turn <= len(RELEASES):
        raise ValueError("turn must be in 1..6")
    if type(seed) is not int or mode not in ("open", "flat"):
        raise ValueError("invalid seed or mode")
    rng = random.Random(f"investigation-v1/{seed}/{turn}")
    names = RELEASES[turn - 1]
    modules = tuple(_module(name, rng) for name in names)
    paths = []
    for name, module in zip(names, modules):
        files = module.files if mode == "flat" else [next(iter(module.files))]
        paths.append(name + " " + " ".join(str(Path(folder) / path) for path in files))
    prompt = (
        f"计费系统第 {turn} 次发布，两条独立业务链各有一个回归用例失败。"
        "从各自测试入口沿同目录的 from 导入逐层追到配置，模块名加 .py 即文件名。"
        "仅限 Read 本轮两条链的文件，不运行代码、不改文件、不联网。"
        "逐一核算默认实现，找出唯一失败的用例和实际、期望值。"
        "再核对 A、B、C 三种补丁，选出能通过该模块全部测试的唯一代号。"
        "每项结论格式为 模块名=用例编号:实际整数:期望整数:补丁代号。"
        "按下列顺序替换两项，最终只回复一行 RESULT=第一项结论|第二项结论。\n" + "\n".join(paths)
    )
    return Review(modules, prompt)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--turn", type=int, choices=range(1, 7), required=True)
    parser.add_argument("--mode", choices=("open", "flat"), default="open")
    args = parser.parse_args()
    folder = args.folder
    if folder.is_symlink():
        parser.error("expected a fixture directory, not a symlink")
    folder.mkdir(exist_ok=True)
    case = investigation(args.seed, args.turn, folder.resolve(), args.mode)
    if any(p.exists() or p.is_symlink() for p in (folder / name for name in case.files)):
        parser.error("a file for this release already exists")
    for name, source in case.files.items():
        with (folder / name).open("x", encoding="utf-8") as output:
            output.write(source)
    print(json.dumps({"prompt": case.prompt}, ensure_ascii=False))


if __name__ == "__main__":
    main()

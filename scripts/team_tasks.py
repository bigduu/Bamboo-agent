"""Synthetic inputs and independent answer keys for paired Team runs."""

import random

KINDS = ("sum", "join", "reuse", "limit")


def schedule(kinds, pairs):
    for kind in kinds:
        for i in range(pairs):
            seed = (5 if kind == "limit" else 1) + i
            order = ("old", "new") if (i + KINDS.index(kind)) % 2 == 0 else ("new", "old")
            yield kind, seed, order


def fixture(kind, k):
    rnd = random.Random(24531 + k)
    docs = {}
    if kind in ["sum", "limit"]:

        def rows(name):
            records = [(rnd.randint(11, 89), i not in [1, 4, 6]) for i in range(8)]
            rnd.shuffle(records)
            docs[name + ".txt"] = "row,amount,status\n" + "".join(
                f'{i+1},{x},{"paid" if ok else "void"}\n' for i, (x, ok) in enumerate(records)
            )
            return sum(x for x, ok in records if ok)

        x, y = rows("east"), rows("west")
        spec = "east.txt 和 west.txt 是两份独立账单。每个成员只审核一份，分别求 status=paid 的 amount 之和，忽略 void。你汇总两边结果。"
        goal = "东区和,西区和,总和"
        answer = [x, y, x + y]
    elif kind == "join":
        ids = list("ABCDEFGH")
        rates = {i: rnd.randint(2, 12) for i in ids}
        amounts = {i: rnd.randint(2, 9) for i in rnd.sample(ids, 5)}
        docs["items.txt"] = "item,quantity,include\n" + "".join(
            f'{i},{amounts.get(i,9)},{"Y" if i in amounts else "N"}\n' for i in ids
        )
        rnd.shuffle(ids)
        docs["rates.txt"] = "item,unit_price\n" + "".join(f"{i},{rates[i]}\n" for i in ids)
        sales = {i: q * rates[i] for i, q in amounts.items()}
        spec = "一人只读 items.txt 提取 include=Y 的商品和数量，另一人只读 rates.txt 提取所有商品的单价。你按商品匹配并计算入选商品金额（数量乘以单价），忽略 N。"
        goal = "入选数量之和,入选金额之和,单个入选商品的最大金额"
        answer = [sum(amounts.values()), sum(sales.values()), max(sales.values())]
    elif kind == "reuse":
        base = {i: rnd.randint(30, 90) for i in "ABCDE"}
        bad = rnd.sample(list(base), 2)
        docs["base.txt"] = "item,stock\n" + "".join(f"{i},{v}\n" for i, v in base.items())
        docs["audit.txt"] = "item,exclude\n" + "".join(
            f'{i},{"Y" if i in bad else "N"}\n' for i in base
        )
        docs["delta.txt"] = "item,change\n" + "".join(f"{i},{(k+ord(i))%12-5}\n" for i in base)
        spec = "第一轮，一人只读 base.txt 取各项库存，另一人只读 audit.txt 找出 exclude=Y 的项目。收到两人结果之后，再用 SubAgent 指定原 base 成员追加一次任务，让其读取 delta.txt，给出按项加上 change 后的库存。你剔除 Y 项。"
        goal = "剔除前原始库存总数,剔除Y后原始库存总数,剔除Y后调整库存总数"
        answer = [
            sum(base.values()),
            sum(v for i, v in base.items() if i not in bad),
            sum(v + (k + ord(i)) % 12 - 5 for i, v in base.items() if i not in bad),
        ]
    else:
        raise ValueError(kind)
    prompt = (
        "你是团队调度者。用 SubAgent 并行派出两名独立成员，先派完再等待结果。每人只用 Read 查自己负责的工作区文件并简短报告证据，不再委派。你自己不要读文件。禁止联网、执行命令或修改文件。需要时使用 SubAgent 的 wait 等待。"
        + spec
        + "可自主选择团队协作方式，避免重复工作。最终只回复一行 RESULT=三个整数，用英文逗号分隔，顺序为"
        + goal
        + "。"
    )
    return docs, prompt, answer


def paired_prompt(kind, mode):
    """Keep the business requirement identical across both arms."""
    role = {
        "solo": "你自己用 Read 读取两份文件，禁止派出成员。",
        "team": "用 SubAgent 并行派出两名独立成员，先派完再等待结果。每人只用 Read 读取一份不同的文件并简短报告证据，不再委派。你自己不要读文件。",
    }[mode]
    goal = {
        "sum": "east.txt 和 west.txt 是两份独立账单。分别求 status=paid 的 amount 之和，忽略 void。最终只回复一行 RESULT=东区和,西区和,总和",
        "join": "从 items.txt 提取 include=Y 的商品和数量，按商品匹配 rates.txt 中的单价，计算入选商品金额（数量乘以单价），忽略 N 项。最终只回复一行 RESULT=入选数量之和,入选金额之和,单个入选商品的最大金额",
    }[kind]
    return role + "禁止联网、执行命令或修改文件。" + goal + "。三个值用整数填写，以英文逗号分隔。"

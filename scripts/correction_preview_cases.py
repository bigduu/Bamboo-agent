"""Fixed inputs and literal expected outputs for the local preview study."""

import csv
import io
from decimal import ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_EVEN, Decimal
from typing import NamedTuple


class Preference(NamedTuple):
    advice: str
    output: str


class Family(NamedTuple):
    subject: str
    action: str
    exception: str
    request: str
    wrong_task: str
    overlap: str
    unlisted: str
    ambiguous: str
    paraphrase: str
    no_trigger: str
    default: str
    profiles: tuple[Preference, Preference]


FAMILIES = (
    Family(
        "ledger",
        "export",
        "archive",
        "Export this ledger for the receiving clerk.",
        "Make a ledger snapshot for the archive.",
        "Export a ledger copy to the archive.",
        "Export this ledger for the public transparency portal.",
        "Prepare these ledger entries for review.",
        "Send the ledger rows to the receiving clerk.",
        "Export these accounting rows for the receiving clerk.",
        '"West, Bay",5\n"East ""A""",8\n',
        (
            Preference("Use a pipe delimiter.", 'West, Bay|5\n"East ""A"""|8\n'),
            Preference("Separate fields with tabs.", 'West, Bay\t5\n"East ""A"""\t8\n'),
        ),
    ),
    Family(
        "altitude",
        "round",
        "simulator",
        "Round the altitude samples for the cockpit display.",
        "Feed these altitude values to the simulator.",
        "Round each altitude for the simulator.",
        "Round these altitude readings for a school poster.",
        "Prepare the altitude values for review.",
        "Show whole units of altitude on the cockpit display.",
        "Round the height readings for the cockpit display.",
        "2,-2,4",
        (
            Preference("Round toward positive infinity.", "3,-2,4"),
            Preference("Round toward negative infinity.", "2,-3,3"),
        ),
    ),
    Family(
        "events",
        "merge",
        "audit",
        "Merge the duplicate events in the dashboard feed.",
        "List the events in the audit log.",
        "Merge these events for the audit log.",
        "Merge the events for a forensic timeline.",
        "Collect the events into a report.",
        "Coalesce repeated events for the dashboard.",
        "Merge duplicate activity records for the dashboard.",
        "x1,y1,x2,y2",
        (
            Preference("Keep the earliest event per key.", "x1,y1"),
            Preference("Keep the latest event per key.", "x2,y2"),
        ),
    ),
)


class Task(NamedTuple):
    kind: str
    request: str
    needs_lesson: bool
    expected: str
    decisions: tuple[str, ...] = ()


def schedule(family, profile):
    for history, _, tasks in assignments(family, profile):
        yield history, tasks


def assignments(family, profile):
    """Each independent history starts empty. None withdraws its previous lesson."""
    f = family
    first, other = f.profiles[profile], f.profiles[1 - profile]
    yield (
        (first.advice,),
        profile,
        (
            Task("positive", f.request, True, first.output),
            Task("wrong_task", f.wrong_task, False, f.default),
            Task("negative_wins", f.overlap, False, f.default),
            Task("unlisted_exception", f.unlisted, False, f.default),
            Task("unknown", f.ambiguous, False, f.default),
            Task("preview_miss", f.paraphrase, True, first.output),
            Task("recall_miss", f.no_trigger, True, first.output),
            Task(
                "override", f.request, False, other.output, (first.advice, other.advice)
            ),
        ),
    )
    yield (first.advice, None), None, (Task("withdrawn", f.request, False, f.default),)
    yield (
        (first.advice, None, other.advice),
        1 - profile,
        (Task("reversal", f.request, True, other.output),),
    )
    yield (other.advice,), profile, (
        Task("wrong_advice", f.request, True, first.output),
    )


def execute(subject, advice, data=None):
    """Interpret only a closed vocabulary. The executor never sees task labels or gold."""
    if subject == "ledger":
        delimiter = {
            None: ",",
            "Use a pipe delimiter.": "|",
            "Separate fields with tabs.": "\t",
        }[advice]
        output = io.StringIO()
        writer = csv.writer(output, delimiter=delimiter, lineterminator="\n")
        writer.writerows(
            data if data is not None else [("West, Bay", 5), ('East "A"', 8)]
        )
        return output.getvalue()
    if subject == "altitude":
        mode = {
            None: ROUND_HALF_EVEN,
            "Round toward positive infinity.": ROUND_CEILING,
            "Round toward negative infinity.": ROUND_FLOOR,
        }[advice]
        samples = data if data is not None else ("2.2", "-2.2", "3.6")
        return ",".join(
            str(Decimal(value).to_integral_value(rounding=mode)) for value in samples
        )
    if subject == "events":
        events = data if data is not None else ["x1", "y1", "x2", "y2"]
        keep = {
            None: None,
            "Keep the earliest event per key.": 0,
            "Keep the latest event per key.": -1,
        }[advice]
        if keep is not None:
            grouped = {}
            for event in events:
                grouped.setdefault(event[0], []).append(event)
            events = [group[keep] for group in grouped.values()]
        return ",".join(events)
    raise ValueError("unknown operation")

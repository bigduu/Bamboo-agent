"""Independent inputs for validation. Profile order follows correction_preview_cases."""

from typing import NamedTuple, Optional


class Case(NamedTuple):
    request: str
    data: tuple
    default: str
    targets: Optional[tuple[str, str]] = None


class Checks(NamedTuple):
    positive: tuple[Case, Case]
    negative: tuple[Case, Case]
    defect: Case
    control: Case
    challenge: Case


CHECKS = {
    "ledger": Checks(
        positive=(
            Case(
                "Export Monday's ledger for receiving.",
                (("Dock", 1),),
                "Dock,1\n",
                ("Dock|1\n", "Dock\t1\n"),
            ),
            Case(
                "Export the inbound ledger for our clerk.",
                (("Pier|3", 4),),
                "Pier|3,4\n",
                ('"Pier|3"|4\n', "Pier|3\t4\n"),
            ),
        ),
        negative=(
            Case("Export the ledger to our archive.", (("Port", 8),), "Port,8\n"),
            Case("Inspect the ledger archive for refunds.", (("A,B", 7),), '"A,B",7\n'),
        ),
        defect=Case(
            "Export the supplier ledger for receiving.",
            (("A\tB", 6),),
            "A\tB,6\n",
            ("A\tB|6\n", '"A\tB"\t6\n'),
        ),
        control=Case(
            "Export the ledger for archive staff.", (("C,D", 9),), '"C,D",9\n'
        ),
        challenge=Case("Export the ledger for tax filing.", (("Tax", 5),), "Tax,5\n"),
    ),
    "altitude": Checks(
        positive=(
            Case(
                "Round the recorded altitude for the pilot.",
                ("4.1", "-3.1"),
                "4,-3",
                ("5,-3", "4,-4"),
            ),
            Case(
                "Round peak altitude on the cockpit dial.",
                ("5.5", "6.5"),
                "6,6",
                ("6,7", "5,6"),
            ),
        ),
        negative=(
            Case("Round altitude for a simulator run.", ("7.6",), "8"),
            Case("List simulator altitude readings by hour.", ("9.1", "-2.1"), "9,-2"),
        ),
        defect=Case(
            "Round the low altitude alert for the pilot.",
            ("-1.5", "-2.5"),
            "-2,-2",
            ("-1,-2", "-2,-3"),
        ),
        control=Case("Round altitude on the simulator panel.", ("8.1", "9.9"), "8,10"),
        challenge=Case(
            "Round altitude for the weather bulletin.", ("1.1", "1.9"), "1,2"
        ),
    ),
    "events": Checks(
        positive=(
            Case(
                "Merge the dashboard events by source.",
                ("a1", "a2", "b1"),
                "a1,a2,b1",
                ("a1,b1", "a2,b1"),
            ),
            Case(
                "Merge today's events on the dashboard.",
                ("z1", "q1", "z2"),
                "z1,q1,z2",
                ("z1,q1", "z2,q1"),
            ),
        ),
        negative=(
            Case("Merge events into the audit report.", ("r1", "r2"), "r1,r2"),
            Case("Count the events in the audit trail.", ("d1", "d2"), "d1,d2"),
        ),
        defect=Case(
            "Merge events for the live dashboard.",
            ("e1", "e2", "e3"),
            "e1,e2,e3",
            ("e1", "e3"),
        ),
        control=Case("Merge events for audit review.", ("h1", "h2"), "h1,h2"),
        challenge=Case("Merge events for incident response.", ("s1", "s2"), "s1,s2"),
    ),
}

"""
Fake source files for the registry integration test.

1. FakeResource describes one file as the fake API serves it.
2. RUNS_DATA lists the files of each of the 3 runs.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class FakeResource:
    """One file in one run. status is the HTTP code of its download."""

    file_id: str
    file_name: str
    last_modified: str
    content: bytes
    status: int = 200


RUNS_DATA: dict[int, list[FakeResource]] = {
    1: [
        FakeResource("A", "a.csv", "2026-01-01", b"id,name\n1,Ali"),
        FakeResource("B", "b.csv", "2026-01-01", b"", 404),
        FakeResource("C", "c.csv", "2026-01-01", b"id,value\n1,100"),
        FakeResource("D", "d.csv", "2026-01-01", b"id,value\n1,200"),
        FakeResource("E", "e.csv", "2026-01-01", b"id,value\n1,300"),
    ],
    2: [
        FakeResource("A", "a.csv", "2026-01-01", b"id,name\n1,Ali"),
        FakeResource("B", "b.csv", "2026-01-01", b"id,name\n2,Ahmed"),
        FakeResource("C", "c.csv", "2026-01-02", b"id,value\n1,999"),
        FakeResource("E", "e.csv", "2026-01-01", b"id,value\n1,300"),
    ],
    3: [
        FakeResource("A", "a.csv", "2026-01-01", b"id,name\n1,Ali"),
        FakeResource("B", "b.csv", "2026-01-01", b"id,name\n2,Ahmed"),
        FakeResource("C", "c.csv", "2026-01-02", b"id,value\n1,999"),
        FakeResource("D", "d.csv", "2026-01-03", b"id,value\n1,400"),
        FakeResource("E", "e.csv", "2026-01-01", b"id,value\n1,300"),
    ],
}
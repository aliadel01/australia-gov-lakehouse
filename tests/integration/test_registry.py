"""
Integration test of the source file registry over 3 runs.

1. Create the registry table.
2. For each run: serve its files, run main(), read the registry.
3. Compare the registry with the rows of that run in expected_registry.json.
4. Fail once at the end and show all the differences.

expected_registry.json holds the expected rows by run and by file_id.
- Only the columns written in a row are compared.
- "{base_url}" is replaced by the address of the fake API.
- discovered_at and downloaded_at change on every test, so they use words:
    null       must be empty.
    "new"      must be set.
    "unchanged" must be equal to the value before this run.
    "updated"  must be set and later than the value before this run.
"""

import json
from pathlib import Path

from fake_files import RUNS_DATA

EXPECTED_PATH = Path(__file__).parent / "expected_registry.json"
TIMESTAMP_COLUMNS = ("discovered_at", "downloaded_at")


def load_expected(base_url: str) -> dict[int, dict[str, dict]]:
    """Read the expected rows by run number and by file_id."""
    text = EXPECTED_PATH.read_text().replace("{base_url}", base_url)
    return {int(run): rows for run, rows in json.loads(text).items()}


def read_registry(spark, path: str) -> dict[str, dict]:
    """Return the registry rows by file_id. Fail on duplicate rows."""
    rows = spark.read.format("delta").load(path).collect()
    table = {row.file_id: row.asDict() for row in rows}
    assert len(table) == len(rows), "duplicate file_id in the registry"
    return table


def compare_timestamp(
    column: str, expected: str | None, actual, old
) -> str | None:
    """Return a difference text for one timestamp column, or None if it is fine."""
    if expected is None:
        ok = actual is None
    elif expected == "new":
        ok = actual is not None
    elif expected == "unchanged":
        ok = actual == old
    elif expected == "updated":
        ok = actual is not None and (old is None or actual > old)
    else:
        raise ValueError(f"Unknown timestamp word in the JSON: {expected}")
    if ok:
        return None
    return f"{column}: expected {expected}, got {actual} (before: {old})"


def compare_row(expected: dict, actual: dict, before: dict | None) -> list[str]:
    """Compare the columns written in the expected row. Return the differences."""
    differences = []
    for column, expected_value in expected.items():
        actual_value = actual.get(column)
        if column in TIMESTAMP_COLUMNS:
            old = before.get(column) if before else None
            difference = compare_timestamp(column, expected_value, actual_value, old)
            if difference:
                differences.append(difference)
        elif actual_value != expected_value:
            differences.append(
                f"{column}: expected {expected_value!r}, got {actual_value!r}"
            )
    return differences


def compare_registry(
    run: int, expected: dict[str, dict], actual: dict[str, dict], before: dict[str, dict]
) -> list[str]:
    """
    Compare the whole registry with the expected rows of one run.

    1. A row missing from the registry is a difference.
    2. A row that should not be there is a difference.
    3. Every other row is compared column by column.
    """
    differences = []
    for file_id in sorted(expected.keys() | actual.keys()):
        if file_id not in actual:
            differences.append(f"run {run} | {file_id}: row is missing")
        elif file_id not in expected:
            differences.append(f"run {run} | {file_id}: row is not expected")
        else:
            row_differences = compare_row(
                expected[file_id], actual[file_id], before.get(file_id)
            )
            differences += [f"run {run} | {file_id} | {d}" for d in row_differences]
    return differences


def test_registry_over_three_runs(spark, fake_api, registry):
    """
    Run main() 3 times and compare the registry with the JSON after each run.

    1. Create the registry table.
    2. Serve the run files and call main().
    3. Compare the registry with the expected rows.
    4. Report all differences together.
    """
    expected = load_expected(fake_api.base_url)
    registry.ensure_registry_table(spark)
    differences: list[str] = []

    for run, resources in RUNS_DATA.items():
        before = read_registry(spark, registry.REGISTRY_PATH)
        fake_api.serve(resources)
        registry.main()
        after = read_registry(spark, registry.REGISTRY_PATH)
        differences += compare_registry(run, expected[run], after, before)

    assert not differences, "\n" + "\n".join(differences)
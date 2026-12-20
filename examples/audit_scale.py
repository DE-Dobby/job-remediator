"""Local synthetic scale checks. Run each case in a fresh Python process."""
from argparse import ArgumentParser
from pathlib import Path
from resource import RUSAGE_SELF, getrusage
import sys
from tempfile import TemporaryDirectory
from time import perf_counter

from remediator.bad_records import CSV, Column, Limits, Schema, inspect_csv
from remediator.data_audit import Evidence, audit


def measure(case, operation):
    start = perf_counter()
    result = operation()
    elapsed = perf_counter() - start
    peak = getrusage(RUSAGE_SELF).ru_maxrss / (1024 ** 2 if sys.platform == "darwin" else 1024)
    print(f"{case} seconds={elapsed:.3f} process_peak_MiB={peak:.2f}")
    return result


def compare(root, case):
    schema = Schema((Column("site", "integer"), Column("item", "integer"),
                     Column("amount", "decimal")), ("site", "item"))
    source, output = CSV("closed", root / "a.csv"), CSV("published", root / "b.csv")
    with source.path.open("w", encoding="utf-8") as left, output.path.open(
            "w", encoding="utf-8") as right:
        left.write("site,item,amount\n")
        right.write("amount,item,site\n")
        for i in range(100_000):
            site, item = divmod(i, 1000)
            left.write(f"{site},{item},{i}.01\n")
            if case != "swap" and i % 10 == 0:
                continue
            value = 3 - i if case == "swap" and i in (1, 2) else i
            if case == "replace" and i == 1:
                site += 100
            right.write(f"{value}.01,{item},{site}\n")
    snapshot = Evidence("stock", "2025-01-01", "s1", "run1", "i1", "i1", "o1",
                        "copy", closed=True, committed=True, consistent=True)
    limits = None if case == "row_limit" else Limits(rows=100_000, cells=300_000)
    result = measure(case, lambda: audit(schema, source, output, lambda: snapshot,
                                         rule="copy", limits=limits))
    print(result)
    if case == "row_limit":
        assert result.status == "unknown" and result.action == "limit" and not result.affected
    else:
        assert result.status == "difference"
        assert (result.missing, result.extra, result.changed) == {
            "missing": (10_000, 0, 0), "replace": (10_001, 1, 0), "swap": (0, 0, 2)
        }[case]


def trace(root, case):
    schema = Schema((Column("id", "integer"), Column("day", "date"),
                     Column("note", "text")), ("id",), unique=True)
    files = tuple(CSV(f"part{i}", root / f"{i}.csv") for i in range(1, 501))
    for i, source in enumerate(files, 1):
        day = "2025-02-29" if case == "date" and i == 437 else "2025-02-28"
        key = 1 if case == "duplicate" and i == 500 else i
        source.path.write_text(f'id,day,note\n{key},{day},"two\nlines"\n', encoding="utf-8")
    limits = None if case == "file_limit" else Limits(files=500)
    result = measure(case, lambda: inspect_csv(files, schema, limits=limits))
    print(result)
    if case == "file_limit":
        assert result.status == "hold" and result.issues[0].reason == "limit"
        return
    assert result.records == 500 and result.status == "invalid"
    if case == "date":
        issue, = result.issues
        pos = issue.location
        assert result.rejected == 1 and issue.reason == "date" and issue.columns == ("day",)
        assert (pos.alias, pos.record, pos.first, pos.last) == ("part437", 1, 2, 3)
    else:
        assert result.rejected == 2
        assert [(i.location.alias, i.reason, i.group) for i in result.issues] == [
            ("part1", "duplicate", 1), ("part500", "duplicate", 1)]


if __name__ == "__main__":
    parser = ArgumentParser()
    comparisons = ("missing", "replace", "swap", "row_limit")
    parser.add_argument("case", choices=comparisons + ("date", "duplicate", "file_limit"))
    selected = parser.parse_args().case
    with TemporaryDirectory() as directory:
        run = compare if selected in comparisons else trace
        run(Path(directory), selected)

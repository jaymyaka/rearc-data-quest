"""Validate local rehearsal CSVs against expected_answers.py.

Standard library only (no pandas), so it runs in any Python 3.10+
environment. Checks BOTH the SQL and PySpark output for each question.
Exit code 0 only if every check passes.
"""

import csv
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src" / "validation"))
from expected_answers import (  # noqa: E402
    Q1,
    Q2_SERIES_COUNT,
    Q2_SPOT_CHECKS,
    Q3_ROW_COUNT,
    Q3_SPOT_CHECKS,
)

OUT = REPO / "local_run" / "output"
TOLERANCE = 0.01
failures = []


def rows(name):
    with open(OUT / name, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def check(label, actual, expected):
    ok = actual is not None and abs(float(actual) - float(expected)) <= TOLERANCE
    print(f"{'PASS' if ok else 'FAIL'}  {label}: actual={actual} expected={expected}")
    if not ok:
        failures.append(label)


def check_equal(label, actual, expected):
    ok = actual == expected
    print(f"{'PASS' if ok else 'FAIL'}  {label}: actual={actual} expected={expected}")
    if not ok:
        failures.append(label)


def as_bool(value):
    return str(value).strip().lower() in ("true", "1", "t", "yes")


def validate(source):
    print(f"== Q1 ({source}) ==")
    row = rows(f"q1_{source}.csv")[0]
    check(f"Q1[{source}] mean_population", row["mean_population"], Q1["mean_population"])
    check(f"Q1[{source}] stddev_sample", row["stddev_sample"], Q1["stddev_sample"])
    check(f"Q1[{source}] stddev_pop", row["stddev_pop"], Q1["stddev_pop"])
    check_equal(f"Q1[{source}] years_included", int(float(row["years_included"])), Q1["years_included"])

    print(f"== Q2 ({source}) ==")
    q2 = rows(f"q2_{source}.csv")
    check_equal(f"Q2[{source}] series count", len(q2), Q2_SERIES_COUNT)
    by_series = {r["series_id"]: r for r in q2}
    for series_id, (year, total, quarters, complete) in Q2_SPOT_CHECKS.items():
        r = by_series.get(series_id)
        if r is None:
            print(f"FAIL  Q2[{source}] {series_id}: missing")
            failures.append(series_id)
            continue
        check_equal(f"Q2[{source}] {series_id} best_year", int(float(r["best_year"])), year)
        check(f"Q2[{source}] {series_id} summed_value", r["summed_value"], total)
        check_equal(f"Q2[{source}] {series_id} quarters", int(float(r["quarters_in_year"])), quarters)
        check_equal(f"Q2[{source}] {series_id} complete", as_bool(r["is_complete_year"]), complete)
        if not r.get("series_label"):
            print(f"FAIL  Q2[{source}] {series_id}: series_label is empty")
            failures.append(f"{series_id} label")

    print(f"== Q3 ({source}) ==")
    q3 = rows(f"q3_{source}.csv")
    check_equal(f"Q3[{source}] row count", len(q3), Q3_ROW_COUNT)
    by_year = {int(float(r["year"])): r for r in q3}
    for year, (value, population) in Q3_SPOT_CHECKS.items():
        r = by_year.get(year)
        if r is None:
            print(f"FAIL  Q3[{source}] {year}: missing")
            failures.append(f"Q3 {year}")
            continue
        check(f"Q3[{source}] {year} value", r["value"], value)
        actual_pop = None if r["population"] in ("", None) else int(float(r["population"]))
        check_equal(f"Q3[{source}] {year} population", actual_pop, population)


def main():
    missing = [f"q{q}_{s}.csv" for q in (1, 2, 3) for s in ("sql", "pyspark")
               if not (OUT / f"q{q}_{s}.csv").exists()]
    if missing:
        print(f"FAIL  missing outputs in {OUT}: {', '.join(missing)}")
        print("Run scripts/run_local.sh first (it runs the Spark rehearsal).")
        return 1
    for source in ("pyspark", "sql"):
        validate(source)
    if failures:
        print(f"\nRESULT: FAIL ({len(failures)} checks failed)")
        return 1
    print("\nRESULT: PASS (all checks, both implementations)")
    return 0


if __name__ == "__main__":
    sys.exit(main())

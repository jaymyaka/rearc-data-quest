"""Validate the Gold tables against the expected answers.

Run inside Databricks (notebook or job) after the pipeline has run:

    python validate_gold.py --catalog workspace

It reads gold_q1_population_stats, gold_q2_best_year_per_series and
gold_q3_series_q01_population and prints PASS or FAIL per question,
with the actual value next to the expected one. Exit code is 0 only if
every check passes, so it can gate a deployment or a screenshot session.

Expected values: see expected_answers.py next to this file. They were
computed locally from the raw sources, independently of Spark, so this
is a real cross-check and not the pipeline grading its own homework.
"""

import argparse

from expected_answers import Q1, Q2_SERIES_COUNT, Q2_SPOT_CHECKS, Q3_ROW_COUNT, Q3_SPOT_CHECKS

TOLERANCE = 0.01

failures = []


def check(label, actual, expected):
    ok = actual is not None and abs(float(actual) - float(expected)) <= TOLERANCE
    print(f"{'PASS' if ok else 'FAIL'}  {label}: actual={actual} expected={expected}")
    if not ok:
        failures.append(label)
    return ok


def check_equal(label, actual, expected):
    ok = actual == expected
    print(f"{'PASS' if ok else 'FAIL'}  {label}: actual={actual} expected={expected}")
    if not ok:
        failures.append(label)
    return ok


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="workspace")
    parser.add_argument("--gold-schema", default="gold")
    args = parser.parse_args()

    from pyspark.sql import SparkSession

    spark = SparkSession.active()
    prefix = f"{args.catalog}.{args.gold_schema}"

    print("== Q1: population stats 2013-2018 ==")
    q1 = spark.table(f"{prefix}.gold_q1_population_stats").collect()[0]
    check("Q1 mean_population", q1["mean_population"], Q1["mean_population"])
    check("Q1 stddev_sample", q1["stddev_sample"], Q1["stddev_sample"])
    check("Q1 stddev_pop", q1["stddev_pop"], Q1["stddev_pop"])
    check_equal("Q1 years_included", int(q1["years_included"]), Q1["years_included"])

    print("== Q2: best year per series ==")
    q2 = spark.table(f"{prefix}.gold_q2_best_year_per_series")
    check_equal("Q2 series count", q2.count(), Q2_SERIES_COUNT)
    rows = {row["series_id"]: row for row in q2.collect()}
    for series_id, (year, total, quarters, complete) in Q2_SPOT_CHECKS.items():
        row = rows.get(series_id)
        if row is None:
            print(f"FAIL  Q2 {series_id}: missing from Gold")
            failures.append(series_id)
            continue
        check_equal(f"Q2 {series_id} best_year", int(row["best_year"]), year)
        check(f"Q2 {series_id} summed_value", row["summed_value"], total)
        check_equal(f"Q2 {series_id} quarters", int(row["quarters_in_year"]), quarters)
        check_equal(f"Q2 {series_id} complete", bool(row["is_complete_year"]), complete)
        if not row["series_label"]:
            print(f"FAIL  Q2 {series_id}: series_label is empty")
            failures.append(f"{series_id} label")

    print("== Q3: PRS30006032 Q01 with population ==")
    q3 = spark.table(f"{prefix}.gold_q3_series_q01_population")
    check_equal("Q3 row count", q3.count(), Q3_ROW_COUNT)
    by_year = {int(row["year"]): row for row in q3.collect()}
    for year, (value, population) in Q3_SPOT_CHECKS.items():
        row = by_year.get(year)
        if row is None:
            print(f"FAIL  Q3 {year}: missing from Gold")
            failures.append(f"Q3 {year}")
            continue
        check(f"Q3 {year} value", row["value"], value)
        check_equal(
            f"Q3 {year} population",
            None if row["population"] is None else int(row["population"]),
            population,
        )

    if failures:
        print(f"\nRESULT: FAIL ({len(failures)} checks failed)")
        return 1
    print("\nRESULT: PASS (all checks)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

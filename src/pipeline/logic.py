"""Pure-Python mirrors of the Gold logic.

These functions exist for one reason: the analytical decisions in the
pipeline (exclude Q05, flag partial years, sample vs population stddev)
can be unit tested locally without a Spark cluster. The Spark versions
in gold_pyspark.py and gold_sql.py implement exactly the same rules.
If a rule changes, change it in both places and update PROCESS.md.
"""

import math
from collections import defaultdict

QUARTER_PERIODS = ("Q01", "Q02", "Q03", "Q04")
ANNUAL_AVERAGE_PERIOD = "Q05"


def is_quarter_period(period):
    """True only for real quarters. Q05 is the BLS annual average."""
    return period in QUARTER_PERIODS


def filter_quarters(rows):
    """Keep only Q01-Q04 rows. Used by Q2 so Q05 never double-counts."""
    return [row for row in rows if is_quarter_period(row["period"])]


def population_stats(populations):
    """Mean, sample stddev and population stddev for a list of numbers.

    Spark stddev() is the SAMPLE stddev (divides by n - 1).
    Spark stddev_pop() divides by n. Q1 returns both, labelled.
    """
    n = len(populations)
    if n == 0:
        raise ValueError("populations must not be empty")
    mean = sum(populations) / n
    squared = [(value - mean) ** 2 for value in populations]
    variance_pop = sum(squared) / n
    variance_sample = sum(squared) / (n - 1) if n > 1 else 0.0
    return {
        "mean": mean,
        "stddev_sample": math.sqrt(variance_sample),
        "stddev_pop": math.sqrt(variance_pop),
        "count": n,
    }


def best_year_per_series(rows):
    """Best year per series: the year with the largest Q01-Q04 sum.

    rows: dicts with series_id, year, period, value.
    Returns one dict per series, sorted by series_id, with:
    best_year, summed_value, quarters_in_year, is_complete_year.
    Ties: the earliest year wins (matching the SQL ROW_NUMBER ordering
    in gold_sql.py, which orders by summed value desc, then year asc).
    Partial years are NOT excluded; they are flagged instead.
    See PROCESS.md Decision Log, entries (a) and (b).
    """
    totals = defaultdict(float)
    quarters = defaultdict(set)
    for row in filter_quarters(rows):
        key = (row["series_id"], row["year"])
        totals[key] += float(row["value"])
        quarters[key].add(row["period"])

    best = {}
    for (series_id, year), total in totals.items():
        current = best.get(series_id)
        if current is None or total > current["summed_value"] or (
            total == current["summed_value"] and year < current["best_year"]
        ):
            count = len(quarters[(series_id, year)])
            best[series_id] = {
                "series_id": series_id,
                "best_year": year,
                "summed_value": total,
                "quarters_in_year": count,
                "is_complete_year": count == 4,
            }
    return [best[series_id] for series_id in sorted(best)]


def join_population(bls_rows, population_by_year):
    """LEFT JOIN BLS rows to population by year.

    Every BLS row is kept. Years with no population (for example 2020,
    2025 and 2026 in the DataUSA response) get population = None.
    See PROCESS.md Decision Log, entry (c).
    """
    joined = []
    for row in bls_rows:
        joined.append({**row, "population": population_by_year.get(row["year"])})
    return joined

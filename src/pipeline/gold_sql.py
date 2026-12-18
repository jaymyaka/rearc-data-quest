"""Gold layer, Spark SQL versions.

Primary version in this file (it creates the Gold table):
- Q2 q2_best_year_per_series           (SQL primary)

Alternative versions in this file (temporary views, for comparison):
- Q1 q1_population_stats_alt_sql
- Q3 q3_series_q01_population_alt_sql

The PySpark counterparts live in gold_pyspark.py. The same SQL also
lives as standalone files under sql/ so a reviewer can read or run it
without opening Python. Each question is implemented in BOTH languages,
as the brief requires. Why each primary was chosen: PROCESS.md (g).

Note on how SQL runs inside a Python SDP file: each function returns
spark.sql(...), which SDP materialises as the dataset. The SQL
references the Silver tables by their pipeline names.

Spark 4.3 API notes: the batch primary is @dp.materialized_view and
the alternatives are @dp.temporary_view. There is no dp.view in
Spark 4.3.
"""

import sys
from pathlib import Path

from pyspark import pipelines as dp

# Pipeline loaders (Databricks and the open-source spark-pipelines
# CLI alike) import each source file on its own; this folder is not
# automatically on sys.path, so add it before importing the shim.
try:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
except NameError:
    pass  # No __file__ in this runtime; a plain import may still work.

from _compat import get_spark  # noqa: E402

spark = get_spark()

# Upstream layer lives in its own schema; read it fully qualified.
CATALOG = spark.conf.get("rearc.catalog", "workspace")


# ---------------------------------------------------------------------------
# Q2 PRIMARY (SQL): for every series, the year with the largest sum of
# value across its quarters, with a human-readable series label.
# ---------------------------------------------------------------------------
@dp.materialized_view(
    comment="Gold Q2: best year per BLS series (largest Q01-Q04 sum), with label.",
    schema=(
        "series_id STRING, "
        "series_label STRING COMMENT 'Human-readable description of the series, "
        "from pr.series series_title', "
        "best_year INT, "
        "summed_value DOUBLE COMMENT 'Sum of value across Q01-Q04 in the best year', "
        "quarters_in_year BIGINT, "
        "is_complete_year BOOLEAN COMMENT 'False when the best year has fewer "
        "than 4 quarters of data'"
    ),
)
def q2_best_year_per_series():
    return spark.sql(
        f"""
        WITH yearly AS (
          SELECT
            series_id,
            year,
            SUM(value) AS summed_value,
            COUNT(DISTINCT period) AS quarters_in_year
          FROM {CATALOG}.silver.bls_observations
          WHERE period IN ('Q01', 'Q02', 'Q03', 'Q04')  -- Q05 is the annual
                                                        -- average: excluded
          GROUP BY series_id, year
        ),
        ranked AS (
          SELECT
            *,
            ROW_NUMBER() OVER (
              PARTITION BY series_id
              ORDER BY summed_value DESC, year ASC  -- earliest year wins ties
            ) AS rank
          FROM yearly
        )
        SELECT
          r.series_id,
          s.series_label,
          r.year AS best_year,
          r.summed_value,
          r.quarters_in_year,
          (r.quarters_in_year = 4) AS is_complete_year
        FROM ranked r
        LEFT JOIN {CATALOG}.silver.bls_series s
          ON s.series_id = r.series_id
        WHERE r.rank = 1
        """
    )


# ---------------------------------------------------------------------------
# Q1 ALTERNATIVE (SQL temporary view). Primary is PySpark in
# gold_pyspark.py.
# ---------------------------------------------------------------------------
@dp.temporary_view(
    comment="Gold Q1 alternative (SQL): population stats 2013-2018. Primary is PySpark."
)
def q1_population_stats_alt_sql():
    return spark.sql(
        f"""
        SELECT
          COUNT(population) AS years_included,
          MIN(year) AS first_year,
          MAX(year) AS last_year,
          AVG(population) AS mean_population,
          STDDEV(population) AS stddev_sample,
          STDDEV_POP(population) AS stddev_pop
        FROM {CATALOG}.silver.population
        WHERE year BETWEEN 2013 AND 2018
        """
    )


# ---------------------------------------------------------------------------
# Q3 ALTERNATIVE (SQL temporary view). Primary is PySpark in
# gold_pyspark.py.
# ---------------------------------------------------------------------------
@dp.temporary_view(
    comment="Gold Q3 alternative (SQL): PRS30006032 Q01 with population. Primary is PySpark."
)
def q3_series_q01_population_alt_sql():
    return spark.sql(
        f"""
        SELECT
          o.series_id,
          o.year,
          o.period,
          o.value,
          p.population
        FROM {CATALOG}.silver.bls_observations o
        LEFT JOIN {CATALOG}.silver.population p
          ON p.year = o.year
        WHERE o.series_id = 'PRS30006032'
          AND o.period = 'Q01'
        ORDER BY o.year
        """
    )

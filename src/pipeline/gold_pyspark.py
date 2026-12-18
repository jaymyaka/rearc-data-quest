"""Gold layer, PySpark DataFrame API versions.

Primary versions in this file (they create the Gold tables):
- Q1 q1_population_stats               (PySpark primary)
- Q3 q3_series_q01_population          (PySpark primary)

Alternative version in this file (a temporary view, for comparison):
- Q2 q2_best_year_per_series_alt_pyspark

The SQL counterparts live in gold_sql.py and in sql/. Each question is
implemented in BOTH languages, as the brief requires. Only the primary
version creates a table with the canonical Gold name, so nothing clashes.
Why each primary was chosen: PROCESS.md Decision Log, entry (g).

Spark 4.3 API notes: batch primaries are @dp.materialized_view, the
alternative is @dp.temporary_view, and pipeline datasets are read with
spark.read.table(...). There is no dp.view or dp.read in Spark 4.3.
"""

import sys
from pathlib import Path

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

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

TARGET_SERIES = "PRS30006032"
TARGET_PERIOD = "Q01"


# ---------------------------------------------------------------------------
# Q1 PRIMARY (PySpark): mean and standard deviation of annual US
# population, 2013-2018 inclusive.
# ---------------------------------------------------------------------------
@dp.materialized_view(
    comment="Gold Q1: population mean and stddev (sample and pop), 2013-2018.",
    schema=(
        "years_included BIGINT, first_year INT, last_year INT, "
        "mean_population DOUBLE COMMENT 'Mean annual US population, 2013-2018', "
        "stddev_sample DOUBLE COMMENT 'Sample standard deviation (Spark STDDEV, n-1)', "
        "stddev_pop DOUBLE COMMENT 'Population standard deviation (Spark STDDEV_POP, n)'"
    ),
)
def q1_population_stats():
    population = spark.read.table(f"{CATALOG}.silver.population").filter(
        F.col("year").between(2013, 2018)
    )
    return population.agg(
        F.count("population").alias("years_included"),
        F.min("year").alias("first_year"),
        F.max("year").alias("last_year"),
        F.mean("population").alias("mean_population"),
        # stddev() in Spark is the SAMPLE stddev (n - 1). Both are
        # returned and labelled, because the brief does not say which
        # one it wants. See PROCESS.md Decision Log, entry (d).
        F.stddev("population").alias("stddev_sample"),
        F.stddev_pop("population").alias("stddev_pop"),
    )


# ---------------------------------------------------------------------------
# Q3 PRIMARY (PySpark): for PRS30006032 and Q01, the value each year,
# joined with that year's population where available.
# ---------------------------------------------------------------------------
@dp.materialized_view(
    comment="Gold Q3: PRS30006032 Q01 value by year, with population (left join).",
    schema=(
        "series_id STRING, year INT, period STRING, "
        "value DOUBLE COMMENT 'BLS value for PRS30006032 in Q01 of this year', "
        "population BIGINT COMMENT 'US population for this year (DataUSA / ACS). "
        "NULL where the API has no value'"
    ),
)
def q3_series_q01_population():
    observations = spark.read.table(f"{CATALOG}.silver.bls_observations").filter(
        (F.col("series_id") == TARGET_SERIES) & (F.col("period") == TARGET_PERIOD)
    )
    population = spark.read.table(f"{CATALOG}.silver.population").select("year", "population")

    # LEFT join on purpose: BLS has rows for years the population API
    # does not cover (2020, 2025, 2026). Those rows stay, population is
    # NULL. See PROCESS.md Decision Log, entry (c).
    return (
        observations.join(population, on="year", how="left")
        .select("series_id", "year", "period", "value", "population")
        .orderBy("year")
    )


# ---------------------------------------------------------------------------
# Q2 ALTERNATIVE (PySpark temporary view): best year per series.
# The primary Q2 is the SQL version in gold_sql.py. This view exists to
# show the same logic in the DataFrame API and to cross-check the SQL.
# ---------------------------------------------------------------------------
@dp.temporary_view(
    comment="Gold Q2 alternative (PySpark): best year per series. Primary is SQL."
)
def q2_best_year_per_series_alt_pyspark():
    quarters_only = spark.read.table(f"{CATALOG}.silver.bls_observations").filter(
        F.col("period").isin("Q01", "Q02", "Q03", "Q04")
    )
    yearly = quarters_only.groupBy("series_id", "year").agg(
        F.sum("value").alias("summed_value"),
        F.countDistinct("period").alias("quarters_in_year"),
    )
    ranked = yearly.withColumn(
        "rank",
        F.row_number().over(
            Window.partitionBy("series_id").orderBy(
                F.desc("summed_value"), F.asc("year")
            )
        ),
    )
    # No .drop("rank") here, and the rename of year to best_year
    # happens in the select below, not with withColumnRenamed: both
    # drop() and withColumnRenamed() trigger an eager DataFrame
    # analysis, and Spark Declarative Pipelines forbids analysis
    # inside a pipeline query function (the datasets it would analyse
    # against are pipeline datasets, not catalog tables yet). The
    # final select simply does not pick rank, and aliases year.
    # Found by the local spark-pipelines run, 2026-12-15.
    best = ranked.filter(F.col("rank") == 1)
    labels = spark.read.table(f"{CATALOG}.silver.bls_series").select("series_id", "series_label")
    return best.join(labels, on="series_id", how="left").select(
        "series_id",
        "series_label",
        F.col("year").alias("best_year"),
        "summed_value",
        "quarters_in_year",
        (F.col("quarters_in_year") == 4).alias("is_complete_year"),
    )

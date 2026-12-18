"""Silver layer: typed, trimmed, deduplicated, quality-checked data.

Rules applied here, and nowhere else:
- Trim the space padding BLS puts around values in its text files.
- Cast year to INT, value to DOUBLE, population to BIGINT.
- Deduplicate observations on (series_id, year, period).
- Flag Q05 rows as annual averages instead of dropping them.
- Enrich series with sector / measure / duration names for Gold labels.

Data quality: the rules below are written as Lakeflow expectations
through the shim in _compat.py. Expectations are a Databricks
extension of Spark Declarative Pipelines; open-source Spark 4.3 does
not have them. On Databricks the decorators below are the real thing.
On open-source Spark they are no-ops, and enforcement is split:
- The one row-dropping rule (value_is_numeric) is ALSO an in-query
  filter in bls_observations (silver), so it holds on both runtimes.
- The warn-only rules change no rows anywhere; off Databricks they
  are checked by the local rehearsal harness (which prints violation
  counts for the same rule names and expressions) and by
  src/validation. Nothing silently depends on Databricks here.
"""

import sys
from pathlib import Path

from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Pipeline loaders (Databricks and the open-source spark-pipelines
# CLI alike) import each source file on its own; this folder is not
# automatically on sys.path, so add it before importing the shim.
try:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
except NameError:
    pass  # No __file__ in this runtime; a plain import may still work.

from _compat import expect_all, expect_or_drop, get_spark  # noqa: E402

spark = get_spark()

# Upstream layer lives in its own schema; read it fully qualified.
CATALOG = spark.conf.get("rearc.catalog", "workspace")

VALID_PERIODS = ("Q01", "Q02", "Q03", "Q04", "Q05")


@dp.materialized_view(comment="Silver: typed BLS observations from pr.data.1.AllData only.")
@expect_all(
    {
        "series_id_present": "series_id IS NOT NULL",
        "year_present": "year IS NOT NULL",
        "period_present": "period IS NOT NULL",
        "period_valid": "period IN ('Q01', 'Q02', 'Q03', 'Q04', 'Q05')",
        "year_plausible": "year BETWEEN 1947 AND 2100",
    }
)
@expect_or_drop("value_is_numeric", "value IS NOT NULL")
def bls_observations():
    # IMPORTANT: filter to AllData BEFORE dedup. Bronze also contains
    # pr.data.0.Current, which repeats recent AllData rows. Reading both
    # would double-count. See PROCESS.md Decision Log, entry (e).
    bronze = spark.read.table(f"{CATALOG}.bronze.bls_observations").filter(
        F.col("_source_file").contains("pr.data.1.AllData")
    )
    typed = bronze.select(
        F.trim("series_id").alias("series_id"),
        F.trim("year").cast("int").alias("year"),
        F.trim("period").alias("period"),
        F.trim("value").cast("double").alias("value"),
        F.trim("footnote_codes").alias("footnote_codes"),
        F.col("_source_file"),
        F.col("_ingested_at"),
    )
    # The value_is_numeric expectation above drops rows whose value did
    # not cast to a number. This filter is the same rule in-query, so
    # open-source Spark (no expectations engine) drops exactly the
    # same rows. Keep the two in step.
    numeric_only = typed.filter(F.col("value").isNotNull())
    return numeric_only.dropDuplicates(["series_id", "year", "period"]).withColumn(
        "is_annual_average", F.col("period") == "Q05"
    )


@dp.materialized_view(comment="Silver: one row per series, with a human-readable label.")
@expect_all({"series_id_present": "series_id IS NOT NULL"})
def bls_series():
    series = spark.read.table(f"{CATALOG}.bronze.bls_series")
    sectors = spark.read.table(f"{CATALOG}.bronze.dim_sector").select("sector_code", "sector_name")
    measures = spark.read.table(f"{CATALOG}.bronze.dim_measure").select("measure_code", "measure_text")
    durations = spark.read.table(f"{CATALOG}.bronze.dim_duration").select(
        "duration_code", "duration_text"
    )

    cleaned = series.select(
        F.trim("series_id").alias("series_id"),
        F.trim("sector_code").alias("sector_code"),
        F.trim("class_code").alias("class_code"),
        F.trim("measure_code").alias("measure_code"),
        F.trim("duration_code").alias("duration_code"),
        F.trim("seasonal").alias("seasonal"),
        F.trim("series_title").alias("series_title"),
        F.trim("begin_year").cast("int").alias("begin_year"),
        F.trim("end_year").cast("int").alias("end_year"),
    ).dropDuplicates(["series_id"])

    return (
        cleaned.join(sectors, on="sector_code", how="left")
        .join(measures, on="measure_code", how="left")
        .join(durations, on="duration_code", how="left")
        # series_title is already a full sentence, for example:
        # "Hours worked for the Manufacturing sector, % Change from
        #  previous quarter". It is the label Gold shows to readers.
        .withColumn("series_label", F.col("series_title"))
    )


@dp.materialized_view(comment="Silver: annual US population by year.")
@expect_all(
    {
        "year_present": "year IS NOT NULL",
        "population_positive": "population > 0",
    }
)
def population():
    bronze = spark.read.table(f"{CATALOG}.bronze.population")
    return (
        bronze.select(
            F.col("year").cast("int").alias("year"),
            F.trim("nation").alias("nation"),
            F.col("population").cast("bigint").alias("population"),
        )
        .filter(F.col("nation") == "United States")
        .dropDuplicates(["year"])
    )

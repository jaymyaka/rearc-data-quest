"""Bronze layer: faithful copies of the landed files, as strings.

Bronze does no cleaning and no typing beyond keeping the file's columns.
Every row carries _source_file and _ingested_at so any Silver or Gold
value can be traced back to the exact landed file it came from.

Spark Declarative Pipelines API (Apache Spark 4.3):
- Batch datasets are @dp.materialized_view. (@dp.table is for
  streaming tables built from streaming reads; Bronze here is batch.)
- This file uses no expectations, so it needs no compatibility shim.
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

from _compat import get_spark  # noqa: E402

spark = get_spark()

# Set by the pipeline configuration in databricks.yml, for example:
#   configuration: { rearc.landing_path: /Volumes/workspace/raw/landing }
LANDING = spark.conf.get("rearc.landing_path", "/Volumes/workspace/raw/landing")

BLS_DATA_SCHEMA = "series_id STRING, year STRING, period STRING, value STRING, footnote_codes STRING"
SERIES_SCHEMA = (
    "series_id STRING, sector_code STRING, class_code STRING, measure_code STRING, "
    "duration_code STRING, seasonal STRING, base_year STRING, footnote_codes STRING, "
    "series_title STRING, begin_year STRING, begin_period STRING, "
    "end_year STRING, end_period STRING"
)


def _read_tsv(path, schema):
    """Read one tab-separated BLS file with a header, all values as strings."""
    return (
        spark.read.option("header", "true")
        .option("sep", "\t")
        .schema(schema)
        .csv(path)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


@dp.materialized_view(comment="Bronze: every BLS observation file landed in the Volume, as-is.")
def bronze_bls_observations():
    # Both data files are landed here on purpose:
    # pr.data.0.Current (recent periods) and pr.data.1.AllData (full history).
    # Silver reads AllData only, so Current rows are never double-counted.
    # See PROCESS.md Decision Log, entry (e).
    return _read_tsv(f"{LANDING}/bls/pr.data.*", BLS_DATA_SCHEMA)


@dp.materialized_view(comment="Bronze: pr.series, the series catalogue with human-readable titles.")
def bronze_bls_series():
    return _read_tsv(f"{LANDING}/bls/pr.series", SERIES_SCHEMA)


@dp.materialized_view(comment="Bronze: pr.sector dimension (3000 = Manufacturing, and so on).")
def bronze_dim_sector():
    schema = "sector_code STRING, sector_name STRING, display_level STRING, selectable STRING, sort_sequence STRING"
    return _read_tsv(f"{LANDING}/bls/pr.sector", schema)


@dp.materialized_view(comment="Bronze: pr.measure dimension (03 = Hours worked, and so on).")
def bronze_dim_measure():
    schema = "measure_code STRING, measure_text STRING, display_level STRING, selectable STRING, sort_sequence STRING"
    return _read_tsv(f"{LANDING}/bls/pr.measure", schema)


@dp.materialized_view(comment="Bronze: pr.duration dimension (3 = Index (2017=100), and so on).")
def bronze_dim_duration():
    schema = "duration_code STRING, duration_text STRING, display_level STRING, selectable STRING, sort_sequence STRING"
    return _read_tsv(f"{LANDING}/bls/pr.duration", schema)


@dp.materialized_view(comment="Bronze: full DataUSA population API response, data array only.")
def bronze_population():
    # The landed file is the complete API JSON (annotations, page, columns,
    # data). Bronze exposes the data array as rows; the raw file stays in
    # the Volume untouched for audit.
    raw = spark.read.option("multiline", "true").json(f"{LANDING}/population/population.json")
    return (
        raw.select(F.explode("data").alias("record"))
        .select(
            F.col("record.`Nation ID`").alias("nation_id"),
            F.col("record.Nation").alias("nation"),
            F.col("record.Year").cast("string").alias("year"),
            # Population arrives as a JSON double (316128839.0). Casting
            # that straight to string gives scientific notation
            # ("3.16128839E8"), which then fails the Silver cast to
            # BIGINT. Go through BIGINT first so the Bronze string is the
            # plain integer. Found by the local Spark rehearsal,
            # 2026-12-15: see PROCESS.md Run log.
            F.col("record.Population").cast("bigint").cast("string").alias("population"),
        )
        .withColumn("_source_file", F.lit("population/population.json"))
        .withColumn("_ingested_at", F.current_timestamp())
    )

# Rearc Data Quest: BLS Productivity and US Population on Databricks

A small, production-shaped data pipeline a client team can run and
maintain after handover. It pulls the full BLS Major Sector
Productivity (PR) time-series folder and the DataUSA US population API
into a Databricks Volume, models them as Bronze, Silver and Gold Delta
tables in a Spark Declarative Pipeline, and answers three questions:

1. Mean and standard deviation of annual US population, 2013-2018.
2. Best year per BLS series (largest sum of value across its quarters),
   with a human-readable label for every series.
3. For series PRS30006032, period Q01: the value each year, joined with
   that year's population where available.

The thinking, decisions and trade-offs are in [PROCESS.md](PROCESS.md).
Read that alongside this file: the code is only half the submission.

## Architecture

```mermaid
flowchart LR
    BLS["BLS download server<br/>pub/time.series/pr/ (12 files)"] -->|HTTPS, User-Agent<br/>with contact info| ING
    API["DataUSA population API<br/>full JSON response"] -->|HTTPS| ING
    ING["Ingestion job<br/>src/ingestion/ingest.py<br/>dynamic listing, manifest,<br/>SHA-256 skip-unchanged"] --> VOL
    VOL[("Unity Catalog Volume<br/>raw/landing: bls/ + population/")] --> BRONZE
    subgraph SDP["Spark Declarative Pipelines - one per layer, schema per layer"]
        BRONZE["Bronze<br/>faithful strings,<br/>_source_file, _ingested_at"] --> SILVER
        SILVER["Silver<br/>typed, trimmed, deduped,<br/>expectations, series labels"] --> GOLD
        GOLD["Gold<br/>q1_population_stats<br/>q2_best_year_per_series<br/>q3_series_q01_population"]
    end
    GOLD --> VAL["Validation<br/>validate_gold.py<br/>vs locally computed answers"]
    GOLD --> DASH["Genie space (bonus)<br/>docs/bonus_genie.md"]
    GOLD --> ANALYST["Read-only analysts<br/>SELECT on Gold only"]
```

Design points a reviewer should notice:

- No hardcoded BLS filenames. Ingestion parses the source directory
  listing on every run and uses a manifest (SHA-256, Last-Modified,
  size) so re-runs skip unchanged files and pick up added ones.
- Both BLS data files are landed, but Silver is built from
  pr.data.1.AllData only, because pr.data.0.Current repeats recent
  AllData rows and would double-count. See PROCESS.md, Decision (e).
- Q05 is not a quarter. It is the BLS annual average. It stays in
  Silver, flagged, and is excluded from the Q2 sums. Decision (a).
- Every Gold question is implemented twice, once in Spark SQL and
  once in the PySpark DataFrame API. The primary version creates the
  Gold table; the other is a named temporary view and a standalone
  file in sql/.

## Versions

The pipeline code is written against one exact Spark API surface:

| Component | Version | Notes |
|---|---|---|
| Apache Spark | 4.3.0 | Pinned as `pyspark==4.3.0` in pyproject.toml. Batch datasets are `@dp.materialized_view`, alternatives are `@dp.temporary_view`, reads are `spark.read.table(...)`. |
| Scala | 2.13 | The Scala Spark 4.3 is built on. |
| Java | 17 or 21 | Required by Spark 4.3. Java 25 does NOT work; on macOS use Homebrew `openjdk@21`. |
| Python | 3.10 to 3.13 | pyspark 4.3.0 fails to import on Python 3.9. Locally validated on 3.12 (VM) and 3.13 (Mac). |
| Databricks | Serverless | The bundle pins no cluster runtime: Databricks serverless runs its own managed Spark runtime. The same `pyspark.pipelines` module there also provides the Lakeflow expectations (see `src/pipeline/_compat.py`). |
| pandas (local only) | >=2.2, <3.0 | Capped in the `spark` extra in pyproject.toml: PySpark 4.3 warns it does not yet fully support pandas >= 3.0 and recommends pandas < 3.0. |
| pydantic + pydantic-settings | >=2.9 / >=2.6 | Ingestion only: validated configuration (REARC_* env) and data contracts for the Volume manifest and the population API response, in src/ingestion/ingest.py. Declared as job dependencies in databricks.yml (pydantic-settings is not preinstalled on serverless). |
| CI actions | checkout v7, setup-python v7, databricks/setup-cli v1.31.0 | Current Node 24 majors; setup-cli is pinned to a release tag, not `@main`. See PROCESS.md for the 2026-12-15 deprecation audit. |

One API fact worth knowing: data-quality expectations
(`dp.expect`, `dp.expect_or_drop`, `dp.expect_all`) are a Databricks
Lakeflow extension, not part of open-source Spark Declarative
Pipelines. `src/pipeline/_compat.py` is a small shim that uses the
real decorators on Databricks and is a no-op on open-source Spark,
where the row-dropping rule is enforced by an in-query filter instead.
The pipeline itself runs end to end on open-source Spark 4.3.0 with
the `spark-pipelines` CLI; see PROCESS.md for the run record.

## Prerequisites

- A Databricks workspace. Developed against Databricks Free Edition
  (serverless compute, Unity Catalog, Volumes all included).
- Databricks CLI v0.200 or later, authenticated to the workspace:
  `databricks auth login`
- One-time workspace setup (Catalog Explorer or a notebook):

```sql
CREATE SCHEMA IF NOT EXISTS workspace.raw;
CREATE VOLUME IF NOT EXISTS workspace.raw.landing;
CREATE SCHEMA IF NOT EXISTS workspace.bronze;
CREATE SCHEMA IF NOT EXISTS workspace.silver;
CREATE SCHEMA IF NOT EXISTS workspace.gold;
```

If you created a dedicated catalog, pass it at deploy time instead of
using the default `workspace` catalog (see below).

## Deploy and run

```bash
# 1. Validate the bundle locally against the workspace
databricks bundle validate -t dev

# 2. Deploy (dev target is the default)
databricks bundle deploy -t dev
# Dedicated catalog instead of the Free Edition default:
# databricks bundle deploy -t dev --var="catalog=rearc_quest"

# 3. Run ingestion, then the three layer pipelines, as one job
databricks bundle run -t dev rearc_quest_all

# 4. (Optional, in a notebook) grants, comments and tags for Gold
# Run sql/grants_and_metadata.sql as a catalog admin.
```

Each layer pipeline can also be refreshed on its own from the
workspace UI (Pipelines: rearc-quest-bronze / -silver / -gold)
after the first deploy.

Production target: `databricks bundle deploy -t prod`. It deploys
the same code to the dedicated catalog variable, with the target
mode set to production. See the CI section below for how prod is
gated.

## Validate the answers

Expected answers were computed locally from the raw sources, without
Spark, before the pipeline was written (see PROCESS.md). After a run,
check Gold against them from a Databricks notebook:

```bash
# In the workspace, run src/validation/validate_gold.py
# It prints PASS / FAIL per question and per spot check.
```

Expected headline results:

| Question | Expected |
|---|---|
| Q1 | mean 322,069,808; sample stddev 4,158,441.04; population stddev 3,796,119.94; 6 years |
| Q2 | 283 series; PRS30006032 best year 1994 (14.6); PRS32006212 best year 1987 (18.7, only 3 quarters, flagged incomplete) |
| Q3 | 39 rows, 1988-2026; 2013 value 0.5 with population 316,128,839; 2020 value -7.0 with population NULL |

Local unit tests for the pure decision logic (no Spark needed):

```bash
pip install pytest ruff requests
python -m pytest tests/ -q
ruff check src tests
```

Full local rehearsal (Spark Bronze/Silver/Gold, both implementations,
then validation against the expected answers above), one command:

```bash
./scripts/run_local.sh            # add --ingest to re-run ingestion first
```

It auto-detects the Python and Spark setup (Homebrew Spark + Java 21 on
macOS, or a project venv elsewhere), so there are no environment
variables to set by hand. Outputs land in `local_run/output/`.

## CI/CD

`.github/workflows/ci.yml` runs lint and unit tests on every pull
request. A bundle validate job runs when Databricks secrets are
configured, and skips cleanly on forks without them. Deploys to the
prod target are gated behind the GitHub `prod` environment approval
and only run from `main`. Details and the production hardening list
are in PROCESS.md under Trade-offs.

## Repo map

```
databricks.yml                  Asset Bundle: variables, targets, jobs, pipeline
PROCESS.md                      Architecture, decision log, trade-offs, AI usage
src/ingestion/ingest.py         BLS listing + manifest ingestion, population API
src/pipeline/_compat.py         Expectations shim: real Lakeflow decorators on Databricks, no-op on open-source Spark
src/pipeline/bronze.py          Bronze tables (faithful, provenance columns)
src/pipeline/silver.py          Silver tables (typed, deduped, expectations)
src/pipeline/gold_pyspark.py    Gold: Q1 and Q3 primary (PySpark), Q2 alternative temporary view
src/pipeline/gold_sql.py        Gold: Q2 primary (SQL), Q1 and Q3 alternative temporary views
src/pipeline/logic.py           Pure-Python mirrors of the Gold rules, for local tests
src/validation/validate_gold.py Gold vs expected answers, PASS/FAIL per question
src/validation/expected_answers.py  Locally computed expected values and spot checks
sql/                            Standalone SQL for Q1, Q2, Q3 + grants/metadata
tests/                          Local pytest suite (listing parser + Gold logic)
docs/bonus_genie.md             Genie space bonus: what was built and how it was verified
docs/screenshots/               Screenshot checklist for the submission
.github/workflows/ci.yml        Lint, test, bundle validate, gated prod deploy
```

## Data sources

- BLS Major Sector Productivity and Costs (PR):
  https://download.bls.gov/pub/time.series/pr/
  Access follows the BLS data access policy: automated requests carry
  a User-Agent with contact information, which is set from the
  `contact_email` bundle variable in the ingestion job.
- DataUSA population API (ACS 1-year estimates, Census Bureau):
  https://datausa.io/about/api/ - the full JSON response is landed,
  not just the data array, so source annotations are kept.

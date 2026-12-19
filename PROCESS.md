# PROCESS.md - Rearc Data Quest

This is a live process log, written as the work happened, not
reconstructed at the end. Where the brief was ambiguous, I made the
call I would make on a real client engagement and logged it.

Status (2026-12-18): deployed to my Databricks Free Edition
workspace, full chain run (ingestion, three layer pipelines), live
Gold validated against answers I computed by hand before writing
any pipeline code - all three questions match. Remaining before
submission: the screenshot set in docs/screenshots/.

---

## 1. Architecture

Sources, read before designing:

- BLS folder https://download.bls.gov/pub/time.series/pr/ - 12
  files. pr.txt is the data dictionary; pr.period defines Q01-Q04
  as quarters and Q05 as the annual average; pr.series carries a
  human-readable series_title per series.
- DataUSA population API (ACS total population, Nation x Year):
  2013-2024, with 2020 missing from the source itself.

Ingestion (src/ingestion/ingest.py, a serverless notebook job):

- Parses the BLS directory listing dynamically - no hardcoded file
  names - and lands every file raw in the Unity Catalog Volume
  workspace.raw.landing (bls/ and population/).
- BLS blocks robots without contact info, so requests carry a
  User-Agent with my contact email, per BLS policy.
- Idempotent by manifest: each landed file is recorded in
  _manifest.json with SHA-256, size and Last-Modified; a re-run
  skips unchanged files (verified: second run downloaded 0 of 13).
  Files removed at source are logged, never deleted from the Volume.

Pipeline (Spark Declarative Pipelines, Spark 4.3.0 API):

- One pipeline per layer, one schema per layer, table names carry
  no layer prefix - the schema is the layer:
  - workspace.bronze: bls_observations (both pr.data files),
    bls_series, dim_sector, dim_measure, dim_duration, population.
    Faithful strings, plus _source_file and _ingested_at.
  - workspace.silver: bls_observations (typed, trimmed, deduped,
    Q05 flagged is_annual_average), bls_series (with dimension
    names and series_label), population. Data-quality expectations
    on every Silver table (see Run log for live metrics).
  - workspace.gold: exactly three tables - q1_population_stats,
    q2_best_year_per_series, q3_series_q01_population.
- Cross-layer reads are fully qualified; the catalog is pipeline
  configuration (rearc.catalog), so the same code runs locally
  against spark_catalog and in the workspace unchanged.
- Every question is implemented in both Spark SQL and PySpark. The
  primary creates the Gold table; the alternative is a temporary
  view plus a standalone file under sql/. Primaries: Q1 PySpark
  (one aggregation, both stddev flavours are one line each), Q2 SQL
  (the window-function ranking states the rule clearest), Q3
  PySpark (the left join type is explicit at the call site).

Deployability: everything is a Databricks Asset Bundle
(databricks.yml) - dev target (Free Edition, serverless) and prod
target (dedicated catalog). Jobs: ingestion alone, and
rearc-quest-all chaining ingest -> bronze -> silver -> gold.
GitHub Actions lints and unit tests every PR. A client team needs
the repo, a workspace, the Databricks CLI and the README.

Validation, done before the pipeline existed: I computed the
expected answers from the raw sources with a plain script -
Q1 mean 322,069,808 (sample stddev 4,158,441.04, population
stddev 3,796,119.94), Q2 best years for all 283 series, the full
39-row Q3. src/validation/validate_gold.py checks live Gold
against those numbers (tolerance 0.01), so the pipeline is verified
against an independent computation, not against itself.

---

## 2. Decision Log

(a) Q05 excluded from Q2 sums. pr.period defines Q05 as the annual
average; summing it with Q01-Q04 double-counts the year. Q05 rows
stay in Silver, flagged, and are excluded only in the Q2 rule.

(b) Partial years compete in Q2, and are flagged. The brief says
"best year" with no completeness rule, so every series-year with at
least one Q01-Q04 observation is eligible. Gold carries
quarters_in_year and is_complete_year so a reader who disagrees
can filter instead of re-running. Ties: earliest year wins.

(c) Q3 is a LEFT JOIN. "Where available" means BLS rows stay when
population does not exist; 2020 keeps its value (-7.0) with NULL
population. An inner join would delete exactly the interesting rows.

(d) Q1 returns both standard deviations, labelled (stddev_sample,
stddev_pop). The brief does not say which one it wants; shipping
only one would be a coin flip.

(e) Silver is built from pr.data.1.AllData only.
pr.data.0.Current is a subset of AllData; reading both would
double-count. Both files are landed in Bronze; Silver filters to
AllData before dedup.

(f) Idempotent ingestion via dynamic listing plus manifest
(above). The alternative, a hardcoded file list, breaks the first
time BLS adds a file.

(g) Primary language per question: see Architecture.

(h) Bonus scope: Unity Catalog grants and table metadata first
(sql/grants_and_metadata.sql), then the Genie space (journey in
the Run log). A read-only analyst who can consume Gold safely is
the highest-value handover item.

(i) Spark 4.3.0 API alignment. The scaffold started in legacy DLT
idioms (dp.table for batch, dp.view, expectations={...}) that do
not exist in Spark 4.3. Rewritten to the real API:
@dp.materialized_view for batch primaries, @dp.temporary_view for
alternatives, spark.read.table for reads. Expectations are a
Databricks Lakeflow extension, so they go through a shim
(src/pipeline/_compat.py): real decorators on Databricks, no-ops
on open-source Spark, with the one row-dropping rule
(value_is_numeric) also enforced in-query so row behaviour is
identical on both runtimes. pyspark is pinned ==4.3.0.

(j) Production medallion layout (2026-12-18). The first deployment
put all 12 tables in the gold schema with bronze_/silver_/gold_
prefixes, because one pipeline has one target schema. That reads
poorly in a catalog and is not a production shape, so I split it
into three pipelines and three schemas and dropped the prefixes
(see Architecture). Cost: three pipeline definitions and a full
refresh to migrate. The combined job chaining the layers makes
layer-level reruns and per-schema grants natural.

(k) pydantic where it earns its place; dbt and Great Expectations
considered and not adopted (2026-12-18). Ingestion now validates its
configuration with pydantic-settings (REARC_* environment, URLs and
contact email checked at startup) and its two external artifacts
with pydantic contracts: the Volume manifest (SHA-256 format, sizes,
per-file entries) and the population API response (non-empty data,
plausible years, positive populations). Bad config or a changed API
shape now fails at the boundary with a named error. Six new unit
tests pin the contracts (23 total). One deployment fact: serverless
preinstalls pydantic but not pydantic-settings, so both are declared
as job dependencies in the bundle. Great Expectations would
duplicate what the pipeline already does - Lakeflow expectations
guard Silver with live pass/fail metrics, and validate_gold.py
checks Gold against hand-computed answers - so a second DQ
framework adds weight, not coverage. dbt would mean modelling Gold
twice (the brief asks for a Spark Declarative Pipeline with
expectations); two engines producing the same tables is a
maintenance liability, not added value. If this were a SQL-first
warehouse team I would pick dbt for Gold and say so; here SDP is
the right tool and the honest answer is one engine, done well.

---

## 3. Trade-offs

What production would add, briefly:

- Schema drift: Bronze pins explicit schemas so a renamed column
  fails loudly. Production adds a header diff against the manifest
  in ingestion, alerting before the pipeline runs.
- Volume: at real scale, Bronze ingestion becomes Auto Loader /
  streaming tables, observations partitioned by year.
- Access control: per-schema grants (analysts read gold only).
  The grants SQL is in the repo but cannot be applied on this Free
  Edition workspace - Unity Catalog grants need an account-level
  group and a personal workspace has none (verified live:
  PRINCIPAL_DOES_NOT_EXIST). Documented, not papered over.
- Monitoring: expectations alerting with a quarantine table
  instead of drop, a freshness check on the newest BLS year, and
  validate_gold.py wired into the job as a post-pipeline gate.
- CI/CD: a dedicated service principal with least-privilege
  permissions instead of a personal token.

---

## 4. AI usage

Rearc encourages AI use and asks for it to be documented honestly.

- I used an AI assistant (Muse, via my Muse agent) to draft the
  repository scaffold: ingestion structure, pipeline file layout,
  bundle YAML, CI workflow, and first drafts of the SQL and PySpark.
- I used it to draft the structure of this PROCESS.md and the
  README from my own notes and decisions.
- What AI did not do: the analytical decisions. The Q05 exclusion,
  the Current vs AllData double-count, the partial-year flag, the
  Q3 left join and the stddev call were found by reading the BLS
  documentation files and the actual data, and are logged above.
- How I validated the output: the expected answers were computed
  locally from the raw sources, independently of any generated
  code, before the pipeline was written. Generated logic was
  checked against those numbers in unit tests locally, in a real
  open-source spark-pipelines run, and finally against the live
  Gold tables. Where generated code and the data disagreed, the
  data won and the code was fixed (two cases in the Run log).

---

## 5. Approach and retrospective

Answers first, code second. Computing the expected results by hand
cost about an hour and paid for itself every day after: every later
disagreement between two runs was a code question, not a "which
number is even right" question.

The documentation files are part of the data. Both wrong-answer
traps in this quest (Q05, Current vs AllData) pass every schema
check; they only show up if you read pr.txt and compare the files
before modelling. Where the brief and the data disagree, the data
dictionary wins and the disagreement gets written down.

Where the brief is ambiguous, ship the ambiguity, labelled. Both
stddevs in Q1; partial years eligible in Q2 with the completeness
flag as a column; a left join in Q3 so 2020 stays visible. In each
case I followed the brief literally and exposed the judgement call
as data instead of burying it in code.

A green checkmark is evidence about exit codes, not about work
done. The most instructive failure of the project was an ingestion
job that "succeeded" in 11 seconds having run nothing (the bundle
had converted the whole notebook into one markdown cell). After
that, every run was verified by its outputs - Volume contents,
table counts, Gold values - never by status alone.

What I would do differently: define the Gold column comments in
the pipeline from the start (materialized views cannot take them
via ALTER TABLE afterwards), write the notebook cell separators
into the ingestion file on day one, and go straight to the
three-pipeline layout instead of migrating to it on day four.
What I would not change: computing the answers first.

---

## 6. Run log

- 2026-12-14: Read the quest, pr.txt and the API response. Local
  ingestion run twice - second run downloaded 0 files (idempotency
  proven). Expected answers computed and saved.
- 2026-12-15: Local Spark rehearsal: Bronze 138,729 observation
  rows / 337 series -> Silver 92,449 rows, 0 expectation
  violations; SQL vs PySpark outputs match on all three questions;
  pytest 17 passed; ruff clean. Two defects found and fixed: the
  BLS listing parser missed the live site's uppercase HREF format
  (parsed zero files), and a JSON double-to-string cast produced
  scientific notation that failed the Silver BIGINT cast - fixed by
  casting through BIGINT.
- 2026-12-15: Real open-source spark-pipelines run on my Mac:
  dry-run completed, full run 13 flows completed, 0 failed; Gold
  read back matches the expected answers. (The same run inside the
  VM sandbox fails on its proxy corrupting Spark Connect RPC -
  environment, not code.)
- 2026-12-15: Deprecation audit against Spark 4.3.0 (Decision i):
  legacy idioms removed, versions pinned (pyspark==4.3.0, Java
  17/21, pandas <3 - PySpark 4.3 warns pandas 3 is unsupported).
- 2026-12-16: Deployed to the Free Edition workspace
  (dbc-23ee5bc9-bf5e.cloud.databricks.com, account
  jayapal.myaka99@gmail.com) via the Databricks CLI and Asset
  Bundles from my Mac. Bundle validate: OK, zero warnings.
  Three deployment defects found and fixed: pipeline library glob
  needed ** instead of *; notebook markdown needs %md plus a
  COMMAND separator or the whole file becomes one markdown cell
  and the job succeeds having run nothing; the pipeline
  development flag is deprecated in favour of target modes.
- 2026-12-16: Live run: all 12 BLS files plus population.json in
  the Volume, sizes matching local byte-for-byte. Pipeline
  completed; live Gold validation ALL MATCH (Q1 row exact; Q2 283
  series, spots PRS30006032 1994/14.6/4q/complete and PRS32006212
  1987/18.7/3q/partial; Q3 39 rows, 28 NULL-population, 2020 value
  -7.0 with NULL population). Expectation metrics from the pipeline
  event log: silver observations 92,449 passed / 0 failed on all
  six rules, 0 dropped; silver population 11/0; silver series
  337/0. Table comments and tags applied to the Gold tables;
  column comments live via the MV schema definitions.
- 2026-12-16: Grants limitation verified: a workspace-local group
  cannot receive Unity Catalog grants (PRINCIPAL_DOES_NOT_EXIST);
  the grants SQL stays in the repo, documented under Trade-offs.
- 2026-12-18: Medallion refactor (Decision j) deployed: bundle
  redeployed as three pipelines, chained job rearc-quest-all ran
  SUCCESS (ingest 1m19s, bronze 25s, silver 28s, gold 34s). Live
  validation passed on the new layout (same counts and answers).
  One lesson: PRS30006032's summed_value is stored as
  14.599999999999998 - float summation order differs between runs,
  so comparisons need a tolerance; validate_gold.py uses 0.01.
  The 12 old prefixed tables were dropped; workspace.gold now
  holds exactly the three answer tables.
- 2026-12-18: AI bonus built: an AI/BI Genie space over the Gold
  tables (plus silver.population and silver.bls_series), with
  instructions encoding the judgement calls above and four sample
  questions. Test question answered correctly from live Gold with
  both stddev flavours. Definition saved as docs/genie_space.json;
  details in docs/bonus_genie.md.
- 2026-12-18: Docs trimmed to the essentials at review (this
  revision); earlier long-form run notes are in git history.
- 2026-12-18: pydantic + pydantic-settings adopted in ingestion
  (Decision k): settings validated from REARC_* env, manifest and
  population API parsed through pydantic contracts, 6 new tests
  (23 passed), local ingest re-run clean (all files skipped,
  idempotency intact), bundle redeployed with both packages as job
  dependencies, workspace ingest job SUCCESS against the live
  Volume manifest.
- 2026-12-18 (prod): I deployed the prod target (production mode,
  dedicated rearc_quest catalog) and ran the full job end to end:
  ingest, bronze, silver, gold, all SUCCESS in about 3 minutes.
  I validated the prod Gold tables against the answers I computed
  from the raw sources before writing pipeline code: Q1 exact,
  Q2 283 series with both spot checks matching, Q3 39 rows with
  28 NULL-population years. I also created the Genie space against
  the prod tables. The screenshots in docs/screenshots/ are from
  this prod run. One fix along the way: production mode needs an
  explicit workspace.root_path in the bundle, which I added.

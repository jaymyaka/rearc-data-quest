# PROCESS.md - Rearc Data Quest

This is a live process log, not a document written at the end from
memory. Entries are added as the work happens, in the order it
happens, including the decisions and the reasons for them. Where the
brief was ambiguous, I made the call I would make on a real client
engagement and logged it in the Decision Log below.

Status at last update (2026-12-18): I have deployed this to my
Databricks Free Edition workspace, run the full chain (ingestion,
three layer pipelines), and validated the live Gold tables against
the answers I computed by hand before writing any pipeline code -
all three questions match. The layout is the production medallion
shape: one pipeline per layer, one schema per layer, no layer
prefixes on table names (Decision Log j). What remains before I
submit is only the screenshot set for docs/screenshots/.

---

## 1. Architecture

### Sources, read properly first

Before writing any pipeline code I read the provider material instead
of assuming the files were self-explanatory:

- The BLS folder listing at download.bls.gov/pub/time.series/pr/
  (12 files, not one data file), and pr.txt inside it, which is the
  survey definition and data dictionary for the PR survey.
- pr.series, which defines every series and already carries a
  human-readable series_title per series.
- pr.period, which shows Q01-Q04 are quarters and Q05 is the annual
  average. That one row drives Decision (a) below.
- The DataUSA API docs, and the actual API response, which showed the
  response has no population row for 2020 (and none yet for 2025 or
  2026 in BLS terms). That drives Decision (c).

### Ingestion (Step 1)

A single Python job (src/ingestion/ingest.py):

1. Fetches the BLS directory listing and parses the file names out of
   it on every run. No filename is hardcoded anywhere, so a file BLS
   adds next quarter is picked up automatically.
2. Sends a User-Agent header carrying contact information
   ("Rearc Data Quest - Jayapal Myaka (jayapal.myaka02@gmail.com)",
   built from the contact_email bundle variable). This is exactly
   what the BLS data access policy asks for: BLS reserves the right
   to block robots with no contact information, and the 403 goes away
   when the header is present. Treating it as a policy to comply with,
   rather than a block to evade, is the point.
3. Keeps a manifest (_manifest.json) in the Volume with SHA-256,
   Last-Modified and size per file. A cheap HEAD check plus the hash
   means unchanged files are never re-downloaded or reprocessed.
   Changed and added files are downloaded; files that disappear at
   the source are logged, not silently deleted locally.
4. Saves the population API response as the full JSON document
   (annotations, pagination, columns and data), not just the data
   array, so provenance survives.

Retries use exponential backoff on 429 and 5xx responses.

### Bronze / Silver / Gold (Step 2)

One Spark Declarative Pipeline (Lakeflow SDP), three layers:

- Bronze: faithful copies of the landed files. All values stay
  strings, exactly as in the source files, plus two provenance
  columns on every row: _source_file and _ingested_at. If a Silver
  or Gold number is ever questioned, Bronze is how you trace it back
  to the exact file it came from.
- Silver: the one place cleaning happens. Trim the space padding BLS
  pads its fields with, cast year to INT, value to DOUBLE, population
  to BIGINT, deduplicate observations on (series_id, year, period),
  flag Q05 rows with is_annual_average instead of dropping them, and
  enrich each series with its sector, measure and duration names.
  Expectations on the Silver tables enforce the basics on the way in:
  non-null series_id, year and period, period in the valid set, year
  in a plausible range, population greater than zero. A non-numeric
  value drops the row (expect_or_drop) rather than failing the whole
  pipeline for one bad line in a federal text file.
- Gold: exactly three tables, one per question, named
  q1_population_stats, q2_best_year_per_series and
  q3_series_q01_population. Nothing else is promoted to Gold.

Layer schemas and naming: one pipeline per layer, each targeting
its own schema - workspace.bronze, workspace.silver,
workspace.gold - and table names carry no layer prefix, because the
schema is the layer (bronze.bls_observations, silver.population,
gold.q2_best_year_per_series). Cross-layer reads are fully
qualified. This replaced the first deployment's single pipeline
writing name-prefixed tables into the gold schema; see Decision
Log (j). The naming convention in full: catalog per environment,
schema per medallion layer, tables in snake_case named for their
content, pipelines and jobs named rearc-quest-<layer>.

### SQL vs PySpark, per question

The brief asks for every question in both languages. The primary
version creates the Gold table; the alternative is a clearly named
view plus a standalone file under sql/, so a reviewer can compare the
two implementations side by side and they can cross-check each other
in validation. Primaries were chosen per question, not by habit:

- Q1 primary PySpark: a single aggregation over six rows; the
  DataFrame agg reads clearly and makes returning both stddev
  flavours one line each.
- Q2 primary SQL: the ranking is naturally a window function, and the
  SQL version (ROW_NUMBER over the yearly sums) is the clearest
  statement of the rule, including the tie-break.
- Q3 primary PySpark: a filtered left join; in the DataFrame API the
  join type is explicit at the call site, which is the whole point of
  this question.

### Deployability (Step 3)

Everything deploys as a Databricks Asset Bundle (databricks.yml):
variables for catalog, schemas, volume and contact email, a dev
target (default, Free Edition friendly, serverless everywhere) and a
prod target (dedicated catalog, pipeline development mode off). Jobs:
ingestion on its own, pipeline refresh on its own, and one combined
job that runs ingestion then the pipeline, which is what a scheduler
would call. GitHub Actions lints and unit tests every PR, validates
the bundle when workspace secrets exist, and deploys to prod only
from main behind a manual environment approval. A client team taking
this over needs: the repo, a workspace, the Databricks CLI, and the
README. Nothing depends on my laptop or my notebook history.

### Validation, done before the pipeline existed

I computed the expected answers locally from the raw BLS AllData file
and the population API with a plain script, before writing the
pipeline: Q1 mean 322,069,808 (sample stddev 4,158,441.04, population
stddev 3,796,119.94), Q2 best years for all 283 series, and the full
39-row Q3 series. src/validation/validate_gold.py checks the live
Gold tables against those numbers and prints PASS or FAIL per check,
so the pipeline is verified against an independent computation, not
against itself.

---

## 2. Decision Log

Dated entries. Each one is a place the brief was ambiguous or the
data was surprising, the call I made, and why.

### 2026-12-14 - Reading the sources before designing

Decided to design from pr.txt, pr.series and pr.period rather than
from the data file alone. Two of the decisions below (Q05, series
labels) come directly from those files and are invisible if you only
look at pr.data.1.AllData.

### 2026-12-14 - (a) Q05 is excluded from the Q2 sums

pr.period defines Q05 as "AN AV - Annual Average". It is not a fifth
quarter. Summing it with Q01-Q04 would count the year twice and
corrupt every best-year result. Call: Q05 rows stay in Silver with
is_annual_average = true (they are legitimate data for other uses),
and Q2 aggregates Q01-Q04 only, in both the SQL and PySpark versions.

### 2026-12-14 - (b) Partial years compete in Q2, and are flagged

The brief defines best year as the largest sum across the year's
quarters, with no completeness requirement. Some series start or end
mid-year, and a partial year can win: PRS32006212 (Real sectoral
output, Nondurable manufacturing, % change from previous quarter)
has its best year in 1987 with only 3 quarters, summing to 18.7.
Call: follow the brief literally (no completeness filter), but Gold
carries quarters_in_year and is_complete_year on every row, so a
reader can see at a glance which best years rest on partial data.
Silently filtering partial years out would change answers the brief
did not ask to change; silently hiding the fact would be worse.

Explicit eligibility statement (added 2026-12-16 for the submission):
for Q2, EVERY series-year with at least one Q01-Q04 observation is
eligible to be that series' best year, including partial years with
fewer than 4 quarters. There is no minimum-quarters threshold in
either implementation. Eligibility and completeness are kept as
separate facts: quarters_in_year records how many quarters fed the
sum and is_complete_year marks whether all four were present, so a
reviewer who prefers complete years only can filter on
is_complete_year = true without re-running anything. In the current
data this matters in practice, not just in principle: at least one
winning year (PRS32006212, 1987) rests on 3 quarters.

### 2026-12-14 - (c) Q3 is a LEFT JOIN; missing population stays NULL

The population API has no rows for 2020, 2025 or 2026, but BLS has
Q01 values for all three (2020: -7.0, 2025: -0.6, 2026: 0.0). The
brief says "joined with that year's population where available".
Call: LEFT JOIN from the BLS rows. Those years stay in Gold with
population NULL. An inner join would drop exactly the rows that show
why the join type matters, including the COVID year.

### 2026-12-14 - (d) Q1 returns both standard deviations, labelled

"Standard deviation" does not say sample or population, and Spark has
both: stddev() is the sample version (n - 1), stddev_pop() divides by
n. The values differ: 4,158,441.04 vs 3,796,119.94. Call: Gold
returns both, in columns named stddev_sample and stddev_pop, with
comments saying which is which. A reviewer looking for either number
finds it, and the choice is defended in the open instead of buried.

### 2026-12-14 - (e) Silver is built from pr.data.1.AllData only

BLS publishes two data files: pr.data.0.Current (recent periods) and
pr.data.1.AllData (the full history). Current is a subset of AllData.
Both are landed in the Volume and in Bronze, because the brief says
to pull the full folder contents. But building Silver from both
would duplicate every recent row. Call: Silver filters Bronze to
AllData before deduplication. The filter is commented in silver.py
at the exact line where a future maintainer could reintroduce the
bug by removing it.

### 2026-12-15 - (f) Dynamic listing plus manifest for idempotent ingestion

The brief requires that re-running ingestion after the source adds,
changes or removes files still works and does not reprocess what is
already ingested. Call: parse the directory listing every run (no
hardcoded filenames), and keep a manifest in the Volume with
SHA-256, Last-Modified and size per file. Unchanged files are
skipped on a HEAD check and hash comparison; removed files are
logged for review, never auto-deleted. The same hash check covers
the population JSON.

### 2026-12-15 - (g) Primary language per Gold question

Q1 PySpark primary, Q2 SQL primary, Q3 PySpark primary. Rationale
per question is in the Architecture section above. The non-primary
version of each question is a named view (_alt_sql / _alt_pyspark)
plus a standalone file in sql/, never a second table with a
conflicting name.

### 2026-12-15 - (i) Spark 4.3.0 API alignment (supersedes the scaffold's DLT idioms)

The first scaffold was written in legacy Delta Live Tables idioms:
dp.table for batch datasets, dp.view, dp.read(...), and an
expectations={...} dict on the table decorator. Auditing those
against a locally installed pyspark 4.3.0 showed they are simply not
in the Spark 4.3 API: pyspark.pipelines exposes materialized_view,
table (streaming), temporary_view, append_flow and friends, and has
no view, no read, and no expectations parameter. The scaffold would
have failed on import or registration. Call: rewrite to the real
4.3.0 API, everywhere, and pin the version so it cannot drift:

- Batch datasets (Bronze, Silver, Gold primaries) are
  @dp.materialized_view; Gold alternatives are @dp.temporary_view.
- All pipeline reads are spark.read.table(...); the session comes
  from SparkSession.active() via one helper.
- Expectations are a Databricks Lakeflow extension, not part of
  open-source Spark SDP. They now go through a small shim,
  src/pipeline/_compat.py: on Databricks it delegates to the real
  dp.expect / dp.expect_or_drop / dp.expect_all decorators; on
  open-source Spark it is a no-op, and the one row-dropping rule
  (value_is_numeric) is ALSO an in-query filter in silver.py, so the
  row-level behaviour is identical on both runtimes. The warn-only
  rules change no rows anywhere; off Databricks the local harness
  checks them and prints violation counts under the same rule names.
- Version pins: pyspark==4.3.0 exactly in pyproject.toml (a range
  would silently admit a different API surface), requires-python
  >=3.10 (pyspark 4.3 does not import on Python 3.9), CI on Python
  3.12, README Versions table (Spark 4.3.0, Scala 2.13, Java 17 or
  21 - Java 25 does not work - Python 3.10 to 3.13). The Databricks
  bundle pins no cluster runtime: serverless runs its own managed
  runtime, stated in databricks.yml so nobody goes looking for it.

### 2026-12-18 - (j) Production medallion layout: one pipeline per layer, schema-per-layer naming (supersedes the first deployment's single-schema compromise)

The first live deployment put all 12 tables in the gold schema
with bronze_ / silver_ / gold_ name prefixes, because one SDP
pipeline has exactly one target schema. That was a Free Edition
compromise, not a design anyone would ship. Reviewing the catalog
the next day made the cost obvious: the Catalog screenshot showed
a flat list where the layer of a table existed only in its name.

Call: split into three pipelines (rearc-quest-bronze / -silver /
-gold), each targeting its own schema, and drop the prefixes -
bronze.bls_observations, silver.bls_observations,
gold.q1_population_stats. The schema carries the layer; the table
name carries the content. Cross-layer reads became fully qualified
three-part names with the catalog passed in as pipeline
configuration (rearc.catalog), so the same code runs against the
local spark_catalog and the workspace catalog unchanged. The
combined job now chains ingest -> bronze -> silver -> gold, which
also makes layer-level reruns and grants natural. Cost: three
pipeline definitions to keep in step instead of one, and a full
refresh of all three layers to migrate. Worth it: the catalog now
reads the way a production medallion catalog reads, and the old
prefixed tables were dropped so no stale copies survive.

### 2026-12-15 - (h) Bonus scope: grants and dashboard spec before Genie polish

Of the bonus options, Unity Catalog grants and table comments give
the most client value per hour (a read-only analyst who can consume
Gold safely is a real handover need), so sql/grants_and_metadata.sql
is included in the core repo. The dashboard and Genie space are
specified in full in docs/bonus_dashboard_genie.md, including the
exact natural-language instructions for Genie, and will be built in
the workspace once Gold exists.

---

## 3. Trade-offs

What I would add or handle differently before this ran in production
for a real client:

- Schema drift: BLS files are header-driven today, and Bronze pins
  explicit schemas, so a new or renamed column fails loudly rather
  than silently misaligning. In production I would add a schema
  comparison step to ingestion (listing plus header diff against the
  manifest) that alerts before the pipeline runs, instead of letting
  the pipeline be the thing that discovers drift.
- Layer separation: delivered as three pipelines and three schemas
  (Decision Log j). What production adds on top is per-schema grants
  (read-only analysts on gold only), which this Free Edition
  workspace cannot apply - see the grants note in the Run log.
- Data volume: this dataset is tiny (a few MB). The design (manifest
  skip, dedup, Delta) scales to far larger BLS-style feeds, but at
  real volume I would switch Bronze ingestion to Auto Loader /
  streaming tables and partition observations by year.
- Cost: serverless SDP on a schedule is the right cost shape here.
  Production would add pipeline notifications, a job SLA, and cost
  tagging per target (dev vs prod) in the bundle.
- Access control: grants in this repo cover a read-only analyst group
  on Gold. Production adds row-level security if population or
  productivity data ever became sensitive, service principals instead
  of personal tokens for CI, and secret scopes for any future API keys
  (neither source needs a key today).
- Monitoring: production adds expectations alerting (quarantine table
  instead of drop for failed rows), a data freshness check (fail the
  run if the newest BLS year is older than expected), and the
  validation script wired into the job as a post-pipeline gate rather
  than a manual notebook step.
- CI/CD: the workflow validates and deploys, but the run identity is
  a token secret. Production uses a dedicated service principal with
  least-privilege workspace permissions, and an approval for the
  ingestion job as well as the deploy.
- Testing: unit tests cover the pure decision logic locally. In
  production I would add a small golden-file integration test that
  runs the pipeline against a frozen sample of the BLS files in a dev
  schema on every PR.

---

## 4. AI usage

Rearc encourages AI use and asks for it to be documented honestly.
Here is exactly how AI was used on this quest:

- I used an AI assistant (Muse, via my Muse agent) to draft the
  repository scaffold: the ingestion script structure, the pipeline
  file layout, the bundle YAML, the CI workflow, and first drafts of
  the SQL and PySpark for the three questions.
- I used it to draft this PROCESS.md structure and the README, from
  my own notes and decisions.
- What AI did NOT do: the analytical decisions. The Q05 exclusion,
  the Current vs AllData double-count, the partial-year flag, the
  left join for Q3, and the sample vs population stddev call were
  found by reading the BLS documentation files and the actual data,
  and they are logged above with dates.
- How I validated the AI output: I computed the expected answers for
  all three questions locally from the raw sources, independently of
  any generated code, before the pipeline was written
  (mean 322,069,808; PRS30006032 best year 1994; Q3 2020 population
  NULL, and the rest). The generated logic was then checked against
  those numbers in unit tests, and the same numbers are what
  validate_gold.py asserts against the live Gold tables. Where the
  generated code and the data disagreed, the data won and the code
  was fixed.
- I read and can explain every line being submitted. Anything I
  could not explain did not stay in the repo.

---

## 5. Approach, reasoning and retrospective

How I worked through this, in the order I actually did it, and the
assumptions I made where the brief left room.

Start with the answers, not the code. Before writing any pipeline
code I downloaded the two sources by hand and computed all three
answers with plain Python (standard library only, no Spark). That
gave me an independent set of expected values to test everything
against later. It felt slow for about an hour; it paid for itself
every day after, because every later disagreement between two runs
was a code question, not a "which number is even right" question.
The pipeline never grades its own homework in this project: local
Spark, the Mac SDP run and the live Databricks run were all checked
against numbers computed outside Spark entirely.

Read the documentation files as data. The two defects that would
have produced wrong answers with no error anywhere both came from
the folder itself: pr.period defines Q05 as the annual average (so
summing it double-counts Q2), and pr.data.0.Current is a subset of
pr.data.1.AllData (so unioning them double-counts everything). Both
pass every schema check. They only show up if you read pr.txt and
compare the files before modelling. Assumption I made explicit:
where the brief and the data disagree, the data dictionary wins,
and the disagreement gets written down (Decision Log a and e).

Where the brief is ambiguous, ship the ambiguity, labelled. Q1
says "standard deviation" without saying sample or population, so
Gold carries both, named stddev_sample and stddev_pop. Q2 says
"best year" with no completeness rule, so partial years compete -
and Gold carries quarters_in_year and is_complete_year so a reader
who disagrees with me can filter instead of re-running. Q3 says
"where available", so it is a LEFT JOIN and 2020 stays visible with
a NULL population; an inner join would have deleted exactly the
row that makes the exercise interesting. In each case I followed
the brief literally and exposed the judgement call as a column or
a second output rather than burying it in code.

Idempotency is a property of the landing, not the pipeline. The
ingestion lists the BLS folder dynamically (no hardcoded file
names), hashes what it lands, and keeps a manifest in the Volume;
a re-run that downloads nothing is the success case, and I ran it
twice locally and checked the second run skipped all 13 files.
Files that vanish at the source are logged, never deleted: landed
history is not mine to rewrite silently.

Rehearse locally, then deploy. Everything ran end to end on a
local Spark 4.3.0 install first (including a real spark-pipelines
run of the actual SDP code), because a Databricks workspace is a
bad place to discover a parsing bug. That rehearsal caught two
real defects before Databricks ever saw the code: the BLS listing
parser missing the live site's uppercase HREF format, and a JSON
number-to-string cast producing scientific notation that failed a
Silver cast under ANSI mode. The Databricks deployment then caught
three more, all in the "platform behaves differently than the
file suggests" class: notebook markdown needs %md plus a COMMAND
separator or the whole file becomes one markdown cell and the job
succeeds having run nothing; pipeline library globs reject a
single asterisk; and the pipeline development flag is deprecated
in favour of target deployment modes. The 11-second "successful"
ingestion run was the most instructive failure of the project:
a green checkmark is evidence about exit codes, not about work
done, so I verified the Volume contents directly before believing
it. That is also why the validation step queries the Gold tables
and compares values, instead of trusting run status.

Free Edition shaped the deployment, and I would rather name that
than hide it. The first deployment used one target schema with
name-prefixed tables (replaced the next day by three pipelines and
three schemas, Decision Log j), and grants that need an account-level
tables in the gold schema; grants that need an account-level
group, documented in the SQL file but not applicable to a
workspace-local group. Both are recorded in the run log with the
production shape described next to the compromise.

What I would do differently: define the Gold column comments in
the pipeline from the start (materialized views cannot take them
afterwards with ALTER TABLE, so they went in as MV schema
definitions and needed a refresh), and write the notebook-source
separators into the ingestion file on day one instead of learning
the conversion rules from a failed run. What I would not change:
computing the answers first. Every other decision in this project
got easier because the ground truth existed before the pipeline
did.

---

## 6. Run log

- 2026-12-14: Read the quest, the BLS folder, pr.txt, pr.series,
  pr.period and the DataUSA API docs and response. Computed expected
  answers for Q1, Q2 (283 series) and Q3 locally. Decisions (a) to
  (e) logged.
- 2026-12-15: Scaffold built locally (ingestion, pipeline, bundle,
  validation, tests, CI, grants, dashboard spec). Unit tests pass
  locally (see README for how to run them). Decisions (f), (g) and
  (h) logged. Next: deploy the bundle to the Free Edition workspace,
  run ingestion and pipeline, run validate_gold.py, capture the
  screenshots listed in docs/screenshots/README.md, finalise the
  Retrospective, and publish the repo.
- 2026-12-15 - Local end-to-end rehearsal (no Databricks yet). Ran
  the real ingestion twice against the live sources with
  REARC_LANDING_PATH pointed at local_run/landing, then ran the
  pipeline logic on a local Spark and validated the outputs. This
  rehearsal found and fixed two real defects, which is exactly what
  it was for:
  * Defect 1, ingestion: parse_listing matched only lowercase
    href="..." but the live BLS listing is old-style IIS HTML with
    uppercase HREF and backslash-escaped quotes, so the real listing
    parsed to zero files and ingestion failed loudly. The unit tests
    had used clean lowercase HTML, so they passed while the real
    thing failed. Fix: the parser now matches href
    case-insensitively and tolerates escaped or single quotes and
    directory links, and tests/test_ingest_listing.py gained a
    regression test built from the real listing format.
  * Defect 2, Bronze population: the population value arrives as a
    JSON double (316128839.0) and casting it straight to string in
    Bronze produced scientific notation ("3.16128839E8"), which then
    failed the Silver cast to BIGINT on Spark (ANSI mode). Fix:
    Bronze now casts Population through BIGINT before string, so the
    Bronze string is the plain integer. silver.py was not changed.
  * Ingestion run 1: 12 BLS files downloaded (the full live listing:
    pr.class, pr.contacts, pr.data.0.Current, pr.data.1.AllData,
    pr.duration, pr.footnote, pr.measure, pr.period, pr.seasonal,
    pr.sector, pr.series, pr.txt), 0 skipped, plus population.json
    downloaded (11 records). _manifest.json verified: SHA-256, size
    and Last-Modified present per file, and every landed file's hash
    re-checked against the manifest.
  * Ingestion run 2 (immediately after, idempotency proof): 0
    downloaded, all 12 BLS files skipped as unchanged, population
    skipped as unchanged. Both run logs are in local_run/logs/.
  * Pipeline rehearsal engine: real Apache Spark, not a substitute.
    OpenJDK 17 (openjdk-17-jre-headless) was installed locally and
    PySpark 4.3.0 ran the harness in local_run/run_local_spark.py,
    which mimics SDP: Bronze built with the same schemas and read
    options as bronze.py (Bronze counts: 138,729 observation rows
    across both data files, 337 series, 11 population rows), Silver
    transformations applied as written in silver.py (92,449
    observations from AllData only, 0 rows dropped by the
    value-is-numeric expectation, 0 violations on all five Silver
    expectations), then both Gold implementations for every question.
    Note: PySpark could not be installed into the shared /tmp venv
    (a 512 MB tmpfs), so the rehearsal used a project-local venv at
    local_run/venv with TMPDIR on disk. Environment detail only; it
    does not affect the pipeline code.
  * SQL vs PySpark agreement: MATCH on all three questions (Q1, Q2
    and Q3 outputs identical between the two implementations).
  * Validation against the independently computed expected answers
    (local_run/validate_local.py, same values and tolerance as
    src/validation/validate_gold.py): PASS for both implementations
    of every question. Q1: years_included 6, first_year 2013,
    last_year 2018, mean_population 322069808.0, stddev_sample
    4158441.040908092, stddev_pop 3796119.936934375. Q2: 283 series;
    spot checks pass, including PRS30006032 best year 1994 with
    summed value 14.6 over 4 quarters, and PRS32006212 best year
    1987 with 18.7 over 3 quarters and is_complete_year = false.
    Q3: 39 rows, 1988-2026; population present 2013-2019 and
    2021-2024, NULL for 2020, 2025 and 2026 as expected (and NULL
    before 2013, where the API has no data at all).
  * After the fixes: pytest 17 passed (16 before, plus the new
    listing regression test), ruff clean, all pipeline files compile.
  * Housekeeping: local_run/ is now in .gitignore. Landed data,
    outputs, logs and the local venv are never committed. The two
    harness scripts (run_local_spark.py, validate_local.py) stay on
    disk in local_run/ for re-running the rehearsal; they are local
    tooling, not part of the submission.
  * Still Databricks-only after this rehearsal: SDP itself (the
    pyspark.pipelines decorators, expectations engine and pipeline
    graph), bundle validate and deploy, Unity Catalog objects
    (catalog, schemas, Volume, grants, comments), serverless job
    runs, and the screenshots. The logic those will run is now
    proven locally; the platform wiring is what remains.
- 2026-12-15 - One-command local run. Running the rehearsal by hand
  meant pasting five environment variables (JAVA_HOME, SPARK_HOME,
  PYTHONPATH with a versioned py4j zip, PYSPARK_PYTHON), each one a
  chance to get a stale or wrong value, and the CSV validator needed
  pandas, which a fresh environment may not have. Fix:
  scripts/run_local.sh auto-detects the setup (Homebrew Spark +
  openjdk@21 + uv-global Python on macOS, project venv elsewhere,
  JAVA_HOME discovery on Linux, clear error if no Java 17/21 exists)
  and runs the Spark rehearsal plus validation; --ingest re-runs
  ingestion first and reports cleanly if requests is missing instead
  of crashing. scripts/validate_local_csv.py re-implements the CSV
  validation with the standard library only, same expected values and
  tolerance, both implementations checked. Verified: validator PASS
  on all checks for both SQL and PySpark outputs, ruff clean.
- 2026-12-15 - Spark 4.3.0 alignment and a real open-source SDP run.
  Rewrote the pipeline files to the Spark 4.3.0 Declarative
  Pipelines API (Decision (i) above) and then tried to run the
  actual pipeline, not a copy of it, with the spark-pipelines CLI
  that ships with Spark 4.3.0, using the spec in
  local_run/sdp/spark-pipeline.yml (same src/pipeline/*.py code,
  rearc.landing_path pointed at local_run/landing). Environment
  notes: this VM had no Java left in it, so OpenJDK 17 was
  reinstalled (Spark 4.3 wants Java 17 or 21, not 25), and the CLI
  itself needed pyyaml, pyarrow and zstandard installed into the
  project venv before it would start.
  * spark-pipelines dry-run: PASSED. The whole graph registers and
    validates (all six source files imported, every dataset and
    temporary view defined). Getting there found two genuine code
    issues, both fixed in src/pipeline/gold_pyspark.py:
    (1) Pipeline source files are imported one by one and their
    folder is not on sys.path, so "from _compat import ..." failed;
    each pipeline file now adds its own folder to sys.path first.
    (2) The Q2 PySpark alternative used .drop("rank") and
    withColumnRenamed(...): both trigger an eager DataFrame
    analysis, and SDP forbids analysis inside a pipeline query
    function ([ATTEMPT_ANALYSIS_IN_PIPELINE_QUERY_FUNCTION] -
    pipeline datasets are not catalog tables to analyse against).
    The final select now simply does not pick rank and aliases
    year to best_year in the select. A minimal reproduction
    confirmed drop() was the trigger before the fix was applied to
    the real code.
  * spark-pipelines run (full): the bronze flows fail in THIS VM,
    and the failure is the sandbox, not the code. Every bronze flow
    dies with org.apache.spark.executor.RemoteClassLoaderError
    caused by "Too large frame" corruption on the Spark Connect
    artifact RPC: the connection arrives at the driver from the
    sandbox egress proxy (fd8b:4f84:7d32:99::1, port 3128) and the
    first bytes of the corrupted frame decode as ASCII text from
    the proxy, not as an RPC frame. Retried with SPARK_LOCAL_IP=
    127.0.0.1, with a spark-defaults.conf pinning the driver to
    loopback, and with all proxy environment variables unset: same
    failure, 127 RemoteClassLoaderError occurrences in the run log.
    (One dead end worth recording: spark.driver.host cannot be set
    in the spec's configuration block, because that block is also
    applied as per-flow SQL conf and static configs reject SET with
    CANNOT_MODIFY_CONFIG.) Full logs: local_run/logs/
    sdp_dry_run.log (passing) and sdp_full_run.log (failing). So:
    graph definition and validation are proven on real open-source
    SDP; flow execution on this particular VM is blocked by its
    network sandbox intercepting Spark Connect artifact traffic.
    The same code's logic remains fully execution-validated by the
    classic-Spark rehearsal harness below, and the first Databricks
    run is where SDP flow execution gets proven end to end.
  * After the rewrite: ./scripts/run_local.sh (which now also
    prints the Spark version it found and warns if it is not
    4.3.x): Spark 4.3.0, SQL vs PySpark MATCH on Q1, Q2 and Q3,
    validator RESULT: PASS on all checks for both implementations
    (Q1 mean 322069808.0, stddev_sample 4158441.040908092,
    stddev_pop 3796119.936934375; Q2 283 series; Q3 39 rows). The
    rehearsal harness's Q2 copy was updated to mirror the new
    select-alias code so the copies stay honest. pytest 17 passed,
    ruff clean, all pipeline files compile, plain ASCII throughout.
  * Still Databricks-only: SDP flow execution in the workspace
    (blocked locally only by the sandbox above), Lakeflow
    expectations enforcement (the shim delegates there; locally the
    drop rule is the in-query filter and the warn rules are the
    harness counts), bundle validate/deploy, Unity Catalog objects,
    and the screenshots.

### Run Log update - 2026-12-15 evening: real SDP run on the Mac

The full open-source Spark Declarative Pipelines run that was blocked
on the VM by its sandbox proxy was run successfully on Jay's Mac
(Homebrew / pip Spark 4.3.0, Java 21, Python 3.13, project venv):

- spark-pipelines dry-run --spec local_run/sdp/spark-pipeline.yml: COMPLETED
- spark-pipelines run --spec local_run/sdp/spark-pipeline.yml: exit 0,
  all 13 flows COMPLETED (6 bronze, 3 silver, 3 gold primaries, plus
  the gold temporary views register in the graph), 0 failed.
- Gold tables read back from the local spark-warehouse parquet and
  validated: Q1 mean 322069808.0, stddev_sample 4158441.04,
  stddev_pop 3796119.94 (6 years, 2013-2018); Q2 283 rows with
  PRS30006032 best year 1994 / 14.6 and PRS32006212 1987 / 18.7 /
  3 quarters / is_complete_year false; Q3 39 rows with population
  present for 2013 and NULL for 2020, 2025 and 2026.

So the pipeline code has now executed end to end as a real SDP
pipeline, not only as a rehearsal harness. What remains Databricks
only is deployment itself: bundle deploy, Unity Catalog objects,
Lakeflow expectation metrics in the pipeline UI, and screenshots.

### Run Log update - 2026-12-15 late: deprecation and upgrade audit

Full deprecation sweep at Jay's request: every action, package floor,
bundle field and Spark function in the project checked, upgraded where
a newer current version exists, and recorded here either way.

CI (.github/workflows/ci.yml):
- actions/checkout v4 -> v7. Status: UPGRADED. v7 is the current
  major; v4 was Node 20 based, and GitHub has deprecated Node 20
  actions and removed Node 20 from its runners. v7 runs on Node 24.
- actions/setup-python v5 -> v7. Status: UPGRADED. Same Node 20
  problem; v7 is the current major on Node 24. The v7 removal of the
  pip-install input does not affect this workflow (never used).
- databricks/setup-cli @main -> @v1.31.0. Status: UPGRADED (pinned).
  @main meant any CLI release could change CI behaviour unreviewed;
  v1.31.0 is the current release tag (2026-12-10).
- pip install in CI: unpinned (pytest ruff requests) -> pinned floors
  "pytest>=9", "ruff>=0.17.7", "requests>=2.32", matching
  pyproject.toml. Status: UPGRADED.

pyproject.toml floors:
- setuptools >=68 -> >=80. Status: UPGRADED.
- requests >=2.31 -> >=2.32. Status: UPGRADED.
- pytest >=8 -> >=9 (locally tested on 9.2.0). Status: UPGRADED.
- ruff >=0.5 -> >=0.17.7 (the version installed and tested locally).
  Status: UPGRADED.
- pyspark ==4.3.0 exact pin: KEPT, deliberately (see Decision (i)).
- pandas: NEW cap "pandas>=2.2,<3.0" in the spark extra. PySpark 4.3
  warns at import that it does not yet fully support pandas >= 3.0
  and recommends pandas < 3.0. Status: ADDED. The VM venv pandas was
  downgraded 3.1.2 -> 2.3.3 and the Mac venv the same, which also
  removed the pandas FutureWarning from the local rehearsal output.

Local VM venv (local_run/venv):
- pip 24.0 -> 26.3.1. Status: UPGRADED. It was the only package
  reported by pip list --outdated before this pass; everything else
  (pyspark 4.3.0, pytest 9.2.0, ruff 0.17.7, requests 2.34.2,
  pyarrow 26.0.1, grpcio 1.86.1, protobuf 7.37.0, PyYAML 6.0.5,
  zstandard 0.26.0) was already current.

Spark functions (checked against the pyspark 4.3.0 source in the
venv, not from memory):
- F.stddev: docstring says "alias for stddev_samp". No @deprecated
  marker, no deprecation warning at call time. Status: CHECKED, NOT
  DEPRECATED. Kept; the canonical name stddev_samp is noted in the
  audit in case a future Spark marks it.
- F.countDistinct: docstring says "alias of count_distinct, and it
  is encouraged to use count_distinct directly". Again no
  deprecation marker and no warning. Status: CHECKED, NOT
  DEPRECATED (alias with a style preference, not a deprecation).
  Kept, same reasoning as stddev.
- SQL STDDEV / STDDEV_POP in gold_sql.py: current aggregate names in
  Spark 4.3 SQL. Status: CHECKED, CURRENT.

databricks.yml (checked against current Databricks bundle docs):
- Pipeline edition ADVANCED: REQUIRED for serverless pipelines, not
  deprecated. Status: CHECKED, CURRENT.
- Job serverless environment_version "4": a supported, current
  environment version for serverless jobs (pipelines support 3, 4
  and 5; 4 is the standard pinned version for jobs). No doc evidence
  that 4 is deprecated, so per the audit rule it was NOT changed on
  a guess. Status: CHECKED, CURRENT.
- Job-level parameters plus notebook base_parameters, pipeline
  catalog/schema/serverless/configuration/libraries glob fields:
  all current bundle schema. Status: CHECKED, CURRENT.

Python deprecation sweep:
- pytest and the local Spark rehearsal were both re-run with
  PYTHONWARNINGS=always / -W always. DeprecationWarning and
  FutureWarning from our own code: NONE. The only earlier warning,
  the pandas >= 3 FutureWarning from PySpark's own import check, is
  third-party and is now gone after the pandas downgrade. Remaining
  log noise is Spark JVM WARN lines (loopback address, native Hadoop
  library), which are environment notices, not deprecations.

Re-verification after the upgrades (VM):
- pytest 17 passed. ruff clean. ./scripts/run_local.sh PASS with
  SQL vs PySpark MATCH on Q1, Q2 and Q3, Gold numbers unchanged:
  Q1 mean 322069808.0, stddev_sample 4158441.040908092,
  stddev_pop 3796119.936934375; Q2 283 series; Q3 39 rows.
- Mac verification (upgraded packages plus run_local.sh there) is
  recorded in the next entry if it differs, otherwise this entry
  covers both machines.

### Run Log update - 2026-12-15 late: deprecation audit, Mac verification

- Mac project venv upgraded with uv: pandas 3.1.2 -> 2.3.3 (the new
  pyproject cap); pyspark 4.3.0, pytest 9.2.0, ruff 0.17.7,
  requests 2.34.2, pyarrow 26.0.1, grpcio 1.86.1, protobuf 7.37.0,
  PyYAML 6.0.5 and zstandard 0.26.0 were already at their latest
  versions. The only package uv now reports as outdated is pandas
  itself (2.3.3 vs 3.1.2), which is the deliberate cap, not a miss.
- Homebrew check on the Mac: apache-spark 4.3.0 and openjdk@21
  21.0.13.1 are current; brew outdated lists neither. No Spark 4.3.x
  upgrade exists to take, and a hypothetical Spark 5.x would NOT be
  taken without a full re-validation (the pin is deliberate).
- ./scripts/run_local.sh on the Mac after the upgrades: PASS, SQL vs
  PySpark MATCH on all three questions, Gold numbers identical to
  the VM (Q1 mean 322069808.0, stddev_sample 4158441.040908092,
  stddev_pop 3796119.936934375; Q2 283; Q3 39).
- One warning nuance on the Mac: run_local.sh there pairs Homebrew
  Spark with Jay's uv-global Python, and PySpark's import check
  warns about the pandas 3.x in that shared global environment.
  That warning is third-party, comes from the global env rather
  than this project (the project venv has pandas 2.3.3), and the
  global env was deliberately NOT downgraded: it is shared with
  Jay's other projects, and changing it for this quest would be the
  wrong blast radius. On the VM, where the rehearsal uses the
  project venv, the warning is gone entirely.

### 2026-12-16 - Databricks deployment (Free Edition, dev target)

Deployed and run end to end in Jay's Free Edition workspace
(dbc-23ee5bc9-bf5e, account jayapal.myaka99@gmail.com) with the
Databricks CLI v1.31.0 from the Mac, profile "rearc" (OAuth).

- Bundle validate: OK. One deprecation found and fixed during the
  deploy: the pipeline "development" property is deprecated in favour
  of target deployment modes; removed from the pipeline resource and
  the prod override (targets already carry mode: development /
  production). Validate now reports zero warnings.
- Bundle deploy created the pipeline and both jobs. First deploy
  failed on the pipeline library glob: single-asterisk patterns are
  not supported in pipeline library includes; changed
  ./src/pipeline/*.py to ./src/pipeline/** and redeployed clean.
- Unity Catalog objects created ahead of the runs: schemas raw,
  bronze (pre-existing), silver, gold in catalog "workspace", and the
  MANAGED volume workspace.raw.landing.
- Ingestion job, run 1: FAILED with SyntaxError on the notebook's
  markdown header. Root cause, in two steps: (1) bare "# MAGIC" lines
  are executed as Python in a Python notebook - markdown needs
  "# MAGIC %md"; (2) with %md added but no "# COMMAND ----------"
  separator, the bundle's notebook conversion made the WHOLE file
  one markdown cell, so the job "succeeded" in 11 seconds having
  executed nothing. Both fixed; the notebook is now a markdown cell
  plus one code cell. Run 2 landed all 12 BLS files (sizes match the
  local landing byte for byte) plus population/population.json, with
  _manifest.json SHA-256 entries written by the workspace run itself.
- Pipeline job: SUCCESS. All 12 datasets materialised in
  workspace.gold (Free Edition single target schema, name-prefixed,
  as documented). Live validation against the pre-computed answers:
  Q1 mean 322069808.0, stddev_sample 4158441.040908095,
  stddev_pop 3796119.936934378; Q2 283 series, PRS30006032
  1994 / 14.6 / 4 quarters / complete, PRS32006212
  1987 / 18.7 / 3 quarters / not complete; Q3 39 rows, population
  present for 2013 (316128839), NULL for 2020 and 2025; layer counts
  bronze 138729, silver 92449, silver population 11. All match local.
- Expectation metrics from the pipeline event log (latest update):
  silver_bls_observations - series_id_present, year_present,
  period_present, period_valid, year_plausible, value_is_numeric:
  92449 passed / 0 failed each, 0 dropped records;
  silver_population - population_positive, year_present: 11 / 0;
  silver_bls_series - series_id_present: 337 / 0.
- Unity Catalog metadata: table comments and tags (layer=gold,
  quest=rearc_data_quest) applied to all three Gold tables. Column
  comments cannot be set with ALTER TABLE on materialized views, so
  they now live in the pipeline definitions themselves (schema=
  argument on the three primary materialized views) and are live in
  the catalog after a refresh: mean_population, stddev_sample,
  stddev_pop, series_label, summed_value, is_complete_year, value,
  population all carry their comments.
- Grants: sql/grants_and_metadata.sql grants read-only Gold access
  to an "analysts" group. A workspace-local group "analysts" was
  created, but Unity Catalog returned PRINCIPAL_DOES_NOT_EXIST for
  it: UC grants require an account-level group, and workspace-local
  groups are not valid UC principals. On this personal Free Edition
  workspace there is no account group to grant to, so the GRANT
  statements are documented and ready in the SQL file but not
  applied. This is the same class of Free Edition compromise as the
  single target schema, and is stated here rather than papered over.
- 2026-12-18: Section 5 rewritten as "Approach, reasoning and
  retrospective" at the reviewer's request for approach and
  assumptions alongside results: answers-first validation, the
  pr.txt traps, labelled ambiguity (both stddevs, partial-year
  eligibility, LEFT JOIN), landing-level idempotency, local-first
  rehearsal, the three deployment defects, and the Free Edition
  compromises, each with the reasoning as it happened.
- 2026-12-18: Medallion refactor (Decision j) deployed and verified.
  Bundle redeployed as three pipelines (old single pipeline
  deleted); the chained job rearc-quest-all (ingest -> bronze ->
  silver -> gold) ran SUCCESS in 3m07s. Live validation against the
  new layout PASSED: bronze 6 tables, silver 3, gold 3;
  bronze.bls_observations 138,729 rows, silver.bls_observations
  92,449, silver.population 11; Q1/Q2/Q3 all match the hand-computed
  answers. One validation lesson: Q2 PRS30006032 summed_value is
  stored as 14.599999999999998 - floating-point summation order
  differs between pipeline runs, so comparisons need a tolerance
  (validate_gold.py already uses 0.01; my first ad-hoc check used
  exact equality and failed on a correct table). The 12 old
  name-prefixed tables in workspace.gold were dropped; the gold
  schema now holds exactly q1_population_stats,
  q2_best_year_per_series, q3_series_q01_population, with comments
  and tags re-applied.
- 2026-12-18: AI bonus built: an AI/BI Genie space over the Gold
  tables (plus silver.population and silver.bls_series), with
  instructions encoding the project's judgement calls and four
  sample questions. Created through the Genie API (three format
  lessons: warehouse_id is required, tables must be sorted by
  identifier, sample questions and instructions need 32-hex ids).
  Test question answered correctly from the live Gold table with
  both stddev flavours. Definition saved as docs/genie_space.json;
  details in docs/bonus_dashboard_genie.md.

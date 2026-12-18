# Bonus: Lakeview dashboard and Genie space on the Gold layer

Status: the Genie space is BUILT and verified live (2026-12-18);
the Lakeview dashboard remains a specification below.
Genie space: "Rearc Data Quest - BLS Productivity and US
Population", space id 01f1fb19094b118a9f404bf08ec81e56,
https://dbc-23ee5bc9-bf5e.cloud.databricks.com/genie/rooms/01f1fb19094b118a9f404bf08ec81e56?o=1780257950938249
It sits over the three Gold tables plus silver.population and
silver.bls_series, carries instructions encoding this project's
judgement calls (Q05 is not a quarter, report both stddevs, flag
partial years, 2020 population is genuinely absent), and ships
with four sample questions. The full serialized space definition
is in docs/genie_space.json, so it can be recreated from the repo.
Verified by asking it the Q1 question through the API: it queried
workspace.gold.q1_population_stats and answered 322,069,808 with
sample stddev 4,158,441 and population stddev 3,796,119 - the
validated Gold values, both flavours, as instructed.
The dashboard below is built on Gold only. A non-technical
stakeholder never needs to see Bronze, Silver, or a BLS series
code without its label.

## Who this is for

A client stakeholder (operations or policy analyst) who wants to ask
"how has US productivity and population moved?" without writing SQL
and without asking an engineer each time.

## Lakeview dashboard: "US Productivity and Population"

Create with: Workspace, Dashboards, Create dashboard, add the Gold
tables from the `gold` schema as datasets, then add these tiles.

| Tile | Type | Dataset / fields | Answers |
|---|---|---|---|
| Population headline | Counter | gold.q1_population_stats: mean_population, stddev_sample | What was the average US population in 2013-2018, and how much did it vary? |
| Population by year | Bar chart | gold.q3_series_q01_population: year, population (2013-2024 rows only) | How did population grow year by year? |
| Q01 hours-worked change | Line chart | gold.q3_series_q01_population: year, value | How did Manufacturing hours worked move each Q1? |
| Best year explorer | Table + filter | gold.q2_best_year_per_series: series_label, best_year, summed_value, is_complete_year, filter on series_label | What was the strongest year for any measure I pick? |
| Partial-year callout | Text + table | gold.q2_best_year_per_series where is_complete_year = false | Which "best years" rest on fewer than 4 quarters, so I should read them with care? |
| Sector comparison | Bar chart | gold.q2_best_year_per_series joined back to silver series sector, top summed_value per sector | Which sectors peak most strongly? |

Filters: series_label search, sector, best_year range.
Refresh: set the dashboard to refresh after the pipeline job finishes
(scheduled refresh, or publish with the pipeline schedule).

## Genie space: "Productivity Analyst"

Create with: Data, (Gold schema), Create, Genie space. Add only the
three Gold tables. Paste the table and column comments from
sql/grants_and_metadata.sql first: Genie answers are noticeably better
when the metadata explains the columns in plain English.

Sample questions to add as trusted / benchmark questions in the space:

1. What was the mean and standard deviation of the US population between 2013 and 2018?
2. What was the best year for Labor productivity in the Manufacturing sector?
3. Which series have a best year that is not a complete year?
4. For Hours worked in Manufacturing, what was the Q01 value in 2020 and what was the population that year?
5. List the 10 series with the largest summed value in their best year.
6. How did the Q01 value for PRS30006032 change between 2013 and 2024?

Instructions to paste into the Genie space settings:

- Always show the series_label, not just the series_id.
- When a best year has is_complete_year = false, say so in the answer.
- Population for 2020, 2025 and 2026 is unavailable in the source API.
  Say "not available" instead of guessing or using a nearby year.
- stddev_sample is the default standard deviation unless the user asks
  for the population standard deviation.

## Access

Grant the `analysts` group access to the dashboard and the Genie space
(Can Run / Can Use), on top of the Gold-only SELECT grants in
sql/grants_and_metadata.sql. No Bronze or Silver access is needed or
given.

## Screenshots to capture when built

Save into docs/screenshots/: dashboard full page, Genie answering
question 1 and question 3 above. See docs/screenshots/README.md.

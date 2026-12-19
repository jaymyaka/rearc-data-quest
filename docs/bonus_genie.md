# Bonus: Genie space on the Gold layer

I built a Databricks Genie space over the finished tables so a
stakeholder can ask questions in plain English and get answers that
respect the same judgement calls the pipeline enforces.

- Space: "Rearc Data Quest - BLS Productivity and US Population"
- URL: https://dbc-23ee5bc9-bf5e.cloud.databricks.com/genie/rooms/01f1fb5cdd701822b93e4606615284ef?o=1780257950938249
  (the prod space, over the rearc_quest catalog)
- Tables: the three Gold tables, plus silver.population and
  silver.bls_series for context.
- Definition: docs/genie_space.json holds the full serialized space,
  so it can be recreated from this repo.

The space instructions encode the decisions from PROCESS.md: Q05 is an
annual average, not a quarter; Q1 reports both the sample and the
population standard deviation; a best year built on fewer than four
quarters is flagged as partial; and US population for 2020 is genuinely
absent from the source API, so the answer says so instead of guessing.
Four sample questions ship with the space.

Verified live on 2026-12-18: asked "What was the average US population
between 2013 and 2018, and how much did it vary?", the space queried
rearc_quest.gold.q1_population_stats and answered 322,069,808 with sample
standard deviation 4,158,441 and population standard deviation
3,796,119 - the validated Gold values, both flavours, as instructed.
A screenshot is in docs/screenshots/genie.png.

Access note: on a production workspace I would grant the analyst group
Can Use on this space plus SELECT on the Gold tables only
(sql/grants_and_metadata.sql); no Bronze or Silver access is needed.
That grant cannot be applied on this personal Free Edition workspace,
for the account-level-group reason documented in PROCESS.md.

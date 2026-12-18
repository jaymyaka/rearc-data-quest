-- Q3 ALTERNATIVE (Spark SQL). Primary version: PySpark, gold_pyspark.py.
-- Question: for series PRS30006032 and period Q01, the value each year,
-- joined with that year's population where available.
-- LEFT JOIN on purpose: 2020, 2025 and 2026 have no population in the
-- DataUSA response, and their BLS rows must stay with population NULL.

SELECT
  o.series_id,
  o.year,
  o.period,
  o.value,
  p.population
FROM workspace.silver.bls_observations o
LEFT JOIN workspace.silver.population p
  ON p.year = o.year
WHERE o.series_id = 'PRS30006032'
  AND o.period = 'Q01'
ORDER BY o.year;
-- Spot check: 2013 -> value 0.5, population 316128839
-- Spot check: 2020 -> value -7.0, population NULL

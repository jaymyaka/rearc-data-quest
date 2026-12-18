-- Q2 PRIMARY (Spark SQL). Alternative version: PySpark view in gold_pyspark.py.
-- Question: for every series_id, the best year (largest sum of value
-- across its quarters), with a human-readable series label.
-- Q05 is the annual average, not a quarter, so it is excluded here or
-- the year would be double-counted. Partial years are kept and flagged.

WITH yearly AS (
  SELECT
    series_id,
    year,
    SUM(value) AS summed_value,
    COUNT(DISTINCT period) AS quarters_in_year
  FROM workspace.silver.bls_observations
  WHERE period IN ('Q01', 'Q02', 'Q03', 'Q04')
  GROUP BY series_id, year
),
ranked AS (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY series_id
      ORDER BY summed_value DESC, year ASC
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
LEFT JOIN workspace.silver.bls_series s
  ON s.series_id = r.series_id
WHERE r.rank = 1;
-- Spot check: PRS30006032 -> 1994, 14.6, 4 quarters
-- Spot check: PRS32006212 -> 1987, 18.7, 3 quarters, is_complete_year = false

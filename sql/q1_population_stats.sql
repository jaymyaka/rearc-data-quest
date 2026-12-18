-- Q1 ALTERNATIVE (Spark SQL). Primary version: PySpark, gold_pyspark.py.
-- Question: mean and standard deviation of annual US population, 2013-2018.
-- Both stddev flavours are returned and labelled: STDDEV is the sample
-- stddev (n - 1), STDDEV_POP is the population stddev (n).

SELECT
  COUNT(population) AS years_included,
  MIN(year) AS first_year,
  MAX(year) AS last_year,
  AVG(population) AS mean_population,
  STDDEV(population) AS stddev_sample,
  STDDEV_POP(population) AS stddev_pop
FROM workspace.silver.population
WHERE year BETWEEN 2013 AND 2018;
-- Expected: mean 322069808, stddev_sample 4158441.04, stddev_pop 3796119.94

-- Unity Catalog access controls and metadata for the Gold layer.
--
-- Principle: a read-only analyst can read Gold, and nothing else.
-- They get no access to Bronze or Silver (raw and intermediate data),
-- no write access anywhere, and no access to the landing Volume.
-- Run this once per environment, as a catalog admin, after the first
-- pipeline run has created the tables. Replace the catalog name if you
-- deployed with --var="catalog=rearc_quest".

-- 1. Analyst group: read-only on the Gold schema only --------------------
GRANT USE CATALOG ON CATALOG workspace TO `analysts`;
GRANT USE SCHEMA ON SCHEMA workspace.gold TO `analysts`;
GRANT SELECT ON SCHEMA workspace.gold TO `analysts`;
-- Deliberately NOT granted: workspace.bronze, workspace.silver,
-- the raw Volume, and any MODIFY / CREATE / ALL PRIVILEGES.

-- 2. Table comments (shown in Catalog Explorer and to Genie) -------------
COMMENT ON TABLE workspace.gold.gold_q1_population_stats IS
  'Q1: Mean and standard deviation of annual US population, 2013-2018. '
  'stddev_sample is the sample stddev (n-1), stddev_pop is the population stddev (n).';

COMMENT ON TABLE workspace.gold.gold_q2_best_year_per_series IS
  'Q2: Best year per BLS series: the year with the largest sum of value '
  'across quarters Q01-Q04. Q05 (annual average) is excluded. '
  'is_complete_year flags best years built from fewer than 4 quarters.';

COMMENT ON TABLE workspace.gold.gold_q3_series_q01_population IS
  'Q3: Series PRS30006032 (Hours worked, Manufacturing, % change from '
  'previous quarter), period Q01, value by year with that year''s US '
  'population where available. Population is NULL for 2020, 2025, 2026.';

-- 3. Column comments -------------------------------------------------------
ALTER TABLE workspace.gold.gold_q1_population_stats
  ALTER COLUMN mean_population COMMENT 'Mean annual US population, 2013-2018';
ALTER TABLE workspace.gold.gold_q1_population_stats
  ALTER COLUMN stddev_sample COMMENT 'Sample standard deviation (Spark STDDEV, n-1)';
ALTER TABLE workspace.gold.gold_q1_population_stats
  ALTER COLUMN stddev_pop COMMENT 'Population standard deviation (Spark STDDEV_POP, n)';

ALTER TABLE workspace.gold.gold_q2_best_year_per_series
  ALTER COLUMN series_label COMMENT 'Human-readable description of the series, from pr.series series_title';
ALTER TABLE workspace.gold.gold_q2_best_year_per_series
  ALTER COLUMN summed_value COMMENT 'Sum of value across Q01-Q04 in the best year';
ALTER TABLE workspace.gold.gold_q2_best_year_per_series
  ALTER COLUMN is_complete_year COMMENT 'False when the best year has fewer than 4 quarters of data';

ALTER TABLE workspace.gold.gold_q3_series_q01_population
  ALTER COLUMN value COMMENT 'BLS value for PRS30006032 in Q01 of this year';
ALTER TABLE workspace.gold.gold_q3_series_q01_population
  ALTER COLUMN population COMMENT 'US population for this year (DataUSA / ACS). NULL where the API has no value';

-- 4. Tags (supported on Unity Catalog tables) ------------------------------
ALTER TABLE workspace.gold.gold_q1_population_stats SET TAGS ('layer' = 'gold', 'quest' = 'rearc_data_quest');
ALTER TABLE workspace.gold.gold_q2_best_year_per_series SET TAGS ('layer' = 'gold', 'quest' = 'rearc_data_quest');
ALTER TABLE workspace.gold.gold_q3_series_q01_population SET TAGS ('layer' = 'gold', 'quest' = 'rearc_data_quest');

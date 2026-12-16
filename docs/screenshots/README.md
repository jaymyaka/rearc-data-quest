# Screenshots (to capture from the live workspace)

Rearc asks for screenshots because reviewers may not be able to open
the live workspace. Capture these after a successful pipeline run and
validation pass, and save them in this folder with these names:

- [ ] pipeline_graph.png - the SDP pipeline graph, all Bronze, Silver and Gold nodes green
- [ ] catalog_tables.png - Catalog Explorer showing the gold schema and its three tables
- [ ] q1_output.png - gold_q1_population_stats contents
- [ ] q2_output.png - gold_q2_best_year_per_series contents (first screen of rows, label column visible)
- [ ] q3_output.png - gold_q3_series_q01_population contents
- [ ] validation_pass.png - validate_gold.py output showing PASS for all three questions
- [ ] dashboard.png - (bonus) the Lakeview dashboard from docs/bonus_dashboard_genie.md
- [ ] deployment.png - (bonus) a successful bundle deploy / GitHub Actions run

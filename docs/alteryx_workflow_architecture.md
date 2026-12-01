# Alteryx Visual ETL Architecture & Tableau Semantic Layer Specification

## 1. Alteryx Designer Workflow Blueprint (`HigherEd_Quality_Benchmarking.yxmd`)

This workflow mirrors the runnable Python/SQLite ETL in `src/etl_and_benchmarking.py` for enterprise Alteryx Designer and Alteryx Server scheduling:

1. **Input Data Tools (`college_scorecard_4yr_us.json`, `openalex_us_universities.json`):** Ingest raw federal IPEDS-linked Scorecard files and OpenAlex bibliometric snapshots with SHA-256 file verification.
2. **Data Cleansing & Formula Tools:** Strip punctuation/stop-words (`normalize_inst_name`), standardize two-letter state codes to full region strings, map Carnegie Basic codes (`15 = Doctoral R1`, `16 = Doctoral R2`, `17–20 = Doctoral/Master's`, `21–23 = Baccalaureate`), and enforce `[0, 1]` rate boundaries.
3. **Join & Fuzzy Match Crosswalk:** First run an exact `Join` on `(normalized_name, state_region)`; pass Left-Unjoined records (`L` anchor) into a secondary exact `normalized_name` match, tagging `linkage_method` for transparent reviewer provenance.
4. **Test / QA Gate Macro (`12 Checks`):** Run `Summarize`, `Unique`, and `Test` tools validating zero duplicate UNITIDs, zero negative net-price/expenditure fields, `>= 80%` metric coverage across retention/graduation/Pell aid, and exact row-count parity before publishing downstream outputs.
5. **Output Data Tools:** Publish normalized tables to relational SQL (`dim_institution`, `fact_student_success_aid`, `fact_bibliometrics`, `fact_citation_yearly`), export `tableau_ready_peer_benchmarks.csv` (Hyper/CSV extract), and populate `institutional_quality_scorecard.xlsx`.

## 2. Tableau Executive Dashboard Layout Specification

- **View 1 — Carnegie Peer-Tier Benchmarking Matrix:** Horizontal bullet charts comparing institutional 6-year graduation rate and first-year retention against peer-tier medians and 75th-percentile benchmarks (`gap_to_top_quartile_pp`).
- **View 2 — Affordability & Financial Aid Access Quadrant:** Scatter plot of `pell_pct` vs. `grad_6yr_pct` sized by `enrollment_size` and colored by `avg_net_price_usd`, highlighting high-access, high-completion outliers.
- **View 3 — Research Reputation & Citation Velocity:** Dual-axis trend chart of 5-year citation velocity (`2021–2025` vs. `2016–2020`) paired with `two_yr_citedness` and `h_index` peer rankings.
- **View 4 — Policy What-If Parameter Panel:** Interactive Tableau parameters for retention lift (`+1` to `+5 pp`) and instructional spend per FTE (`+5%` to `+20%`) bound directly to the validated OLS regression coefficients.

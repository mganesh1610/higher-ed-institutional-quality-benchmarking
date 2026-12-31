# Higher Education Financial Aid Compliance, AWS Cloud BI & Automated QA Suite

Cloud-native AWS analytics architecture (**Terraform** IaC for **Amazon S3**, **Amazon MSK/Kafka**, **AWS Glue**, **Amazon Redshift Serverless**, and **Amazon Athena**), **T-SQL / PL-SQL / Redshift / Athena-compatible SQL** compliance views, **16 automated pre- and post-implementation QA reconciliation checks** (`0.00%` variance), **scikit-learn** Title IV default/earnings risk & multivariate anomaly scoring, and **Power BI / Excel** executive reporting built on the official **U.S. Department of Education College Scorecard** Title IV dataset (**6,272 U.S. institutions**, **14.47M undergraduate students**, **25,088 Kafka disbursement & compliance audit events**).

## Architecture Overview

```mermaid
flowchart LR
    A["U.S. Dept. of Education\nCollege Scorecard Title IV\n(6,272 Institutions, 14.47M UGDS)"] --> B["Amazon MSK (Apache Kafka)\n4 Topics x 6 Partitions\n(25,088 Events + Replay Guard)"]
    B --> C["AWS Glue 4.0 ETL & Pre-QA Gate\n(6 Staging & Idempotency Checks)"]
    C --> D["Amazon S3 Compliance Lake\nBronze / Silver / Gold\n(SSE-KMS Encrypted Parquet)"]
    D --> E["Amazon Redshift Serverless\n& Amazon Athena Workgroup\n(Local Mirror: DuckDB Warehouse)"]
    E --> F["Post-Implementation SQL QA Gate\n(10 Parity & Threshold Checks;\n0.00% Variance)"]
    E --> G["scikit-learn Risk & Anomaly Suite\n(Default AUC 0.9575; Earnings AUC 0.9503;\nIsolationForest 3.53x HCM2 Lift)"]
    F --> H["Power BI Semantic Model\n(Star Schema + DAX + RLS)\n& Excel Compliance Workbook"]
    G --> H
```

## Verified Public Dataset Provenance

| Dataset | Scope | SHA-256 Checksum | Official Source |
| :--- | :--- | :--- | :--- |
| **U.S. Dept. of Education College Scorecard (`Most-Recent-Cohorts-Institution`, Nov 2026 Release)** | `6,272` U.S. Title IV institutions across `59` states/territories (`14,468,100` undergrads; `5,288,488` est. Pell recipients; `4,222,539` est. Federal Loan recipients; `$194.95B` borrower cohort debt volume; `18` active federal `HCM2` institutions) | `f6337c0038c0eee635d56d05ffb3e9a58105984af63c2e69b4230ced93a8c072` *(CSV)* / `4c31be45bb6defc17a972a8084a88d3d7ba4a4044884ea9529c03c7570a7305d` *(ZIP)* | https://ed-public-download.scorecard.network/downloads/Most-Recent-Cohorts-Institution_11022026.zip |
| **Offline Benchmark Fallback (Committed Repo Extract)** | `898` U.S. four-year institutions (`7,916,342` undergrads) for strictly offline CI test execution | `7bbb5638a09ea13a014e47637954d005561f4907dca7728b64202e76eeb02317` | `../data/raw/college_scorecard_4yr_us.json` |

> Raw bulk archives (`data/raw/*.zip`, `data/raw/*.csv`) and local DuckDB files (`outputs/*.duckdb`) are excluded via `.gitignore`; `run_pipeline.py` automatically fetches and cryptographically verifies the official archive when missing locally.

## Validated Reconciliation, Compliance & Risk-Scoring Benchmarks

- **Amazon MSK / Kafka Disbursement & Compliance Event Stream:**
  - Emits **`25,088`** schema-validated events across **`4` Title IV topics** (`title4.disbursement.pell`, `title4.disbursement.federal_loan`, `title4.compliance.repayment_audit`, `title4.compliance.completion_sap`) × **`6` partitions** with 64-character SHA-256 payload digests.
  - Injects a **`500`-message at-least-once consumer replay batch** and suppresses **`500/500`** duplicates (`0` residual duplicates in `kafka_disbursement_event_ledger`).
- **Automated Pre- & Post-Implementation QA Reconciliation Gate (`16/16` PASS, `0.0` Max Variance):**
  - **6 Pre-Implementation Checks (`QA-PRE-01`..`QA-PRE-06`):** Cryptographic SHA-256 verification, zero duplicate IPEDS `UNITID` keys, `25,088/25,088` Kafka emission completeness, replay idempotency verification, partition/digest coverage, and pre-load Pell/Loan control totals.
  - **10 Post-Implementation SQL Checks (`QA-POST-01`..`QA-POST-10`):** Exact `6,272` institution parity across Dim/Fact/Views, `0` orphan Kafka events, **`0` headcount variance** on Pell Grant recipients (`5,288,488`) and Federal Loan recipients (`4,222,539`), **`$0.00` dollar variance** across `$194,947,512,396.00` cohort debt volume, `0` enrollment variance across `14,468,100` undergrads, `0` out-of-range rates or negative monetary fields, **`18/18` (`100%`) active `HCM2` institutions escalated to `Critical Oversight`**, and `100%` ML risk-score join coverage.
- **Title IV Regulatory Risk Tiers (`6,272` Institutions):**
  - **Compliant:** `3,628` institutions (`10,375,537` undergrads)
  - **Watchlist:** `1,590` institutions (`2,190,221` undergrads)
  - **Elevated Risk:** `637` institutions (`1,369,342` undergrads)
  - **Critical Oversight:** `417` institutions (`533,000` undergrads; includes all `18` federal `HCM2` institutions)
- **Lightweight `scikit-learn` 5-Fold Cross-Validated Compliance Risk & Anomaly Models:**
  - **3-Year Borrower Default Risk (`BBRR3_FED_UG_DFLT >= 15%`, `n = 2,375`, `41.05%` base rate):** `HistGradientBoostingClassifier` achieves **ROC-AUC = `0.9575`**, PR-AUC = **`0.9401`**, and **`100.0%` top-decile precision (`2.44x` lift)** vs. `LogisticRegression` baseline ROC-AUC `0.9064`.
  - **Federal Earnings-Threshold Risk (`GT_THRESHOLD_P6 < 50%`, `n = 5,158`, `26.11%` base rate):** `HistGradientBoostingClassifier` achieves **ROC-AUC = `0.9503`**, PR-AUC = **`0.8844`**, and **`95.92%` top-decile precision (`3.67x` lift)** vs. `LogisticRegression` baseline ROC-AUC `0.9064`.
  - **Unsupervised Financial-Aid Anomaly Detection (`IsolationForest`, `n = 5,434` active institutions):** Flags **`272` multivariate outliers (`5.01%`)**, capturing `3/17` active federal `HCM2` campuses (**`3.53x` HCM2 enrichment lift**).

## Sector-Level Title IV Compliance Rollup (Top Segments by Enrollment)

| Sector & Level | Institutions | Undergrads | Est. Pell Recipients | Est. Loan Recipients | Avg 3-Yr Default | Critical Oversight | Compliant |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Public 4-Year** | 917 | 7,426,901 | 2,609,951 | 2,060,015 | 9.06% | 15 | 711 |
| **Public 2-Year** | 891 | 3,108,694 | 1,026,994 | 286,355 | 16.14% | 31 | 497 |
| **Private Nonprofit 4-Year** | 1,704 | 2,813,877 | 1,014,612 | 1,247,075 | 8.50% | 35 | 1,320 |
| **Private For-Profit 4-Year** | 388 | 569,238 | 322,088 | 332,676 | 15.25% | 70 | 144 |
| **Private For-Profit <2-Year** | 1,411 | 228,237 | 138,771 | 130,508 | 21.41% | 195 | 415 |
| **Private For-Profit 2-Year** | 526 | 220,148 | 136,507 | 136,373 | 17.95% | 60 | 195 |

## Component Inventory

```text
financial_aid_compliance_aws_bi/
├── README.md
├── __init__.py
├── run_pipeline.py
├── terraform/
│   ├── main.tf                                   # KMS, S3 lake, MSK Kafka, Glue Catalog/ETL, Redshift Serverless, Athena workgroup
│   ├── variables.tf                              # Validated IaC input parameters
│   └── outputs.tf                                # Cloud endpoints, ARNs, and Kafka topic manifest outputs
├── sql/
│   ├── redshift_athena_ddl.sql                   # Cloud DDL for Amazon Athena Parquet external tables & Redshift DISTKEY/SORTKEY tables
│   ├── warehouse_schema.sql                      # Local DuckDB schema mirroring Redshift/Athena DDL
│   ├── compliance_views_tsql_plsql.sql           # ANSI SQL views compatible with DuckDB, Athena, Redshift, T-SQL, and PL/SQL
│   └── qa_reconciliation_queries.sql             # 10 automated post-implementation QA parity & threshold SQL controls
├── docs/
│   └── powerbi_semantic_model.md                 # Star schema ERD, DAX measures, incremental refresh, RLS & Excel Power Query guide
├── outputs/
│   ├── validation_summary.json                   # Complete SHA-256 provenance, Kafka, 16/16 QA, and ML risk benchmark report
│   ├── powerbi_sector_compliance_summary.csv     # Anonymized Sector x Level BI rollup
│   ├── powerbi_state_title4_scorecard.csv        # 59-jurisdiction geographic scorecard
│   ├── powerbi_kafka_topic_audit.csv             # Kafka 4-topic x 6-partition ledger audit extract
│   ├── qa_reconciliation_audit_log.csv           # 16-check pre/post QA audit log
│   └── title4_compliance_executive_report.xlsx   # Formatted 4-sheet Excel compliance & QA reconciliation workbook
└── tests/
    ├── __init__.py
    └── test_financial_aid_compliance.py          # Automated unittest suite (SHA-256, QA parity, Kafka, ML, offline fallback, Terraform HCL)
```

## Quick Start

```bash
PYTHONPATH=. python3 financial_aid_compliance_aws_bi/run_pipeline.py
PYTHONPATH=. python3 -m unittest discover -v
```

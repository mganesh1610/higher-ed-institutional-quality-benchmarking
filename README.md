# Higher Education Institutional Quality & Peer Benchmarking Platform

End-to-end relational analytics, Alteryx-equivalent ETL workflow design, statistical policy modeling, and executive benchmarking suite integrating **U.S. Department of Education College Scorecard (IPEDS)** student success, enrollment, and financial-aid metrics with **OpenAlex** university bibliometric citation datasets across **898 U.S. four-year institutions** (`7.9M+` undergraduate enrollment) and **10 Carnegie peer tiers**.

## Architecture Overview

```mermaid
flowchart LR
    A["College Scorecard API\n(898 U.S. 4-Yr Institutions)"] --> C["ETL & Crosswalk Engine\n(Python / Alteryx Workflow Spec)"]
    B["OpenAlex Bibliometrics API\n(599 U.S. Universities)"] --> C
    C --> D["Normalized SQLite Warehouse\n(dim_institution + 3 Fact Tables)"]
    D --> E["12 Automated QA & Parity Checks\n(100% Pass Rate)"]
    D --> F["SQL Benchmarking & OLS Policy Model\n(R² = 0.75, 5-Fold CV)"]
    F --> G["Tableau CSV Extracts, Excel Scorecard\n& Executive Policy Briefing"]
```

## Verified Public Datasets & Provenance

| Source | Scope | SHA-256 Checksum | Link |
| :--- | :--- | :--- | :--- |
| **U.S. Dept. of Education College Scorecard (IPEDS-linked)** | 898 four-year U.S. universities (`7.92M` undergraduate enrollment; retention, 6-yr graduation, Pell aid, net price, instructional spend, 10-yr earnings) | `7bbb5638a09ea13a014e47637954d005561f4907dca7728b64202e76eeb02317` | https://collegescorecard.ed.gov/data/ |
| **OpenAlex U.S. Higher Education Bibliometrics** | 599 U.S. universities (`397` crosswalk-linked to IPEDS UNITID; `6,749` yearly publication/citation series rows; `1.08B+` citations) | `72ddc483e943de2ae2cd8b4107e802865a0493b95e0d3850bf4daf30681816ea` | https://docs.openalex.org/api-entities/institutions |
| **Backup Public Dataset (NCES IPEDS / Urban Education Data Portal)** | Complete `HD`, `EFFY`, `SFA`, and `F1A/F2` institutional finance & enrollment tables | Documented for annual cycle refresh | https://nces.ed.gov/ipeds/datacenter/DataFiles.aspx |

## Validated Results

- **Relational Warehouse & QA Governance:** Reconciled **898 four-year universities** and **397 bibliometric university profiles** (`6,749` institution-year records) across **12/12 (`100%`) automated SQL and domain-bound checks** (zero duplicate UNITIDs, zero foreign-key violations, `99.2%` graduation coverage, `99.0%` retention coverage, `99.9%` Pell aid coverage).
- **Statistical Graduation-Driver Model (`n = 882` complete cases):** Multivariable OLS explains **75.5%** of cross-institution variance in 6-year graduation rates ($R^2 = 0.7545$, adjusted $R^2 = 0.7528$), cutting 5-fold cross-validated MAE from **15.20 pp** (national baseline) to **6.05 pp** (**60.2% error reduction**).
- **Actionable Policy Levers:** First-year full-time retention ($t = 20.05$) and instructional investment per FTE ($t = 8.82$) are the strongest modifiable levers — a **+5 pp** retention gain corresponds to **+3.62 pp** higher 6-year completion, and combining **+4 pp** retention with **+10%** instructional investment per FTE corresponds to **+3.46 pp** higher completion.

## Submodules & Enterprise Higher-Ed Extensions

- **[`student_success_advising_uat/`](./student_success_advising_uat/README.md) — Student Success Advising, CRM Case Routing & Automated UAT Suite:** Extends the national 898-institution warehouse with **4,424 verified undergraduate degree-progress records** (`17` academic programs across `5` advising units), structured [Functional Requirements, As-Is/To-Be Workflows & RBAC Specification](./student_success_advising_uat/docs/functional_requirements_and_process_flows.md), deterministic degree-audit early-alert scoring (**`0.9115` ROC-AUC**; **`3.04x` top-decile attrition lift** at **`97.51%` precision**), 6-queue CRM Case Management & Knowledge Base (`KB-101`–`KB-106`) routing (**`2,490` active cases**, **`6,218` TCPA/FERPA-compliant SMS & Email touchpoints**), and **`28/28` (`100%`) automated UAT & RBAC boundary assertions** (`0` unauthorized role leaks).
- **[`financial_aid_compliance_aws_bi/`](./financial_aid_compliance_aws_bi/README.md) — Financial Aid Compliance, AWS Cloud BI & Automated Reconciliation QA Suite:** Extends the platform with **Terraform** IaC modules (**Amazon S3** compliance lake, **Amazon MSK/Kafka**, **AWS Glue**, **Amazon Redshift Serverless**, **Amazon Athena**), **T-SQL/PL-SQL/Athena/Redshift-compatible SQL** compliance views, **Power BI** semantic model & **Excel** reporting, and **`16/16` (`100%`) automated pre-/post-implementation QA reconciliation checks (`0.00%` variance)** evaluated on **6,272 U.S. Title IV institutions** (**14.47M undergrads**, **25,088 Kafka disbursement & audit events**, **`0.9575` ROC-AUC** 3-year borrower default risk model, **`0.9503` ROC-AUC** earnings-threshold risk model, and **`3.53x` HCM2 anomaly enrichment**).

## Repository Structure

```text
higher-ed-institutional-quality-benchmarking/
├── README.md
├── data/raw/
│   ├── college_scorecard_4yr_us.json
│   └── openalex_us_universities.json
├── sql/
│   ├── schema.sql
│   └── peer_benchmarking_queries.sql
├── src/
│   └── etl_and_benchmarking.py
├── docs/
│   ├── alteryx_workflow_architecture.md
│   └── executive_briefing_memo.md
├── outputs/
│   ├── institutional_quality_scorecard.xlsx
│   ├── tableau_ready_peer_benchmarks.csv
│   ├── peer_tier_summary.csv
│   ├── policy_sensitivity_scenarios.csv
│   └── validation_report.json
├── student_success_advising_uat/
│   ├── README.md
│   ├── run_advising_uat.py
│   ├── data/uci_student_dropout_academic_success.csv
│   ├── docs/functional_requirements_and_process_flows.md
│   ├── sql/
│   └── outputs/
├── financial_aid_compliance_aws_bi/
│   ├── README.md
│   ├── run_pipeline.py
│   ├── terraform/
│   ├── sql/
│   ├── docs/powerbi_semantic_model.md
│   ├── outputs/
│   └── tests/test_financial_aid_compliance.py
└── tests/
    ├── test_benchmarking.py
    └── test_student_success_advising_uat.py
```

## Quick Start

```bash
PYTHONPATH=. python3 src/etl_and_benchmarking.py
PYTHONPATH=. python3 student_success_advising_uat/run_advising_uat.py
PYTHONPATH=. python3 financial_aid_compliance_aws_bi/run_pipeline.py
PYTHONPATH=. python3 -m unittest discover -v
```

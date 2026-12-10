# Student Success Advising, CRM Case Management Routing & Automated UAT Suite

Business requirements specification, current-state vs. future-state workflow analysis, relational SQLite warehouse, deterministic CRM Case Management routing & multi-channel SMS/Email outreach engine, Role-Based Access Control (RBAC) security governance, and **28-check automated User Acceptance Testing (UAT) suite** evaluated on **4,424 verified undergraduate enrollment & degree-progress records** alongside **898 U.S. four-year institutions** (`7.92M` undergraduate enrollment across `10` Carnegie peer tiers).

## Architecture Overview

```mermaid
flowchart LR
    A["UCI Undergraduate Cohort\n(4,424 Students, 17 Programs)"] --> C["Degree-Audit Early-Alert Engine\n(Rule Score AUC = 0.9115;\n5-Fold CV Logistic AUC = 0.9128)"]
    B["IPEDS / College Scorecard\n(898 U.S. 4-Yr Universities)"] --> D["Normalized SQLite Warehouse\n(6 Relational Governance Tables)"]
    C --> D
    D --> E["6-Rule CRM Case Router\n(2,490 Active Cases, KB-101..106,\n24h / 48h / 120h SLAs)"]
    E --> F["TCPA & FERPA Outreach Engine\n(6,218 SMS & Email Touchpoints;\n0 Unconsented or Unredacted SMS)"]
    D --> G["28 Automated UAT Assertions\n& 18 RBAC Security Probes\n(100% Pass, 0 Leaks)"]
```

## Verified Public Datasets & SHA-256 Provenance

| Dataset | Scope | SHA-256 Checksum | Source Link |
| :--- | :--- | :--- | :--- |
| **UCI Higher Education Student Retention & Academic Success (ID 697)** | `4,424` undergraduate enrollment, Term 1 & Term 2 curricular credit progress, bursar hold, scholarship, accommodation, international status, and degree outcome rows across `17` academic programs (`5` advising units) | `3ef126de5cefff26eb11fbb4237f1a1401cb64b488e2f1d598c23cedeb4c45ae` *(CSV)* / `e90e55fd65ec462ae283ebeb2cca409319e3460ed898d8754f62fb35cc83a65d` *(ZIP)* | https://archive.ics.uci.edu/static/public/697/predict+students+dropout+and+academic+success.zip |
| **U.S. Dept. of Education College Scorecard (IPEDS 4-Year Benchmark)** | `898` U.S. four-year universities (`7,916,342` undergraduate enrollment) aggregated across `10` Carnegie peer tiers (also serves as offline cohort fallback) | `7bbb5638a09ea13a014e47637954d005561f4907dca7728b64202e76eeb02317` | https://collegescorecard.ed.gov/data/ |

## Validated Analytical, CRM Routing & UAT Governance Results

- **Early-Alert Retention Risk Concentration (`n = 4,424` students, `32.12%` baseline attrition):**
  - The interpretable `0–100` BA Degree-Audit Functional Rule Engine achieves **ROC-AUC = `0.9115`**, matching out-of-fold **5-fold stratified cross-validated L2 Logistic Regression (`ROC-AUC = 0.9128`, `0.0013` gap)** while preserving 100% deterministic advisor explainability.
  - **Top-Decile Early-Alert Cohort (`n = 442`):** Captures **97.51%** actual attrition (**`3.04x` precision lift** over cohort baseline).
  - **Critical (`>=65`, `n = 714`) & High (`40–64.99`, `n = 481`) Tiers:** Together flag `1,195` students (`27.01%` of cohort) capturing `1,020` of `1,421` observed dropouts (**`71.78%` sensitivity / recall** at **`85.36%` precision**, **`2.66x` lift**), whereas the **Low-Risk Tier (`n = 2,372`, `53.62%` of cohort)** exhibits just **`6.07%`** attrition.
- **Deterministic Salesforce-Compatible Case Routing & Knowledge Base Integration:**
  - Triages **`2,490` active advising cases** (capturing **`93.10%`** of all historical dropouts while suppressing **`1,934`** on-track low-risk records from alert noise) across **`6` specialist queues** and **`6` contextual Knowledge Base guides (`KB-101`–`KB-106`)**:
    - `P1_CRITICAL` (`24h` SLA): **`942` cases** (including `528/528` past-due tuition holds).
    - `P2_HIGH` (`48h` SLA): **`712` cases**.
    - `P3_STANDARD` (`120h` SLA): **`836` cases**.
- **TCPA & FERPA Multi-Channel Outreach Compliance:**
  - Schedules **`6,218` compliant touchpoints** (**`3,455` SMS** + **`2,763` Email/Portal notices**) inside daytime local windows (`09:00-18:00`), enforcing **`0` unconsented SMS dispatches** across `416` SMS-opted-out cases (`100%` routed to Email fallback), **`0` FERPA cleartext sensitive-term leaks** across all `3,455` SMS bodies, and **`100%` (`1,654/1,654`) 48-hour escalation coverage** across `P1` and `P2` cases.
- **Automated UAT & RBAC Security Matrix Verification:**
  - Passes **`28/28` (`100.0%`) automated UAT assertions** (`UAT-01`–`UAT-28`) and **`18/18` RBAC boundary & FERPA field-masking security probes** (`11` unauthorized cross-unit, PII, bulk-SMS, and privilege-escalation probes blocked; **`0` unauthorized role leaks**) across **`36` explicit RBAC rules** (`Advisor`, `Academic_Unit_Lead`, `System_Admin`, `Read_Only_Analyst` x `9` protected operations).

## Cohort Risk Tier Summary

| Risk Tier | Students | Cohort Share | Observed Dropouts | Attrition Rate | Lift vs. Baseline | Mean Rule Score | Mean Term 2 Credit Approval |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Critical (`>=65`)** | 714 | 16.14% | 670 | **93.84%** | **2.92x** | 79.72 | 3.62% |
| **High (`40–64.99`)** | 481 | 10.87% | 350 | **72.77%** | **2.27x** | 51.68 | 38.91% |
| **Moderate (`20–39.99`)** | 857 | 19.37% | 257 | **29.99%** | **0.93x** | 29.86 | 64.98% |
| **Low (`<20`)** | 2,372 | 53.62% | 144 | **6.07%** | **0.19x** | 7.97 | 94.50% |

## Submodule Structure

```text
student_success_advising_uat/
├── README.md
├── __init__.py
├── run_advising_uat.py
├── data/
│   └── uci_student_dropout_academic_success.csv
├── docs/
│   └── functional_requirements_and_process_flows.md
├── sql/
│   ├── advising_uat_schema.sql
│   └── advising_analytical_queries.sql
└── outputs/
    ├── uat_validation_report.json
    ├── cohort_risk_tier_summary.csv
    ├── case_queue_workload_summary.csv
    ├── academic_unit_advising_summary.csv
    ├── rbac_permission_matrix_audit.csv
    └── national_carnegie_retention_context.csv
```

## Quick Start

```bash
PYTHONPATH=. python3 student_success_advising_uat/run_advising_uat.py
PYTHONPATH=. python3 -m unittest discover -v
```

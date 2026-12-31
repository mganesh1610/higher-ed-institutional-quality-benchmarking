# Power BI Semantic Model & Excel BI Integration Specification

## 1. Enterprise Cloud BI Architecture

This semantic model serves Title IV financial aid compliance reporting, Pell/Federal Loan disbursement monitoring, and automated pre-/post-implementation reconciliation audits directly on top of the **Amazon Redshift Serverless** compliance warehouse and **Amazon Athena** workgroup provisioned by [`terraform/main.tf`](../terraform/main.tf).

```mermaid
erDiagram
    dim_title4_institution ||--|| fact_title4_disbursement_compliance : "unitid (1:1)"
    dim_title4_institution ||--|| fact_compliance_risk_scores : "unitid (1:1)"
    dim_title4_institution ||--o{ kafka_disbursement_event_ledger : "unitid (1:4 topics)"
    dim_title4_institution {
        int unitid PK
        string opeid6
        string control_sector
        string institution_level
        string state_code
        int hcm2_flag
    }
    fact_title4_disbursement_compliance {
        int unitid PK
        bigint ugds_enrollment
        bigint est_pell_recipients
        bigint est_federal_loan_recipients
        double est_cohort_debt_volume_usd
        double bbrr3_default_rate
        double gt_threshold_p6_rate
        double debt_to_earnings_annual_pct
        double completion_150_rate
    }
    fact_compliance_risk_scores {
        int unitid PK
        double default_risk_prob_cv
        double earnings_risk_prob_cv
        double isolation_anomaly_score
        int isolation_anomaly_flag
        string composite_ml_priority_tier
    }
    kafka_disbursement_event_ledger {
        string event_id PK
        string event_topic
        int kafka_partition
        bigint kafka_offset
        int unitid FK
        string payload_sha256
    }
```

## 2. Verified Live Production Scale (Synchronized With `validation_summary.json`)

| Semantic Layer Metric | Verified Production Value |
| :--- | ---: |
| **Title IV Institutions Modeled** | `6,272` across `59` states/territories |
| **Undergraduate Degree-Seeking Enrollment** | `14,468,100` |
| **Estimated Pell Grant Recipients** | `5,288,488` (`36.55%` weighted share) |
| **Estimated Federal Loan Recipients** | `4,222,539` (`29.19%` weighted share) |
| **Federal Borrower Cohort Debt Volume** | `$194,947,512,396.00` |
| **Amazon MSK / Kafka Events Reconciled** | `25,088` across `4` topics x `6` partitions |
| **Automated Pre-/Post-Implementation QA Gate** | `16/16` (`100.0%` pass; `0.0` max variance) |
| **ML Default & Earnings Risk Benchmark** | Default Risk ROC-AUC = `0.9575` / Earnings Risk ROC-AUC = `0.9503` |

## 3. Storage Modes, Incremental Refresh & Connectivity

- **Primary Warehouse Connector (Power BI Service):** Amazon Redshift Serverless (`compliance_dw` schema via OAuth/IAM or Secrets Manager gateway) using **Import Mode** for core star-schema dimensions/facts (`dim_title4_institution`, `fact_title4_disbursement_compliance`, `fact_compliance_risk_scores`) paired with **DirectQuery** to **Amazon Athena** (`title4_finaid_bi_prod_title4_db.bronze_kafka_disbursement_events`) for drill-through Kafka offset forensics.
- **Incremental Refresh Policy (`kafka_disbursement_event_ledger`):** Partitioned by `event_date` (`RangeStart` / `RangeEnd` Power Query parameters) retaining 24 months hot in Import memory and 7 years archived in S3 Bronze Glacier Instant Retrieval per federal Title IV audit retention rules.
- **Excel Executive Reporting Integration:** Analysts connect via **Excel Power Query (ODBC / Athena Simba Driver or Redshift Connector)** or consume the pre-reconciled workbook [`outputs/title4_compliance_executive_report.xlsx`](../outputs/title4_compliance_executive_report.xlsx) containing `Sector_Compliance`, `State_Title4_Scorecard`, `Kafka_Topic_Audit`, and `QA_Reconciliation_Log`.

## 4. Core DAX Measures (Power BI Semantic Model)

```dax
-- Enrollment-Weighted Pell Grant Coverage %
Weighted Pell Coverage % =
DIVIDE(
    SUM(fact_title4_disbursement_compliance[est_pell_recipients]),
    SUM(fact_title4_disbursement_compliance[ugds_enrollment]),
    0
)

-- Enrollment-Weighted Federal Loan Coverage %
Weighted Federal Loan Coverage % =
DIVIDE(
    SUM(fact_title4_disbursement_compliance[est_federal_loan_recipients]),
    SUM(fact_title4_disbursement_compliance[ugds_enrollment]),
    0
)

-- Title IV Regulatory Compliance Rate %
Title IV Compliant Institution Share % =
DIVIDE(
    CALCULATE(
        COUNTROWS(vw_title4_institution_compliance_scorecard),
        vw_title4_institution_compliance_scorecard[compliance_risk_tier] = "Compliant"
    ),
    COUNTROWS(vw_title4_institution_compliance_scorecard),
    0
)

-- Critical Oversight & Elevated Risk Exposure Count
High-Risk Title IV Institutions =
CALCULATE(
    COUNTROWS(vw_title4_institution_compliance_scorecard),
    vw_title4_institution_compliance_scorecard[compliance_risk_tier]
        IN { "Critical Oversight", "Elevated Risk" }
)

-- Federal Financial Value Transparency (Debt-to-Earnings > 8%) Breach Rate
DTE Breach Rate % =
DIVIDE(
    SUM(vw_title4_institution_compliance_scorecard[flag_debt_to_earnings_breach]),
    CALCULATE(
        COUNTROWS(vw_title4_institution_compliance_scorecard),
        NOT ISBLANK(vw_title4_institution_compliance_scorecard[debt_to_earnings_annual_pct])
    ),
    0
)

-- Pre/Post Implementation QA Gate Parity Status
QA Reconciliation Max Variance =
MAX(qa_reconciliation_audit_log[variance_value])
```

## 5. Row-Level Security (RLS) & Audit Governance

| Power BI Role | DAX Filter Expression | Intended Audience |
| :--- | :--- | :--- |
| `Sector_Compliance_Analyst` | `dim_title4_institution[control_sector] = LOOKUPVALUE(sec_user_entitlements[control_sector], sec_user_entitlements[upn], USERPRINCIPALNAME())` | Sector-scoped compliance reviewers |
| `State_HigherEd_Auditor` | `dim_title4_institution[state_code] = LOOKUPVALUE(sec_user_entitlements[state_code], sec_user_entitlements[upn], USERPRINCIPALNAME())` | State financial aid audit boards |
| `Title4_Compliance_Officer` | `TRUE()` (full anonymized national access across all 59 jurisdictions) | Enterprise compliance & QA leads |

All BI extracts intentionally omit institution name strings and student PII, keying strictly on federal `UNITID` and `OPEID6` institutional codes for clean auditability.

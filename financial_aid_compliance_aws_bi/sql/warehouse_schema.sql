-- ============================================================================
-- Local DuckDB Compliance Warehouse Schema (Mirrors Redshift & Athena DDL)
-- Executed directly by financial_aid_compliance_aws_bi/run_pipeline.py
-- ============================================================================

DROP VIEW IF EXISTS vw_compliance_risk_watchlist;
DROP VIEW IF EXISTS vw_kafka_topic_partition_audit;
DROP VIEW IF EXISTS vw_state_title4_scorecard;
DROP VIEW IF EXISTS vw_sector_compliance_summary;
DROP VIEW IF EXISTS vw_title4_institution_compliance_scorecard;

DROP TABLE IF EXISTS qa_reconciliation_audit_log;
DROP TABLE IF EXISTS fact_compliance_risk_scores;
DROP TABLE IF EXISTS kafka_disbursement_event_ledger;
DROP TABLE IF EXISTS fact_title4_disbursement_compliance;
DROP TABLE IF EXISTS dim_title4_institution;

CREATE TABLE dim_title4_institution (
    unitid                  INTEGER     PRIMARY KEY,
    opeid                   VARCHAR,
    opeid6                  VARCHAR,
    control_code            INTEGER     NOT NULL,
    control_sector          VARCHAR     NOT NULL,
    iclevel_code            INTEGER     NOT NULL,
    institution_level       VARCHAR     NOT NULL,
    highest_degree_code     INTEGER,
    predominant_degree_code INTEGER,
    region_code             INTEGER,
    state_code              VARCHAR     NOT NULL,
    main_campus_flag        INTEGER     NOT NULL,
    curroper_flag           INTEGER     NOT NULL,
    hcm2_flag               INTEGER     NOT NULL,
    open_admissions_flag    INTEGER,
    t4_approval_date        VARCHAR
);

CREATE TABLE fact_title4_disbursement_compliance (
    unitid                          INTEGER PRIMARY KEY,
    ugds_enrollment                 BIGINT  NOT NULL,
    pct_pell                        DOUBLE,
    pct_federal_loan                DOUBLE,
    ftft_pell_rate                  DOUBLE,
    ftft_loan_rate                  DOUBLE,
    est_pell_recipients             BIGINT  NOT NULL,
    est_federal_loan_recipients     BIGINT  NOT NULL,
    title4_ft_cohort_n              BIGINT  NOT NULL,
    avg_net_price_usd               DOUBLE,
    cost_of_attendance_usd          DOUBLE,
    est_grant_aid_discount_usd      DOUBLE,
    tuition_rev_per_fte_usd         DOUBLE,
    instructional_exp_per_fte_usd   DOUBLE,
    instructional_to_tuition_ratio  DOUBLE,
    completion_150_rate             DOUBLE,
    retention_ft_rate               DOUBLE,
    median_debt_usd                 DOUBLE,
    grad_median_debt_usd            DOUBLE,
    grad_monthly_pmt_10yr_usd       DOUBLE,
    wdraw_median_debt_usd           DOUBLE,
    debt_cohort_n                   BIGINT  NOT NULL,
    est_cohort_debt_volume_usd      DOUBLE  NOT NULL,
    cdr2_official_rate              DOUBLE,
    cdr3_official_rate              DOUBLE,
    bbrr2_default_rate              DOUBLE,
    bbrr3_default_rate              DOUBLE,
    bbrr3_making_progress_rate      DOUBLE,
    median_earnings_6yr_usd         DOUBLE,
    median_earnings_10yr_usd        DOUBLE,
    gt_threshold_p6_rate            DOUBLE,
    gt_threshold_p10_rate           DOUBLE,
    debt_to_earnings_annual_pct     DOUBLE,
    avg_faculty_salary_usd          DOUBLE
);

CREATE TABLE kafka_disbursement_event_ledger (
    event_id                VARCHAR PRIMARY KEY,
    event_ts_utc            VARCHAR NOT NULL,
    event_topic             VARCHAR NOT NULL,
    kafka_partition         INTEGER NOT NULL,
    kafka_offset            BIGINT  NOT NULL,
    unitid                  INTEGER NOT NULL,
    opeid6                  VARCHAR,
    control_sector          VARCHAR NOT NULL,
    state_code              VARCHAR NOT NULL,
    schema_version          VARCHAR NOT NULL,
    est_pell_recipients     BIGINT  NOT NULL,
    est_loan_recipients     BIGINT  NOT NULL,
    est_debt_volume_usd     DOUBLE  NOT NULL,
    payload_sha256          VARCHAR NOT NULL
);

CREATE TABLE fact_compliance_risk_scores (
    unitid                      INTEGER PRIMARY KEY,
    default_risk_prob_cv        DOUBLE,
    earnings_risk_prob_cv       DOUBLE,
    isolation_anomaly_score     DOUBLE,
    isolation_anomaly_flag      INTEGER NOT NULL,
    composite_ml_priority_tier  VARCHAR NOT NULL
);

CREATE TABLE qa_reconciliation_audit_log (
    check_id        VARCHAR PRIMARY KEY,
    phase           VARCHAR NOT NULL,
    check_name      VARCHAR NOT NULL,
    status          VARCHAR NOT NULL,
    expected_value  VARCHAR NOT NULL,
    observed_value  VARCHAR NOT NULL,
    variance_value  DOUBLE  NOT NULL,
    rule_summary    VARCHAR NOT NULL,
    executed_at_utc VARCHAR NOT NULL
);

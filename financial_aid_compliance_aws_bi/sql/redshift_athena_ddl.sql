-- ============================================================================
-- Amazon Redshift & Amazon Athena Reference DDL
-- Domain: U.S. Higher Education Title IV Financial Aid Compliance & Cloud BI
-- ============================================================================

-- ----------------------------------------------------------------------------
-- PART A: Amazon Athena External Tables (Parquet on S3 Compliance Data Lake)
-- ----------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS title4_finaid_bi_prod_title4_db.bronze_kafka_disbursement_events (
    event_id                STRING,
    event_ts_utc            STRING,
    unitid                  INT,
    opeid6                  STRING,
    control_sector          STRING,
    state_code              STRING,
    kafka_partition         INT,
    kafka_offset            BIGINT,
    schema_version          STRING,
    est_pell_recipients     BIGINT,
    est_loan_recipients     BIGINT,
    est_debt_volume_usd     DOUBLE,
    payload_sha256          STRING,
    payload_json            STRING
)
PARTITIONED BY (
    event_topic             STRING,
    event_date              STRING
)
STORED AS PARQUET
LOCATION 's3://title4-finaid-bi-prod-lake/bronze/kafka/'
TBLPROPERTIES (
    'parquet.compress' = 'SNAPPY',
    'projection.enabled' = 'true',
    'projection.event_topic.type' = 'enum',
    'projection.event_topic.values' = 'title4.disbursement.pell,title4.disbursement.federal_loan,title4.compliance.repayment_audit,title4.compliance.completion_sap'
);

CREATE EXTERNAL TABLE IF NOT EXISTS title4_finaid_bi_prod_title4_db.gold_fact_title4_compliance (
    unitid                          INT,
    opeid                           STRING,
    opeid6                          STRING,
    state_code                      STRING,
    institution_level               STRING,
    ugds_enrollment                 BIGINT,
    pct_pell                        DOUBLE,
    pct_federal_loan                DOUBLE,
    ftft_pell_rate                  DOUBLE,
    ftft_loan_rate                  DOUBLE,
    est_pell_recipients             BIGINT,
    est_federal_loan_recipients     BIGINT,
    title4_ft_cohort_n              BIGINT,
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
    debt_cohort_n                   BIGINT,
    est_cohort_debt_volume_usd      DOUBLE,
    cdr3_official_rate              DOUBLE,
    bbrr3_default_rate              DOUBLE,
    bbrr3_making_progress_rate      DOUBLE,
    median_earnings_6yr_usd         DOUBLE,
    median_earnings_10yr_usd        DOUBLE,
    gt_threshold_p6_rate            DOUBLE,
    debt_to_earnings_annual_pct     DOUBLE,
    hcm2_flag                       INT,
    curroper_flag                   INT,
    compliance_risk_tier            STRING
)
PARTITIONED BY (
    control_sector                  STRING
)
STORED AS PARQUET
LOCATION 's3://title4-finaid-bi-prod-lake/gold/title4_compliance/'
TBLPROPERTIES ('parquet.compress' = 'SNAPPY');


-- ----------------------------------------------------------------------------
-- PART B: Amazon Redshift Serverless Compliance Warehouse DDL
-- ----------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS compliance_dw;

CREATE TABLE IF NOT EXISTS compliance_dw.dim_title4_institution (
    unitid                  INTEGER       NOT NULL PRIMARY KEY,
    opeid                   VARCHAR(16),
    opeid6                  VARCHAR(12),
    control_code            SMALLINT      NOT NULL,
    control_sector          VARCHAR(32)   NOT NULL,
    iclevel_code            SMALLINT      NOT NULL,
    institution_level       VARCHAR(32)   NOT NULL,
    highest_degree_code     SMALLINT,
    predominant_degree_code SMALLINT,
    region_code             SMALLINT,
    state_code              VARCHAR(4)    NOT NULL,
    main_campus_flag        SMALLINT      NOT NULL,
    curroper_flag           SMALLINT      NOT NULL,
    hcm2_flag               SMALLINT      NOT NULL,
    open_admissions_flag    SMALLINT,
    t4_approval_date        VARCHAR(24)
)
DISTSTYLE ALL
SORTKEY (control_sector, state_code, unitid);

CREATE TABLE IF NOT EXISTS compliance_dw.fact_title4_disbursement_compliance (
    unitid                          INTEGER        NOT NULL PRIMARY KEY,
    ugds_enrollment                 BIGINT         NOT NULL,
    pct_pell                        DOUBLE PRECISION,
    pct_federal_loan                DOUBLE PRECISION,
    ftft_pell_rate                  DOUBLE PRECISION,
    ftft_loan_rate                  DOUBLE PRECISION,
    est_pell_recipients             BIGINT         NOT NULL,
    est_federal_loan_recipients     BIGINT         NOT NULL,
    title4_ft_cohort_n              BIGINT         NOT NULL,
    avg_net_price_usd               DOUBLE PRECISION,
    cost_of_attendance_usd          DOUBLE PRECISION,
    est_grant_aid_discount_usd      DOUBLE PRECISION,
    tuition_rev_per_fte_usd         DOUBLE PRECISION,
    instructional_exp_per_fte_usd   DOUBLE PRECISION,
    instructional_to_tuition_ratio  DOUBLE PRECISION,
    completion_150_rate             DOUBLE PRECISION,
    retention_ft_rate               DOUBLE PRECISION,
    median_debt_usd                 DOUBLE PRECISION,
    grad_median_debt_usd            DOUBLE PRECISION,
    grad_monthly_pmt_10yr_usd       DOUBLE PRECISION,
    wdraw_median_debt_usd           DOUBLE PRECISION,
    debt_cohort_n                   BIGINT         NOT NULL,
    est_cohort_debt_volume_usd      DOUBLE PRECISION NOT NULL,
    cdr2_official_rate              DOUBLE PRECISION,
    cdr3_official_rate              DOUBLE PRECISION,
    bbrr2_default_rate              DOUBLE PRECISION,
    bbrr3_default_rate              DOUBLE PRECISION,
    bbrr3_making_progress_rate      DOUBLE PRECISION,
    median_earnings_6yr_usd         DOUBLE PRECISION,
    median_earnings_10yr_usd        DOUBLE PRECISION,
    gt_threshold_p6_rate            DOUBLE PRECISION,
    gt_threshold_p10_rate           DOUBLE PRECISION,
    debt_to_earnings_annual_pct     DOUBLE PRECISION,
    avg_faculty_salary_usd          DOUBLE PRECISION
)
DISTSTYLE KEY
DISTKEY (unitid)
COMPOUND SORTKEY (unitid);

CREATE TABLE IF NOT EXISTS compliance_dw.kafka_disbursement_event_ledger (
    event_id                VARCHAR(64)    NOT NULL PRIMARY KEY,
    event_ts_utc            VARCHAR(32)    NOT NULL,
    event_topic             VARCHAR(64)    NOT NULL,
    kafka_partition         SMALLINT       NOT NULL,
    kafka_offset            BIGINT         NOT NULL,
    unitid                  INTEGER        NOT NULL,
    opeid6                  VARCHAR(12),
    control_sector          VARCHAR(32)    NOT NULL,
    state_code              VARCHAR(4)     NOT NULL,
    schema_version          VARCHAR(16)    NOT NULL,
    est_pell_recipients     BIGINT         NOT NULL,
    est_loan_recipients     BIGINT         NOT NULL,
    est_debt_volume_usd     DOUBLE PRECISION NOT NULL,
    payload_sha256          VARCHAR(64)    NOT NULL
)
DISTSTYLE KEY
DISTKEY (unitid)
COMPOUND SORTKEY (event_topic, kafka_partition, kafka_offset);

CREATE TABLE IF NOT EXISTS compliance_dw.fact_compliance_risk_scores (
    unitid                      INTEGER          NOT NULL PRIMARY KEY,
    default_risk_prob_cv        DOUBLE PRECISION,
    earnings_risk_prob_cv       DOUBLE PRECISION,
    isolation_anomaly_score     DOUBLE PRECISION,
    isolation_anomaly_flag      SMALLINT         NOT NULL,
    composite_ml_priority_tier  VARCHAR(24)      NOT NULL
)
DISTSTYLE KEY
DISTKEY (unitid);

CREATE TABLE IF NOT EXISTS compliance_dw.qa_reconciliation_audit_log (
    check_id        VARCHAR(24)    NOT NULL PRIMARY KEY,
    phase           VARCHAR(32)    NOT NULL,
    check_name      VARCHAR(128)   NOT NULL,
    status          VARCHAR(16)    NOT NULL,
    expected_value  VARCHAR(64)    NOT NULL,
    observed_value  VARCHAR(64)    NOT NULL,
    variance_value  DOUBLE PRECISION NOT NULL,
    rule_summary    VARCHAR(256)   NOT NULL,
    executed_at_utc VARCHAR(32)    NOT NULL
)
DISTSTYLE ALL;

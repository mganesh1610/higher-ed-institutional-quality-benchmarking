-- ============================================================================
-- Financial Aid Compliance Views (ANSI SQL; T-SQL / PL-SQL / Athena / Redshift)
--
-- Cross-Engine Portability Notes:
--   * DuckDB / Amazon Athena / Amazon Redshift / Oracle PL-SQL:
--       CREATE OR REPLACE VIEW <view_name> AS ...
--   * Microsoft SQL Server (T-SQL):
--       Replace "CREATE OR REPLACE VIEW" with "CREATE OR ALTER VIEW"
--   * All null-handling uses ANSI COALESCE and NULLIF (supported identically
--     in T-SQL, PL/SQL, Redshift, Athena/Trino, and DuckDB).
-- ============================================================================

-- 1. Institution-Level Title IV Compliance Scorecard View
CREATE OR REPLACE VIEW vw_title4_institution_compliance_scorecard AS
WITH base_flags AS (
    SELECT
        d.unitid,
        d.opeid,
        d.opeid6,
        d.control_sector,
        d.institution_level,
        d.state_code,
        d.region_code,
        d.curroper_flag,
        d.hcm2_flag,
        f.ugds_enrollment,
        f.pct_pell,
        f.pct_federal_loan,
        f.est_pell_recipients,
        f.est_federal_loan_recipients,
        f.title4_ft_cohort_n,
        f.avg_net_price_usd,
        f.cost_of_attendance_usd,
        f.est_grant_aid_discount_usd,
        f.tuition_rev_per_fte_usd,
        f.instructional_exp_per_fte_usd,
        f.instructional_to_tuition_ratio,
        f.completion_150_rate,
        f.retention_ft_rate,
        f.median_debt_usd,
        f.grad_median_debt_usd,
        f.grad_monthly_pmt_10yr_usd,
        f.debt_cohort_n,
        f.est_cohort_debt_volume_usd,
        f.cdr3_official_rate,
        f.bbrr3_default_rate,
        f.bbrr3_making_progress_rate,
        f.median_earnings_6yr_usd,
        f.median_earnings_10yr_usd,
        f.gt_threshold_p6_rate,
        f.debt_to_earnings_annual_pct,
        CASE WHEN d.hcm2_flag = 1 THEN 1 ELSE 0 END AS flag_hcm2_oversight,
        CASE WHEN f.bbrr3_default_rate IS NOT NULL AND f.bbrr3_default_rate >= 0.15 THEN 1 ELSE 0 END AS flag_high_borrower_default,
        CASE WHEN f.gt_threshold_p6_rate IS NOT NULL AND f.gt_threshold_p6_rate < 0.50 THEN 1 ELSE 0 END AS flag_earnings_threshold_fail,
        CASE WHEN f.debt_to_earnings_annual_pct IS NOT NULL AND f.debt_to_earnings_annual_pct > 8.0 THEN 1 ELSE 0 END AS flag_debt_to_earnings_breach,
        CASE WHEN f.completion_150_rate IS NOT NULL AND f.completion_150_rate < 0.25 THEN 1 ELSE 0 END AS flag_low_completion_integrity,
        CASE WHEN f.instructional_to_tuition_ratio IS NOT NULL AND f.instructional_to_tuition_ratio < 0.25 THEN 1 ELSE 0 END AS flag_low_instructional_ratio
    FROM dim_title4_institution AS d
    INNER JOIN fact_title4_disbursement_compliance AS f
        ON d.unitid = f.unitid
),
scored AS (
    SELECT
        b.*,
        (
            b.flag_hcm2_oversight
            + b.flag_high_borrower_default
            + b.flag_earnings_threshold_fail
            + b.flag_debt_to_earnings_breach
            + b.flag_low_completion_integrity
            + b.flag_low_instructional_ratio
        ) AS compliance_breach_count
    FROM base_flags AS b
)
SELECT
    s.*,
    CASE
        WHEN s.flag_hcm2_oversight = 1
             OR (s.flag_high_borrower_default = 1 AND s.flag_earnings_threshold_fail = 1)
             OR s.compliance_breach_count >= 3
            THEN 'Critical Oversight'
        WHEN s.compliance_breach_count = 2
             OR (s.bbrr3_default_rate IS NOT NULL AND s.bbrr3_default_rate >= 0.20)
            THEN 'Elevated Risk'
        WHEN s.compliance_breach_count = 1
            THEN 'Watchlist'
        ELSE 'Compliant'
    END AS compliance_risk_tier
FROM scored AS s;


-- 2. Sector & Institutional-Level Executive Compliance Rollup View
CREATE OR REPLACE VIEW vw_sector_compliance_summary AS
SELECT
    control_sector,
    institution_level,
    COUNT(*) AS institution_count,
    SUM(ugds_enrollment) AS total_ugds_enrollment,
    SUM(est_pell_recipients) AS total_est_pell_recipients,
    SUM(est_federal_loan_recipients) AS total_est_loan_recipients,
    ROUND(SUM(est_cohort_debt_volume_usd), 2) AS total_est_debt_volume_usd,
    ROUND(AVG(pct_pell) * 100.0, 2) AS avg_pell_rate_pct,
    ROUND(AVG(pct_federal_loan) * 100.0, 2) AS avg_federal_loan_rate_pct,
    ROUND(AVG(completion_150_rate) * 100.0, 2) AS avg_completion_150_pct,
    ROUND(AVG(retention_ft_rate) * 100.0, 2) AS avg_retention_ft_pct,
    ROUND(AVG(bbrr3_default_rate) * 100.0, 2) AS avg_3yr_borrower_default_pct,
    ROUND(AVG(debt_to_earnings_annual_pct), 2) AS avg_debt_to_earnings_pct,
    SUM(flag_hcm2_oversight) AS hcm2_institutions,
    SUM(flag_high_borrower_default) AS high_default_institutions,
    SUM(flag_earnings_threshold_fail) AS earnings_threshold_fail_count,
    SUM(flag_debt_to_earnings_breach) AS dte_breach_count,
    SUM(CASE WHEN compliance_risk_tier = 'Critical Oversight' THEN 1 ELSE 0 END) AS critical_oversight_count,
    SUM(CASE WHEN compliance_risk_tier = 'Elevated Risk' THEN 1 ELSE 0 END) AS elevated_risk_count,
    SUM(CASE WHEN compliance_risk_tier = 'Watchlist' THEN 1 ELSE 0 END) AS watchlist_count,
    SUM(CASE WHEN compliance_risk_tier = 'Compliant' THEN 1 ELSE 0 END) AS compliant_count
FROM vw_title4_institution_compliance_scorecard
GROUP BY control_sector, institution_level
ORDER BY total_ugds_enrollment DESC, control_sector, institution_level;


-- 3. State & Territory Geographic Scorecard View (Power BI Map & Excel Pivot Ready)
CREATE OR REPLACE VIEW vw_state_title4_scorecard AS
SELECT
    state_code,
    COUNT(*) AS institution_count,
    SUM(ugds_enrollment) AS total_ugds_enrollment,
    SUM(est_pell_recipients) AS total_est_pell_recipients,
    SUM(est_federal_loan_recipients) AS total_est_loan_recipients,
    ROUND(SUM(est_cohort_debt_volume_usd), 2) AS total_est_debt_volume_usd,
    ROUND(
        100.0 * SUM(est_pell_recipients) / NULLIF(SUM(ugds_enrollment), 0),
        2
    ) AS weighted_pell_coverage_pct,
    ROUND(
        100.0 * SUM(est_federal_loan_recipients) / NULLIF(SUM(ugds_enrollment), 0),
        2
    ) AS weighted_loan_coverage_pct,
    ROUND(AVG(bbrr3_default_rate) * 100.0, 2) AS avg_3yr_borrower_default_pct,
    ROUND(AVG(completion_150_rate) * 100.0, 2) AS avg_completion_150_pct,
    SUM(flag_hcm2_oversight) AS hcm2_institutions,
    SUM(CASE WHEN compliance_risk_tier IN ('Critical Oversight', 'Elevated Risk') THEN 1 ELSE 0 END) AS high_risk_institutions,
    ROUND(
        100.0 * SUM(CASE WHEN compliance_risk_tier = 'Compliant' THEN 1 ELSE 0 END)
        / NULLIF(COUNT(*), 0),
        2
    ) AS compliant_share_pct
FROM vw_title4_institution_compliance_scorecard
GROUP BY state_code
ORDER BY total_ugds_enrollment DESC, state_code;


-- 4. Amazon MSK / Kafka Topic & Partition Ingestion Audit View
CREATE OR REPLACE VIEW vw_kafka_topic_partition_audit AS
SELECT
    event_topic,
    kafka_partition,
    COUNT(*) AS event_count,
    COUNT(DISTINCT unitid) AS distinct_institutions,
    MIN(kafka_offset) AS min_offset,
    MAX(kafka_offset) AS max_offset,
    SUM(est_pell_recipients) AS topic_pell_recipients,
    SUM(est_loan_recipients) AS topic_loan_recipients,
    ROUND(SUM(est_debt_volume_usd), 2) AS topic_debt_volume_usd
FROM kafka_disbursement_event_ledger
GROUP BY event_topic, kafka_partition
ORDER BY event_topic, kafka_partition;


-- 5. Integrated Compliance & ML Risk Priority Watchlist (Anonymized by UNITID/OPEID6)
CREATE OR REPLACE VIEW vw_compliance_risk_watchlist AS
SELECT
    v.unitid,
    v.opeid6,
    v.control_sector,
    v.institution_level,
    v.state_code,
    v.ugds_enrollment,
    v.est_pell_recipients,
    v.est_federal_loan_recipients,
    v.bbrr3_default_rate,
    v.gt_threshold_p6_rate,
    v.debt_to_earnings_annual_pct,
    v.completion_150_rate,
    v.hcm2_flag,
    v.compliance_breach_count,
    v.compliance_risk_tier,
    r.default_risk_prob_cv,
    r.earnings_risk_prob_cv,
    r.isolation_anomaly_score,
    r.isolation_anomaly_flag,
    r.composite_ml_priority_tier
FROM vw_title4_institution_compliance_scorecard AS v
LEFT JOIN fact_compliance_risk_scores AS r
    ON v.unitid = r.unitid;

-- ============================================================================
-- Automated Post-Implementation QA & Financial Aid Reconciliation SQL Controls
-- Compatible with Amazon Athena, Amazon Redshift, DuckDB, T-SQL, and PL/SQL.
-- Parsed and executed directly by run_pipeline.py via "-- @check_id:" markers.
-- ============================================================================

-- @check_id: QA-POST-01
-- @check_name: Warehouse Institution Row Parity (Dim vs Fact vs View)
-- @rule: dim_title4_institution == fact_title4_disbursement_compliance == vw_title4_institution_compliance_scorecard
SELECT
    (SELECT COUNT(*) FROM dim_title4_institution) AS dim_cnt,
    (SELECT COUNT(*) FROM fact_title4_disbursement_compliance) AS fact_cnt,
    (SELECT COUNT(*) FROM vw_title4_institution_compliance_scorecard) AS view_cnt,
    ABS((SELECT COUNT(*) FROM dim_title4_institution) - (SELECT COUNT(*) FROM fact_title4_disbursement_compliance))
      + ABS((SELECT COUNT(*) FROM dim_title4_institution) - (SELECT COUNT(*) FROM vw_title4_institution_compliance_scorecard)) AS variance_val;

-- @check_id: QA-POST-02
-- @check_name: Kafka Event Ledger Referential Integrity & 4-Topic Completeness
-- @rule: zero orphan events and exactly 4 distinct Kafka topics per institution
SELECT
    COUNT(*) AS total_events,
    SUM(CASE WHEN d.unitid IS NULL THEN 1 ELSE 0 END) AS orphan_events,
    (SELECT COUNT(*) FROM (
        SELECT unitid FROM kafka_disbursement_event_ledger GROUP BY unitid HAVING COUNT(DISTINCT event_topic) != 4
    ) t) AS incomplete_topic_institutions
FROM kafka_disbursement_event_ledger AS k
LEFT JOIN dim_title4_institution AS d
    ON k.unitid = d.unitid;

-- @check_id: QA-POST-03
-- @check_name: Pell Grant Disbursement Recipient Parity (Kafka Topic vs Gold Warehouse)
-- @rule: SUM(est_pell_recipients) in title4.disbursement.pell == Gold fact & sector rollup (0 headcount variance)
SELECT
    (SELECT COALESCE(SUM(est_pell_recipients), 0) FROM kafka_disbursement_event_ledger WHERE event_topic = 'title4.disbursement.pell') AS kafka_pell_total,
    (SELECT COALESCE(SUM(est_pell_recipients), 0) FROM fact_title4_disbursement_compliance) AS fact_pell_total,
    (SELECT COALESCE(SUM(total_est_pell_recipients), 0) FROM vw_sector_compliance_summary) AS sector_view_pell_total;

-- @check_id: QA-POST-04
-- @check_name: Federal Loan Disbursement Recipient Parity (Kafka Topic vs Gold Warehouse)
-- @rule: SUM(est_loan_recipients) in title4.disbursement.federal_loan == Gold fact & state rollup (0 headcount variance)
SELECT
    (SELECT COALESCE(SUM(est_loan_recipients), 0) FROM kafka_disbursement_event_ledger WHERE event_topic = 'title4.disbursement.federal_loan') AS kafka_loan_total,
    (SELECT COALESCE(SUM(est_federal_loan_recipients), 0) FROM fact_title4_disbursement_compliance) AS fact_loan_total,
    (SELECT COALESCE(SUM(total_est_loan_recipients), 0) FROM vw_state_title4_scorecard) AS state_view_loan_total;

-- @check_id: QA-POST-05
-- @check_name: Federal Cohort Debt Volume Dollar Parity (Kafka vs Fact vs Sector & State Views)
-- @rule: $0.00 variance across Bronze Kafka federal_loan topic, Gold fact table, and BI rollup views
SELECT
    ROUND((SELECT COALESCE(SUM(est_debt_volume_usd), 0.0) FROM kafka_disbursement_event_ledger WHERE event_topic = 'title4.disbursement.federal_loan'), 2) AS kafka_debt_usd,
    ROUND((SELECT COALESCE(SUM(est_cohort_debt_volume_usd), 0.0) FROM fact_title4_disbursement_compliance), 2) AS fact_debt_usd,
    ROUND((SELECT COALESCE(SUM(total_est_debt_volume_usd), 0.0) FROM vw_sector_compliance_summary), 2) AS sector_debt_usd,
    ROUND((SELECT COALESCE(SUM(total_est_debt_volume_usd), 0.0) FROM vw_state_title4_scorecard), 2) AS state_debt_usd;

-- @check_id: QA-POST-06
-- @check_name: Undergraduate Enrollment Rollup Parity (Fact vs Sector & State BI Views)
-- @rule: 0 enrollment variance across Gold fact, Sector rollup, and State scorecard
SELECT
    (SELECT COALESCE(SUM(ugds_enrollment), 0) FROM fact_title4_disbursement_compliance) AS fact_ugds,
    (SELECT COALESCE(SUM(total_ugds_enrollment), 0) FROM vw_sector_compliance_summary) AS sector_ugds,
    (SELECT COALESCE(SUM(total_ugds_enrollment), 0) FROM vw_state_title4_scorecard) AS state_ugds;

-- @check_id: QA-POST-07
-- @check_name: Title IV Regulatory Rate & Financial Non-Negativity Bounds
-- @rule: 0 out-of-range rates outside [0, 1] and 0 negative enrollment, debt, or tuition values
SELECT
    SUM(CASE WHEN (pct_pell IS NOT NULL AND (pct_pell < 0 OR pct_pell > 1))
               OR (pct_federal_loan IS NOT NULL AND (pct_federal_loan < 0 OR pct_federal_loan > 1))
               OR (completion_150_rate IS NOT NULL AND (completion_150_rate < 0 OR completion_150_rate > 1))
               OR (retention_ft_rate IS NOT NULL AND (retention_ft_rate < 0 OR retention_ft_rate > 1))
               OR (bbrr3_default_rate IS NOT NULL AND (bbrr3_default_rate < 0 OR bbrr3_default_rate > 1))
               OR (gt_threshold_p6_rate IS NOT NULL AND (gt_threshold_p6_rate < 0 OR gt_threshold_p6_rate > 1))
             THEN 1 ELSE 0 END) AS invalid_rate_rows,
    SUM(CASE WHEN ugds_enrollment < 0
               OR est_pell_recipients < 0
               OR est_federal_loan_recipients < 0
               OR est_cohort_debt_volume_usd < 0
               OR (median_debt_usd IS NOT NULL AND median_debt_usd < 0)
               OR (tuition_rev_per_fte_usd IS NOT NULL AND tuition_rev_per_fte_usd < 0)
             THEN 1 ELSE 0 END) AS negative_value_rows
FROM fact_title4_disbursement_compliance;

-- @check_id: QA-POST-08
-- @check_name: HCM2 Federal Oversight Escalation Completeness
-- @rule: 100% of active HCM2 institutions classified as Critical Oversight in BI view
SELECT
    SUM(CASE WHEN hcm2_flag = 1 THEN 1 ELSE 0 END) AS total_hcm2,
    SUM(CASE WHEN hcm2_flag = 1 AND compliance_risk_tier = 'Critical Oversight' THEN 1 ELSE 0 END) AS escalated_hcm2,
    SUM(CASE WHEN hcm2_flag = 1 AND compliance_risk_tier != 'Critical Oversight' THEN 1 ELSE 0 END) AS missed_hcm2
FROM vw_title4_institution_compliance_scorecard;

-- @check_id: QA-POST-09
-- @check_name: Compliance Risk Tier Partition Completeness
-- @rule: every institution assigned to exactly one of 4 valid risk tiers with zero NULLs
SELECT
    COUNT(*) AS total_rows,
    SUM(CASE WHEN compliance_risk_tier IN ('Critical Oversight', 'Elevated Risk', 'Watchlist', 'Compliant') THEN 1 ELSE 0 END) AS valid_tier_rows,
    SUM(CASE WHEN compliance_risk_tier IS NULL THEN 1 ELSE 0 END) AS null_tier_rows
FROM vw_title4_institution_compliance_scorecard;

-- @check_id: QA-POST-10
-- @check_name: ML Risk & Anomaly Score Join Completeness
-- @rule: 100% 1:1 coverage between dim_title4_institution and fact_compliance_risk_scores
SELECT
    (SELECT COUNT(*) FROM dim_title4_institution) AS dim_cnt,
    (SELECT COUNT(*) FROM fact_compliance_risk_scores) AS score_cnt,
    (SELECT COUNT(*) FROM vw_compliance_risk_watchlist WHERE composite_ml_priority_tier IS NULL) AS missing_scores;

-- Analytical & Operational Queries for Degree-Audit Risk Triage,
-- CRM Case Queue Capacity Planning, and National Carnegie Retention Context.

-- 1. Cohort Early-Alert Risk Tier Attrition & Lift Summary
SELECT
    risk_tier,
    COUNT(*) AS student_count,
    ROUND(100.0 * COUNT(*) / (SELECT COUNT(*) FROM student_cohort_progress), 2) AS cohort_share_pct,
    SUM(dropout_indicator) AS observed_dropouts,
    ROUND(100.0 * AVG(dropout_indicator), 2) AS observed_dropout_rate_pct,
    ROUND(
        AVG(dropout_indicator) / (SELECT AVG(dropout_indicator) FROM student_cohort_progress),
        2
    ) AS attrition_risk_lift_x,
    ROUND(AVG(early_alert_score), 2) AS mean_early_alert_score,
    ROUND(100.0 * AVG(sem1_approval_ratio), 2) AS mean_sem1_credit_approval_pct,
    ROUND(100.0 * AVG(sem2_approval_ratio), 2) AS mean_sem2_credit_approval_pct
FROM student_cohort_progress
GROUP BY risk_tier
ORDER BY
    CASE risk_tier
        WHEN 'Critical' THEN 1
        WHEN 'High' THEN 2
        WHEN 'Moderate' THEN 3
        ELSE 4
    END;

-- 2. CRM Case Management Queue Workload, SLA Distribution, and Outreach Volume
WITH tp_by_case AS (
    SELECT
        case_id,
        COUNT(*) AS tp_total,
        SUM(CASE WHEN channel = 'SMS' THEN 1 ELSE 0 END) AS tp_sms,
        SUM(CASE WHEN channel IN ('EMAIL', 'PORTAL_EMAIL') THEN 1 ELSE 0 END) AS tp_email
    FROM outreach_touchpoints
    GROUP BY case_id
)
SELECT
    c.case_queue,
    c.kb_article_id,
    c.priority_tier,
    c.sla_response_hours,
    COUNT(c.case_id) AS active_cases,
    SUM(s.dropout_indicator) AS historical_dropouts_captured,
    ROUND(100.0 * AVG(s.dropout_indicator), 2) AS queue_dropout_concentration_pct,
    COALESCE(SUM(tp.tp_total), 0) AS total_outreach_touchpoints,
    COALESCE(SUM(tp.tp_sms), 0) AS sms_touchpoints,
    COALESCE(SUM(tp.tp_email), 0) AS email_touchpoints
FROM advising_cases c
JOIN student_cohort_progress s ON s.student_id = c.student_id
LEFT JOIN tp_by_case tp ON tp.case_id = c.case_id
GROUP BY c.case_queue, c.kb_article_id, c.priority_tier, c.sla_response_hours
ORDER BY c.sla_response_hours ASC, active_cases DESC;

-- 3. Academic Advising Unit Caseload & Milestone Deficit Rollup
SELECT
    s.academic_unit,
    COUNT(DISTINCT s.student_id) AS enrolled_students,
    SUM(CASE WHEN s.risk_tier IN ('Critical', 'High') THEN 1 ELSE 0 END) AS high_or_critical_students,
    COUNT(DISTINCT c.case_id) AS active_advising_cases,
    SUM(CASE WHEN c.priority_tier = 'P1_CRITICAL' THEN 1 ELSE 0 END) AS p1_critical_24h_cases,
    ROUND(100.0 * AVG(s.sem2_approval_ratio), 2) AS mean_term2_credit_approval_pct,
    ROUND(100.0 * AVG(s.dropout_indicator), 2) AS observed_attrition_pct
FROM student_cohort_progress s
LEFT JOIN advising_cases c ON c.student_id = s.student_id
GROUP BY s.academic_unit
ORDER BY active_advising_cases DESC;

-- 4. National Four-Year Carnegie Peer Retention Context (898 U.S. Institutions)
SELECT
    carnegie_tier,
    institution_count,
    undergraduate_enrollment,
    ROUND(100.0 * mean_retention_rate, 2) AS mean_first_year_retention_pct,
    ROUND(100.0 * mean_grad_6yr_rate, 2) AS mean_6yr_graduation_pct,
    ROUND(100.0 * mean_pell_grant_rate, 2) AS mean_pell_share_pct,
    ROUND(mean_instructional_spend_fte, 0) AS mean_instructional_spend_per_fte_usd,
    national_retention_tier_band
FROM institution_retention_tiers
ORDER BY undergraduate_enrollment DESC;

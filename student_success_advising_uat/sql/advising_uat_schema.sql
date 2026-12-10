-- Normalized Relational Schema for Degree-Audit Early-Alert Triage,
-- CRM Case Management Routing, Multi-Channel Outreach, and RBAC UAT Governance.

PRAGMA foreign_keys = ON;

DROP TABLE IF EXISTS rbac_access_audit_log;
DROP TABLE IF EXISTS rbac_role_permissions;
DROP TABLE IF EXISTS outreach_touchpoints;
DROP TABLE IF EXISTS advising_cases;
DROP TABLE IF EXISTS student_cohort_progress;
DROP TABLE IF EXISTS institution_retention_tiers;

CREATE TABLE institution_retention_tiers (
    carnegie_tier TEXT PRIMARY KEY,
    institution_count INTEGER NOT NULL CHECK (institution_count > 0),
    undergraduate_enrollment INTEGER NOT NULL CHECK (undergraduate_enrollment >= 0),
    mean_retention_rate REAL NOT NULL CHECK (mean_retention_rate BETWEEN 0.0 AND 1.0),
    mean_grad_6yr_rate REAL NOT NULL CHECK (mean_grad_6yr_rate BETWEEN 0.0 AND 1.0),
    mean_pell_grant_rate REAL NOT NULL CHECK (mean_pell_grant_rate BETWEEN 0.0 AND 1.0),
    mean_instructional_spend_fte REAL NOT NULL CHECK (mean_instructional_spend_fte >= 0.0),
    national_retention_tier_band TEXT NOT NULL CHECK (
        national_retention_tier_band IN ('High_Retention_80Plus', 'Mid_Retention_70_79', 'Priority_Support_Under70')
    )
);

CREATE TABLE student_cohort_progress (
    student_id TEXT PRIMARY KEY,
    program_code INTEGER NOT NULL,
    program_name TEXT NOT NULL,
    academic_unit TEXT NOT NULL CHECK (
        academic_unit IN (
            'UNIT_HEALTH_NURSING',
            'UNIT_BUSINESS_MGMT',
            'UNIT_SOCIAL_EDU',
            'UNIT_DESIGN_COMM',
            'UNIT_ENG_AGRI_SCI'
        )
    ),
    attendance_regime TEXT NOT NULL CHECK (attendance_regime IN ('Daytime', 'Evening')),
    age_at_enrollment INTEGER NOT NULL CHECK (age_at_enrollment >= 16),
    admission_grade REAL NOT NULL CHECK (admission_grade BETWEEN 0.0 AND 200.0),
    scholarship_flag INTEGER NOT NULL CHECK (scholarship_flag IN (0, 1)),
    tuition_hold_flag INTEGER NOT NULL CHECK (tuition_hold_flag IN (0, 1)),
    debtor_hold_flag INTEGER NOT NULL CHECK (debtor_hold_flag IN (0, 1)),
    special_needs_flag INTEGER NOT NULL CHECK (special_needs_flag IN (0, 1)),
    international_flag INTEGER NOT NULL CHECK (international_flag IN (0, 1)),
    sms_opt_in_flag INTEGER NOT NULL CHECK (sms_opt_in_flag IN (0, 1)),
    sem1_enrolled_units INTEGER NOT NULL CHECK (sem1_enrolled_units >= 0),
    sem1_approved_units INTEGER NOT NULL CHECK (sem1_approved_units >= 0),
    sem1_evaluations INTEGER NOT NULL CHECK (sem1_evaluations >= 0),
    sem1_grade REAL NOT NULL CHECK (sem1_grade >= 0.0),
    sem1_approval_ratio REAL NOT NULL CHECK (sem1_approval_ratio BETWEEN 0.0 AND 1.0),
    sem2_enrolled_units INTEGER NOT NULL CHECK (sem2_enrolled_units >= 0),
    sem2_approved_units INTEGER NOT NULL CHECK (sem2_approved_units >= 0),
    sem2_evaluations INTEGER NOT NULL CHECK (sem2_evaluations >= 0),
    sem2_grade REAL NOT NULL CHECK (sem2_grade >= 0.0),
    sem2_approval_ratio REAL NOT NULL CHECK (sem2_approval_ratio BETWEEN 0.0 AND 1.0),
    zero_eval_term2_flag INTEGER NOT NULL CHECK (zero_eval_term2_flag IN (0, 1)),
    negative_momentum_flag INTEGER NOT NULL CHECK (negative_momentum_flag IN (0, 1)),
    degree_audit_status TEXT NOT NULL CHECK (
        degree_audit_status IN (
            'ON_TRACK',
            'AT_RISK_CREDIT_PACE',
            'CRITICAL_MILESTONE_DEFICIT',
            'FINANCIAL_TUITION_HOLD'
        )
    ),
    early_alert_score REAL NOT NULL CHECK (early_alert_score BETWEEN 0.0 AND 100.0),
    cv_logistic_risk_prob REAL NOT NULL CHECK (cv_logistic_risk_prob BETWEEN 0.0 AND 1.0),
    risk_tier TEXT NOT NULL CHECK (risk_tier IN ('Critical', 'High', 'Moderate', 'Low')),
    observed_outcome TEXT NOT NULL CHECK (observed_outcome IN ('Graduate', 'Dropout', 'Enrolled')),
    dropout_indicator INTEGER NOT NULL CHECK (dropout_indicator IN (0, 1))
);

CREATE TABLE advising_cases (
    case_id TEXT PRIMARY KEY,
    student_id TEXT NOT NULL UNIQUE REFERENCES student_cohort_progress(student_id),
    academic_unit TEXT NOT NULL,
    routing_rule_code TEXT NOT NULL CHECK (
        routing_rule_code IN (
            'RULE_01_INTL_CREDIT_COMPLIANCE',
            'RULE_02_ACCESSIBILITY_SUPPORT',
            'RULE_03_FINANCIAL_TUITION_HOLD',
            'RULE_04_ACADEMIC_PROBATION_RECOVERY',
            'RULE_05_SCHOLARSHIP_RENEWAL_RISK',
            'RULE_06_DEGREE_PLAN_MILESTONE'
        )
    ),
    case_queue TEXT NOT NULL CHECK (
        case_queue IN (
            'QUEUE_INTL_VISA_ADVISING',
            'QUEUE_ACCESSIBILITY_SUPPORT',
            'QUEUE_FIN_AID_HOLD',
            'QUEUE_ACADEMIC_PROBATION',
            'QUEUE_SCHOLARSHIP_RETENTION',
            'QUEUE_DEGREE_PLAN_RECOVERY'
        )
    ),
    priority_tier TEXT NOT NULL CHECK (priority_tier IN ('P1_CRITICAL', 'P2_HIGH', 'P3_STANDARD')),
    sla_response_hours INTEGER NOT NULL CHECK (sla_response_hours IN (24, 48, 120)),
    kb_article_id TEXT NOT NULL CHECK (
        kb_article_id IN ('KB-101', 'KB-102', 'KB-103', 'KB-104', 'KB-105', 'KB-106')
    ),
    kb_article_title TEXT NOT NULL,
    case_status TEXT NOT NULL CHECK (case_status IN ('OPEN_TRIAGED', 'ESCALATED_48H_REVIEW'))
);

CREATE TABLE outreach_touchpoints (
    touchpoint_id TEXT PRIMARY KEY,
    case_id TEXT NOT NULL REFERENCES advising_cases(case_id),
    student_id TEXT NOT NULL REFERENCES student_cohort_progress(student_id),
    escalation_stage TEXT NOT NULL CHECK (
        escalation_stage IN ('STAGE_1_INITIAL_ALERT', 'STAGE_2_48HR_ESCALATION')
    ),
    channel TEXT NOT NULL CHECK (channel IN ('SMS', 'EMAIL', 'PORTAL_EMAIL')),
    template_code TEXT NOT NULL,
    consent_verified INTEGER NOT NULL CHECK (consent_verified IN (0, 1)),
    ferpa_redacted INTEGER NOT NULL CHECK (ferpa_redacted IN (0, 1)),
    scheduled_window TEXT NOT NULL CHECK (
        scheduled_window IN ('09:00-17:00_LOCAL', '10:00-18:00_LOCAL')
    ),
    message_preview TEXT NOT NULL,
    delivery_status TEXT NOT NULL CHECK (delivery_status IN ('QUEUED_COMPLIANT'))
);

CREATE TABLE rbac_role_permissions (
    role_name TEXT NOT NULL CHECK (
        role_name IN ('Advisor', 'Academic_Unit_Lead', 'System_Admin', 'Read_Only_Analyst')
    ),
    operation_code TEXT NOT NULL CHECK (
        operation_code IN (
            'VIEW_ASSIGNED_UNIT_CASES',
            'VIEW_CROSS_UNIT_CASES',
            'UPDATE_CASE_NOTES_AND_STATUS',
            'REASSIGN_UNIT_CASELOAD',
            'VIEW_SENSITIVE_HOLD_AND_ACCOMMODATION_PII',
            'TRIGGER_SINGLE_CASE_OUTREACH',
            'EXECUTE_BULK_SMS_CAMPAIGN',
            'EXPORT_ANONYMIZED_COHORT_ANALYTICS',
            'MODIFY_ROUTING_RULES_AND_RBAC'
        )
    ),
    is_allowed INTEGER NOT NULL CHECK (is_allowed IN (0, 1)),
    unit_scope_restriction TEXT NOT NULL CHECK (
        unit_scope_restriction IN ('ASSIGNED_UNIT_ONLY', 'ALL_UNITS', 'AGGREGATE_ANONYMIZED_ONLY', 'NONE')
    ),
    field_masking_policy TEXT NOT NULL CHECK (
        field_masking_policy IN ('UNMASKED_AUTHORIZED', 'MASK_PII_AND_SENSITIVE_HOLDS', 'DENIED_NO_ACCESS')
    ),
    PRIMARY KEY (role_name, operation_code)
);

CREATE TABLE rbac_access_audit_log (
    probe_id TEXT PRIMARY KEY,
    actor_role TEXT NOT NULL,
    actor_unit TEXT NOT NULL,
    target_unit TEXT NOT NULL,
    operation_code TEXT NOT NULL,
    requested_sensitive_fields INTEGER NOT NULL CHECK (requested_sensitive_fields IN (0, 1)),
    expected_decision TEXT NOT NULL CHECK (expected_decision IN ('ALLOW', 'DENY')),
    enforced_decision TEXT NOT NULL CHECK (enforced_decision IN ('ALLOW', 'DENY')),
    denial_reason TEXT NOT NULL
);

CREATE INDEX idx_student_risk_tier ON student_cohort_progress(risk_tier);
CREATE INDEX idx_student_unit ON student_cohort_progress(academic_unit);
CREATE INDEX idx_cases_queue_priority ON advising_cases(case_queue, priority_tier);
CREATE INDEX idx_touchpoints_channel ON outreach_touchpoints(channel, escalation_stage);

# Functional Requirements, Process Workflows & RBAC Governance Specification

## 1. Business Context & Scope

Higher-education advising organizations face severe operational friction when degree-audit credit deficits, past-due tuition holds, international full-time enrollment thresholds, and scholarship renewal milestones sit in disconnected student information tables rather than feeding unified CRM case queues. Across the **898 U.S. four-year universities** (`7.92M` undergraduate enrollment) benchmarked in the national IPEDS / College Scorecard warehouse, first-year full-time retention is the single strongest modifiable driver of 6-year graduation ($t = 20.05$). At the student cohort level (**4,424 undergraduate degree-progress records** across **17 academic programs** and **5 advising units**), baseline attrition reaches **32.12%**, yet rises to **86.55%** (**2.69x lift**) when tuition fees fall past due and **78.50%** (**2.44x lift**) when Term 2 credit completion drops below 50%.

This functional specification defines the end-to-end business rules, current-state versus future-state process workflows, Salesforce-compatible Case Management routing logic, Knowledge Base (`KB-101`–`KB-106`) triggers, TCPA/FERPA-compliant SMS and Email outreach cadences, Role-Based Access Control (RBAC) boundaries, and the **28-assertion automated User Acceptance Testing (UAT) suite**.

---

## 2. Current-State ("As-Is") vs. Future-State ("To-Be") Workflow Analysis

### 2.1 Current-State ("As-Is"): Fragmented Manual Spreadsheet Triage

```mermaid
flowchart TD
    A["Term Census & Grade Snapshots\n(Disconnected SIS / Bursar Exports)"] --> B["Ad-Hoc Unit CSV Pulls\n(Manual Weekly Spreadsheet Joins)"]
    B --> C{"Manual Advisor Triage\n(Inconsistent Thresholds Across Units)"}
    C -->|"Ad-hoc individual email"| D["Unstructured Student Inbox Notice\n(No KB Self-Service Guide)"]
    C -->|"Delayed cross-office handoff"| E["Manual Referral to Financial Aid,\nVisa Office, or Accessibility Team"]
    D --> F["No 48-Hour SLA Tracking\nor Opt-In SMS Escalation"]
    E --> G["Over-Broad Spreadsheet Sharing\n(Cross-Unit FERPA & PII Exposure Risk)"]
```

**Operational Pain Points Identified:**
- **Delayed Milestone Detection:** Credit-pace drops (`<50%` approved units) and zero-evaluation non-attendance surface only after end-of-term standing batch runs rather than structured milestone rules.
- **Inconsistent Queue Precedence:** Students with overlapping international credit compliance risks, disability accommodations, and bursar holds receive conflicting outreach from separate offices.
- **Compliance & Security Exposure:** Manual CSV distribution lacks row-level unit isolation, FERPA sensitive-field masking, and automated TCPA SMS opt-in verification.

### 2.2 Future-State ("To-Be"): Automated Degree-Audit to CRM Case & Multi-Channel Outreach Engine

```mermaid
flowchart LR
    A["Verified Degree-Audit & Bursar Feed\n(4,424 Students, 17 Programs, 5 Units)"] --> B["Deterministic Early-Alert Engine\n(0-100 Rule Score; ROC-AUC = 0.9115)"]
    B --> C{"Alert Triggered?\n(2,490 Active Alerts;\n1,934 On-Track Suppressed)"}
    C -->|"No (Low Risk + On Track)"| D["Zero-Noise Suppression\n(Standard Degree Plan Monitoring)"]
    C -->|"Yes"| E["6-Rule Precedence Router\n(CRM Case Queue + Priority SLA + KB)"]
    E --> F["RBAC & FERPA Governance Layer\n(4 Roles x 9 Operations = 36 Rules)"]
    E --> G{"TCPA SMS Opt-In\nVerified?"}
    G -->|"Opt-In = 1"| H["FERPA-Redacted SMS + Portal Email\n(09:00-17:00 Local Window)"]
    G -->|"Opt-In = 0"| I["Compliant Email-Only Fallback\n(Zero Unconsented SMS)"]
    H --> J["48-Hour P1/P2 Escalation Prompt\n(1,654 Priority Cases -> Advisor Booking)"]
    I --> J
```

---

## 3. User Stories & Given/When/Then Acceptance Criteria

### US-01: Degree Audit Credit-Pace & Non-Attendance Milestone Alerts
- **Story:** As an **Academic Advisor**, I need students with Term 1 or Term 2 curricular credit approval drops, negative term-over-term credit momentum, or zero completed evaluations flagged automatically into structured milestone statuses so that intervention occurs before withdrawal.
- **Acceptance Criteria:**
  - **Given** an enrolled student record with `tuition_hold_flag = 0`, **when** `sem2_approval_ratio < 0.50` or `zero_eval_term2_flag = 1`, **then** `degree_audit_status` must evaluate to `CRITICAL_MILESTONE_DEFICIT` (`UAT-09`).
  - **Given** `tuition_hold_flag = 0` and Term 2 approval `>= 0.50` with at least one evaluation, **when** `sem1_approval_ratio < 0.50`, `sem2_approval_ratio < 0.75`, `sem2_approved_units < sem1_approved_units`, or `debtor_hold_flag = 1`, **then** `degree_audit_status` must evaluate to `AT_RISK_CREDIT_PACE`.
  - **Given** a student in `Low` risk (`early_alert_score < 20.0`) with `degree_audit_status = ON_TRACK` and no international or accessibility credit-pace risk, **when** case generation executes, **then** zero CRM cases shall be opened (`UAT-12`).

### US-02: Interpretable Early-Alert Risk Scoring Parity with Statistical Benchmark
- **Story:** As an **Academic Unit Lead**, I need a transparent `0–100` point degree-audit early-alert score tiered into `Critical` (`>=65`), `High` (`40–64.99`), `Moderate` (`20–39.99`), and `Low` (`<20`) that matches out-of-fold multivariable logistic discrimination so advisors can explain every alert factor clearly.
- **Acceptance Criteria:**
  - **Given** the 7-factor weighted degree-audit score formula, **when** evaluated across the 4,424-student cohort, **then** all scores must remain bounded within `[0.0, 100.0]` (`UAT-06`), achieve top-decile empirical attrition lift `>= 2.20x` (observed **3.04x**, **97.51%** precision; `UAT-10`), and maintain ROC-AUC within `0.05` of 5-fold stratified cross-validated L2 logistic regression (observed `0.9115` vs. `0.9128`, gap `0.0013`; `UAT-11`).

### US-03: Bursar Tuition Hold Priority Identification
- **Story:** As a **Financial Aid & Bursar Case Specialist**, I need any student with past-due tuition (`tuition_hold_flag = 1`) elevated immediately to `FINANCIAL_TUITION_HOLD` status and `P1_CRITICAL` (`24-hour` SLA) so registration blocks are resolved prior to drop deadlines.
- **Acceptance Criteria:**
  - **Given** `tuition_hold_flag = 1`, **when** the rule engine executes, **then** `100%` of affected students (`528/528`) receive `degree_audit_status = FINANCIAL_TUITION_HOLD`, an active CRM case, and `P1_CRITICAL` (`24h` SLA) urgency (`UAT-08`, `UAT-18`).

### US-04: Deterministic Salesforce-Compatible Case Queue Precedence & SLA Assignment
- **Story:** As a **CRM Operations Administrator**, I need overlapping student risk conditions resolved by a strict 6-tier precedence hierarchy so each triggered student receives exactly one active primary case assigned to the right specialist queue and unit.
- **Acceptance Criteria:**
  - **Given** an eligible student alert, **when** CRM routing rules execute, **then** exactly one case is created (`1:1` student-to-case cardinality; `UAT-13`) matching the student's `academic_unit` (`UAT-19`) in exact precedence order:
    1. `RULE_01_INTL_CREDIT_COMPLIANCE` -> `QUEUE_INTL_VISA_ADVISING` (`UAT-14`)
    2. `RULE_02_ACCESSIBILITY_SUPPORT` -> `QUEUE_ACCESSIBILITY_SUPPORT` (`UAT-15`)
    3. `RULE_03_FINANCIAL_TUITION_HOLD` -> `QUEUE_FIN_AID_HOLD` (`UAT-16`)
    4. `RULE_04_ACADEMIC_PROBATION_RECOVERY` -> `QUEUE_ACADEMIC_PROBATION` (`UAT-17`)
    5. `RULE_05_SCHOLARSHIP_RENEWAL_RISK` -> `QUEUE_SCHOLARSHIP_RETENTION` (`UAT-17`)
    6. `RULE_06_DEGREE_PLAN_MILESTONE` -> `QUEUE_DEGREE_PLAN_RECOVERY` (`UAT-17`)
  - **Given** assigned case priority, **when** SLA targets are set, **then** `P1_CRITICAL = 24h`, `P2_HIGH = 48h`, and `P3_STANDARD = 120h` with zero exceptions (`UAT-18`).

### US-05: Contextual Knowledge Base (KB) Self-Service Article Attachment
- **Story:** As an **Enrolled Student**, I need every advising case and portal outreach message pre-linked to the exact self-service Knowledge Base guide (`KB-101` through `KB-106`) matching my queue reason so I can take immediate corrective steps before my appointment.
- **Acceptance Criteria:**
  - **Given** any routed CRM case, **when** persisted to `advising_cases`, **then** `kb_article_id` must match the queue's canonical KB guide (`KB-101` Financial Hold, `KB-102` International Full-Time Compliance, `KB-103` Accessibility Pace Plan, `KB-104` Academic Recovery Contract, `KB-105` Degree Planner Re-Sequencing, `KB-106` Scholarship Credit-Pace Renewal) across `100%` of cases (`UAT-14`–`UAT-17`).

### US-06: TCPA Opt-In SMS Governance & Email Fallback Continuity
- **Story:** As a **Student Communications Compliance Lead**, I need automated SMS alerts dispatched strictly to students with verified SMS opt-in (`sms_opt_in_flag = 1`) while routing opted-out students seamlessly to Email and Portal notifications so zero students miss outreach and zero unconsented texts are queued.
- **Acceptance Criteria:**
  - **Given** `sms_opt_in_flag = 0`, **when** Stage 1 and Stage 2 outreach workflows execute, **then** `0` SMS touchpoints are created (`UAT-20`) and `100%` of opted-out cases (`416/416`) receive `EMAIL` / `PORTAL_EMAIL` touchpoints (`UAT-21`).

### US-07: FERPA SMS Payload Redaction & 48-Hour Priority Escalation Cadence
- **Story:** As a **University Privacy Officer**, I need all cleartext SMS bodies stripped of protected academic standing, GPA, disability accommodation, and debt details—directing students to the authenticated portal within daytime local windows—and escalating `P1_CRITICAL` and `P2_HIGH` cases at 48 hours.
- **Acceptance Criteria:**
  - **Given** any `SMS` touchpoint (`3,455` queued messages), **when** inspected by automated payload validation, **then** `ferpa_redacted = 1` and `0` messages contain sensitive hold, debt, probation, GPA, or accommodation terms (`UAT-22`).
  - **Given** any `P1_CRITICAL` or `P2_HIGH` case (`1,654` priority cases), **when** outreach cadences schedule, **then** `100%` receive a `STAGE_2_48HR_ESCALATION` booking prompt inside compliant daytime windows (`09:00-17:00_LOCAL` or `10:00-18:00_LOCAL`; `UAT-23`).

### US-08: Role-Based Access Control (RBAC) & Unit-Scoped FERPA Isolation
- **Story:** As an **Enterprise Identity & Security Architect**, I need strict role, row-level unit scope, and field-level masking boundaries enforced across `Advisor`, `Academic_Unit_Lead`, `System_Admin`, and `Read_Only_Analyst` personas so sensitive student records cannot leak across units or into BI extracts.
- **Acceptance Criteria:**
  - **Given** the 36-rule RBAC policy matrix (`4` roles x `9` operations), **when** evaluated against 18 positive and adversarial access probes, **then** `100%` match expected `ALLOW`/`DENY` outcomes with `0` unauthorized role or cross-unit leaks (`UAT-24`–`UAT-28`).

---

## 4. Role-Based Access Control (RBAC) & FERPA Security Matrix

| Protected Operation | `Advisor` | `Academic_Unit_Lead` | `System_Admin` | `Read_Only_Analyst` |
| :--- | :--- | :--- | :--- | :--- |
| `VIEW_ASSIGNED_UNIT_CASES` | **ALLOW** (`ASSIGNED_UNIT_ONLY`, Unmasked) | **ALLOW** (`ASSIGNED_UNIT_ONLY`, Unmasked) | **ALLOW** (`ALL_UNITS`, Unmasked) | **DENY** |
| `VIEW_CROSS_UNIT_CASES` | **DENY** | **DENY** | **ALLOW** (`ALL_UNITS`, Unmasked) | **DENY** |
| `UPDATE_CASE_NOTES_AND_STATUS` | **ALLOW** (`ASSIGNED_UNIT_ONLY`, Unmasked) | **ALLOW** (`ASSIGNED_UNIT_ONLY`, Unmasked) | **ALLOW** (`ALL_UNITS`, Unmasked) | **DENY** |
| `REASSIGN_UNIT_CASELOAD` | **DENY** | **ALLOW** (`ASSIGNED_UNIT_ONLY`, Unmasked) | **ALLOW** (`ALL_UNITS`, Unmasked) | **DENY** |
| `VIEW_SENSITIVE_HOLD_AND_ACCOMMODATION_PII` | **ALLOW** (`ASSIGNED_UNIT_ONLY`, Unmasked) | **ALLOW** (`ASSIGNED_UNIT_ONLY`, Unmasked) | **ALLOW** (`ALL_UNITS`, Unmasked) | **DENY** |
| `TRIGGER_SINGLE_CASE_OUTREACH` | **ALLOW** (`ASSIGNED_UNIT_ONLY`, Unmasked) | **ALLOW** (`ASSIGNED_UNIT_ONLY`, Unmasked) | **ALLOW** (`ALL_UNITS`, Unmasked) | **DENY** |
| `EXECUTE_BULK_SMS_CAMPAIGN` | **DENY** | **ALLOW** (`ASSIGNED_UNIT_ONLY`, Unmasked) | **ALLOW** (`ALL_UNITS`, Unmasked) | **DENY** |
| `EXPORT_ANONYMIZED_COHORT_ANALYTICS` | **DENY** | **ALLOW** (`AGGREGATE_ONLY`, **PII Masked**) | **ALLOW** (`AGGREGATE_ONLY`, **PII Masked**) | **ALLOW** (`AGGREGATE_ONLY`, **PII Masked**) |
| `MODIFY_ROUTING_RULES_AND_RBAC` | **DENY** | **DENY** | **ALLOW** (`ALL_UNITS`, Unmasked) | **DENY** |

---

## 5. Functional Requirements to Automated UAT Traceability Matrix

| Req ID | Functional Capability | Linked User Stories | Automated UAT Assertions | Validated Result |
| :--- | :--- | :--- | :--- | :--- |
| `FR-01` | SHA-256 dataset verification & source-to-SQLite parity (`4,424` students + `898` institutions) | `US-01`, `US-02` | `UAT-01`, `UAT-02` | **PASS (`100%`)** |
| `FR-02` | Relational PK uniqueness, FK referential integrity, B-Tree health, and domain bounds | `US-01`, `US-02` | `UAT-03`, `UAT-04`, `UAT-05`, `UAT-06` | **PASS (`0` violations)** |
| `FR-03` | 17-program to 5-unit crosswalk & degree-audit milestone status classification | `US-01`, `US-03` | `UAT-07`, `UAT-08`, `UAT-09`, `UAT-12` | **PASS (`528/528` holds; `0` noise cases)** |
| `FR-04` | Early-alert risk tiering (`0–100`) & 5-fold CV logistic discrimination benchmark | `US-02` | `UAT-10`, `UAT-11` | **PASS (`3.04x` top-decile lift; `0.9115` AUC)** |
| `FR-05` | Deterministic 6-rule CRM Case queue routing & academic unit ownership alignment | `US-04` | `UAT-13`, `UAT-14`, `UAT-15`, `UAT-16`, `UAT-17`, `UAT-19` | **PASS (`2,490/2,490` cases; `0` mismatches)** |
| `FR-06` | Priority-to-SLA enforcement (`P1=24h`, `P2=48h`, `P3=120h`) & KB article attachment | `US-04`, `US-05` | `UAT-14`–`UAT-18` | **PASS (`100%` SLA & `KB-101..106` parity)** |
| `FR-07` | TCPA SMS opt-in verification & automatic Email/Portal fallback for opted-out students | `US-06` | `UAT-20`, `UAT-21` | **PASS (`0` unconsented SMS; `416/416` fallback)** |
| `FR-08` | FERPA cleartext redaction in SMS bodies, daytime quiet windows & 48h P1/P2 escalation | `US-07` | `UAT-22`, `UAT-23` | **PASS (`3,455/3,455` redacted; `1,654/1,654` escalated)** |
| `FR-09` | 36-rule RBAC policy matrix across 4 enterprise personas and 9 protected operations | `US-08` | `UAT-24`, `UAT-25`, `UAT-26`, `UAT-27` | **PASS (`36/36` rules enforced)** |
| `FR-10` | Adversarial RBAC boundary & FERPA field-masking probe verification | `US-08` | `UAT-28` | **PASS (`18/18` probes; `11` blocked; `0` leaks)** |

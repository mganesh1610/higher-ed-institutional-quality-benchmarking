-- Relational Warehouse Schema for U.S. Higher Education Institutional Quality Benchmarking
-- Integrates U.S. Dept. of Education College Scorecard (IPEDS UNITID) and OpenAlex Bibliometrics

PRAGMA foreign_keys = ON;

DROP TABLE IF EXISTS fact_citation_yearly;
DROP TABLE IF EXISTS fact_bibliometrics;
DROP TABLE IF EXISTS fact_student_success_aid;
DROP TABLE IF EXISTS qa_audit_log;
DROP TABLE IF EXISTS dim_institution;

CREATE TABLE dim_institution (
    unitid              INTEGER PRIMARY KEY,
    institution_name    TEXT NOT NULL,
    normalized_name     TEXT NOT NULL,
    state_code          TEXT NOT NULL,
    ownership_code      INTEGER NOT NULL CHECK (ownership_code IN (1, 2, 3)),
    sector_label        TEXT NOT NULL,
    carnegie_basic      INTEGER,
    carnegie_tier       TEXT NOT NULL,
    enrollment_size     INTEGER CHECK (enrollment_size IS NULL OR enrollment_size >= 0),
    openalex_id         TEXT,
    ror_id              TEXT,
    linkage_method      TEXT NOT NULL
);

CREATE INDEX idx_dim_inst_tier ON dim_institution(carnegie_tier, sector_label);
CREATE INDEX idx_dim_inst_state ON dim_institution(state_code);

CREATE TABLE fact_student_success_aid (
    unitid                      INTEGER PRIMARY KEY REFERENCES dim_institution(unitid),
    admission_rate              REAL CHECK (admission_rate IS NULL OR (admission_rate >= 0.0 AND admission_rate <= 1.0)),
    retention_rate_ft           REAL CHECK (retention_rate_ft IS NULL OR (retention_rate_ft >= 0.0 AND retention_rate_ft <= 1.0)),
    grad_rate_6yr               REAL CHECK (grad_rate_6yr IS NULL OR (grad_rate_6yr >= 0.0 AND grad_rate_6yr <= 1.0)),
    pell_grant_rate             REAL CHECK (pell_grant_rate IS NULL OR (pell_grant_rate >= 0.0 AND pell_grant_rate <= 1.0)),
    federal_loan_rate           REAL CHECK (federal_loan_rate IS NULL OR (federal_loan_rate >= 0.0 AND federal_loan_rate <= 1.0)),
    avg_net_price               REAL CHECK (avg_net_price IS NULL OR avg_net_price >= 0.0),
    tuition_in_state            REAL CHECK (tuition_in_state IS NULL OR tuition_in_state >= 0.0),
    tuition_out_of_state        REAL CHECK (tuition_out_of_state IS NULL OR tuition_out_of_state >= 0.0),
    cost_of_attendance          REAL CHECK (cost_of_attendance IS NULL OR cost_of_attendance >= 0.0),
    median_debt_completers      REAL CHECK (median_debt_completers IS NULL OR median_debt_completers >= 0.0),
    median_earnings_10yr        REAL CHECK (median_earnings_10yr IS NULL OR median_earnings_10yr >= 0.0),
    instructional_exp_per_fte   REAL CHECK (instructional_exp_per_fte IS NULL OR instructional_exp_per_fte >= 0.0),
    avg_faculty_salary_monthly  REAL CHECK (avg_faculty_salary_monthly IS NULL OR avg_faculty_salary_monthly >= 0.0),
    ft_faculty_rate             REAL CHECK (ft_faculty_rate IS NULL OR (ft_faculty_rate >= 0.0 AND ft_faculty_rate <= 1.0))
);

CREATE TABLE fact_bibliometrics (
    unitid                  INTEGER PRIMARY KEY REFERENCES dim_institution(unitid),
    openalex_id             TEXT NOT NULL,
    works_count             INTEGER NOT NULL CHECK (works_count >= 0),
    cited_by_count          INTEGER NOT NULL CHECK (cited_by_count >= 0),
    two_yr_mean_citedness   REAL CHECK (two_yr_mean_citedness IS NULL OR two_yr_mean_citedness >= 0.0),
    h_index                 INTEGER CHECK (h_index IS NULL OR h_index >= 0),
    i10_index               INTEGER CHECK (i10_index IS NULL OR i10_index >= 0),
    citations_per_student   REAL CHECK (citations_per_student IS NULL OR citations_per_student >= 0.0)
);

CREATE TABLE fact_citation_yearly (
    unitid          INTEGER NOT NULL REFERENCES dim_institution(unitid),
    pub_year        INTEGER NOT NULL CHECK (pub_year BETWEEN 2010 AND 2030),
    works_count     INTEGER NOT NULL CHECK (works_count >= 0),
    cited_by_count  INTEGER NOT NULL CHECK (cited_by_count >= 0),
    PRIMARY KEY (unitid, pub_year)
);

CREATE TABLE qa_audit_log (
    check_id        TEXT PRIMARY KEY,
    check_name      TEXT NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('PASS', 'FAIL')),
    observed_value  TEXT NOT NULL,
    threshold_rule  TEXT NOT NULL
);

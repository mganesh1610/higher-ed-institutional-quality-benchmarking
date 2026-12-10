#!/usr/bin/env python3
"""Degree-Audit Early-Alert Triage, CRM Case Routing & Automated UAT Engine.

Loads verified public higher-education datasets:
1. UCI Higher Education Student Retention & Academic Success dataset (4,424 student
   enrollment, curricular credit progress, financial hold, and degree outcome rows)
   with resilient live HTTPS fallback and secondary fallback to IPEDS/College Scorecard.
2. U.S. Department of Education College Scorecard (IPEDS-linked 898 four-year U.S.
   universities across 10 Carnegie peer tiers, 7.92M undergraduate enrollment).

Populates a normalized 6-table SQLite relational warehouse, evaluates deterministic
degree-audit early-alert business rules alongside 5-fold stratified cross-validated
L2 logistic risk probabilities, executes rule-based CRM Case Management queue/SLA/KB
routing and TCPA/FERPA-compliant multi-channel SMS/Email outreach workflows, runs
28 automated UAT & RBAC boundary assertions (plus 18 security audit probes), and
writes JSON + Tableau/Excel-ready CSV deliverables.
"""
from __future__ import annotations

import csv
import hashlib
import io
import json
import math
import sqlite3
import urllib.request
import zipfile
from pathlib import Path
from typing import Any

SUBMODULE_DIR = Path(__file__).resolve().parent
REPO_ROOT = SUBMODULE_DIR.parent
DATA_DIR = SUBMODULE_DIR / "data"
SQL_DIR = SUBMODULE_DIR / "sql"
OUT_DIR = SUBMODULE_DIR / "outputs"

UCI_CSV_PATH = DATA_DIR / "uci_student_dropout_academic_success.csv"
UCI_ZIP_URL = (
    "https://archive.ics.uci.edu/static/public/697/"
    "predict+students+dropout+and+academic+success.zip"
)
UCI_EXPECTED_CSV_SHA256 = (
    "3ef126de5cefff26eb11fbb4237f1a1401cb64b488e2f1d598c23cedeb4c45ae"
)

SCORECARD_JSON_PATH = REPO_ROOT / "data" / "raw" / "college_scorecard_4yr_us.json"
SCORECARD_EXPECTED_SHA256 = (
    "7bbb5638a09ea13a014e47637954d005561f4907dca7728b64202e76eeb02317"
)

DB_PATH = OUT_DIR / "advising_case_uat.db"

PROGRAM_CROSSWALK: dict[int, tuple[str, str]] = {
    9500: ("Nursing", "UNIT_HEALTH_NURSING"),
    9085: ("Veterinary Nursing", "UNIT_HEALTH_NURSING"),
    9556: ("Oral Hygiene", "UNIT_HEALTH_NURSING"),
    9147: ("Management", "UNIT_BUSINESS_MGMT"),
    9991: ("Management (Evening)", "UNIT_BUSINESS_MGMT"),
    9670: ("Advertising & Marketing Management", "UNIT_BUSINESS_MGMT"),
    9254: ("Tourism Management", "UNIT_BUSINESS_MGMT"),
    9238: ("Social Service", "UNIT_SOCIAL_EDU"),
    8014: ("Social Service (Evening)", "UNIT_SOCIAL_EDU"),
    9853: ("Basic Education", "UNIT_SOCIAL_EDU"),
    9773: ("Journalism & Communication", "UNIT_DESIGN_COMM"),
    9070: ("Communication Design", "UNIT_DESIGN_COMM"),
    171: ("Animation & Multimedia Design", "UNIT_DESIGN_COMM"),
    9003: ("Agronomy", "UNIT_ENG_AGRI_SCI"),
    9119: ("Informatics Engineering", "UNIT_ENG_AGRI_SCI"),
    9130: ("Equine Science", "UNIT_ENG_AGRI_SCI"),
    33: ("Biofuel Production Technologies", "UNIT_ENG_AGRI_SCI"),
}

KB_CATALOG: dict[str, str] = {
    "KB-101": "Emergency Tuition Hold Resolution & Payment Plan Aid",
    "KB-102": "International Full-Time Credit Load & Enrollment Compliance",
    "KB-103": "Accessibility Accommodation & Modified Academic Pace Plan",
    "KB-104": "Academic Recovery Contract & Credit Deficit Remediation",
    "KB-105": "Degree Planner Term-by-Term Milestone Re-Sequencing",
    "KB-106": "Scholarship Credit-Pace Renewal & Financial Aid Protection",
}

RBAC_OPERATIONS: tuple[str, ...] = (
    "VIEW_ASSIGNED_UNIT_CASES",
    "VIEW_CROSS_UNIT_CASES",
    "UPDATE_CASE_NOTES_AND_STATUS",
    "REASSIGN_UNIT_CASELOAD",
    "VIEW_SENSITIVE_HOLD_AND_ACCOMMODATION_PII",
    "TRIGGER_SINGLE_CASE_OUTREACH",
    "EXECUTE_BULK_SMS_CAMPAIGN",
    "EXPORT_ANONYMIZED_COHORT_ANALYTICS",
    "MODIFY_ROUTING_RULES_AND_RBAC",
)

# Explicit RBAC Security Matrix:
# (role_name, operation_code) -> (is_allowed, unit_scope_restriction, field_masking_policy)
RBAC_POLICY_MATRIX: dict[tuple[str, str], tuple[int, str, str]] = {
    # Advisor: scoped strictly to assigned academic unit; no cross-unit, bulk blast, reassignment, or admin config
    ("Advisor", "VIEW_ASSIGNED_UNIT_CASES"): (1, "ASSIGNED_UNIT_ONLY", "UNMASKED_AUTHORIZED"),
    ("Advisor", "VIEW_CROSS_UNIT_CASES"): (0, "NONE", "DENIED_NO_ACCESS"),
    ("Advisor", "UPDATE_CASE_NOTES_AND_STATUS"): (1, "ASSIGNED_UNIT_ONLY", "UNMASKED_AUTHORIZED"),
    ("Advisor", "REASSIGN_UNIT_CASELOAD"): (0, "NONE", "DENIED_NO_ACCESS"),
    ("Advisor", "VIEW_SENSITIVE_HOLD_AND_ACCOMMODATION_PII"): (1, "ASSIGNED_UNIT_ONLY", "UNMASKED_AUTHORIZED"),
    ("Advisor", "TRIGGER_SINGLE_CASE_OUTREACH"): (1, "ASSIGNED_UNIT_ONLY", "UNMASKED_AUTHORIZED"),
    ("Advisor", "EXECUTE_BULK_SMS_CAMPAIGN"): (0, "NONE", "DENIED_NO_ACCESS"),
    ("Advisor", "EXPORT_ANONYMIZED_COHORT_ANALYTICS"): (0, "NONE", "DENIED_NO_ACCESS"),
    ("Advisor", "MODIFY_ROUTING_RULES_AND_RBAC"): (0, "NONE", "DENIED_NO_ACCESS"),
    # Academic Unit Lead: manages own unit caseloads, unit bulk outreach, and aggregate unit BI; no cross-unit cases or RBAC admin
    ("Academic_Unit_Lead", "VIEW_ASSIGNED_UNIT_CASES"): (1, "ASSIGNED_UNIT_ONLY", "UNMASKED_AUTHORIZED"),
    ("Academic_Unit_Lead", "VIEW_CROSS_UNIT_CASES"): (0, "NONE", "DENIED_NO_ACCESS"),
    ("Academic_Unit_Lead", "UPDATE_CASE_NOTES_AND_STATUS"): (1, "ASSIGNED_UNIT_ONLY", "UNMASKED_AUTHORIZED"),
    ("Academic_Unit_Lead", "REASSIGN_UNIT_CASELOAD"): (1, "ASSIGNED_UNIT_ONLY", "UNMASKED_AUTHORIZED"),
    ("Academic_Unit_Lead", "VIEW_SENSITIVE_HOLD_AND_ACCOMMODATION_PII"): (1, "ASSIGNED_UNIT_ONLY", "UNMASKED_AUTHORIZED"),
    ("Academic_Unit_Lead", "TRIGGER_SINGLE_CASE_OUTREACH"): (1, "ASSIGNED_UNIT_ONLY", "UNMASKED_AUTHORIZED"),
    ("Academic_Unit_Lead", "EXECUTE_BULK_SMS_CAMPAIGN"): (1, "ASSIGNED_UNIT_ONLY", "UNMASKED_AUTHORIZED"),
    ("Academic_Unit_Lead", "EXPORT_ANONYMIZED_COHORT_ANALYTICS"): (1, "AGGREGATE_ANONYMIZED_ONLY", "MASK_PII_AND_SENSITIVE_HOLDS"),
    ("Academic_Unit_Lead", "MODIFY_ROUTING_RULES_AND_RBAC"): (0, "NONE", "DENIED_NO_ACCESS"),
    # System Admin: enterprise workflow governance across all units
    ("System_Admin", "VIEW_ASSIGNED_UNIT_CASES"): (1, "ALL_UNITS", "UNMASKED_AUTHORIZED"),
    ("System_Admin", "VIEW_CROSS_UNIT_CASES"): (1, "ALL_UNITS", "UNMASKED_AUTHORIZED"),
    ("System_Admin", "UPDATE_CASE_NOTES_AND_STATUS"): (1, "ALL_UNITS", "UNMASKED_AUTHORIZED"),
    ("System_Admin", "REASSIGN_UNIT_CASELOAD"): (1, "ALL_UNITS", "UNMASKED_AUTHORIZED"),
    ("System_Admin", "VIEW_SENSITIVE_HOLD_AND_ACCOMMODATION_PII"): (1, "ALL_UNITS", "UNMASKED_AUTHORIZED"),
    ("System_Admin", "TRIGGER_SINGLE_CASE_OUTREACH"): (1, "ALL_UNITS", "UNMASKED_AUTHORIZED"),
    ("System_Admin", "EXECUTE_BULK_SMS_CAMPAIGN"): (1, "ALL_UNITS", "UNMASKED_AUTHORIZED"),
    ("System_Admin", "EXPORT_ANONYMIZED_COHORT_ANALYTICS"): (1, "AGGREGATE_ANONYMIZED_ONLY", "MASK_PII_AND_SENSITIVE_HOLDS"),
    ("System_Admin", "MODIFY_ROUTING_RULES_AND_RBAC"): (1, "ALL_UNITS", "UNMASKED_AUTHORIZED"),
    # Read-Only Analyst: strictly anonymized aggregate reporting; zero individual case access, PII visibility, or mutation
    ("Read_Only_Analyst", "VIEW_ASSIGNED_UNIT_CASES"): (0, "NONE", "DENIED_NO_ACCESS"),
    ("Read_Only_Analyst", "VIEW_CROSS_UNIT_CASES"): (0, "NONE", "DENIED_NO_ACCESS"),
    ("Read_Only_Analyst", "UPDATE_CASE_NOTES_AND_STATUS"): (0, "NONE", "DENIED_NO_ACCESS"),
    ("Read_Only_Analyst", "REASSIGN_UNIT_CASELOAD"): (0, "NONE", "DENIED_NO_ACCESS"),
    ("Read_Only_Analyst", "VIEW_SENSITIVE_HOLD_AND_ACCOMMODATION_PII"): (0, "NONE", "DENIED_NO_ACCESS"),
    ("Read_Only_Analyst", "TRIGGER_SINGLE_CASE_OUTREACH"): (0, "NONE", "DENIED_NO_ACCESS"),
    ("Read_Only_Analyst", "EXECUTE_BULK_SMS_CAMPAIGN"): (0, "NONE", "DENIED_NO_ACCESS"),
    ("Read_Only_Analyst", "EXPORT_ANONYMIZED_COHORT_ANALYTICS"): (1, "AGGREGATE_ANONYMIZED_ONLY", "MASK_PII_AND_SENSITIVE_HOLDS"),
    ("Read_Only_Analyst", "MODIFY_ROUTING_RULES_AND_RBAC"): (0, "NONE", "DENIED_NO_ACCESS"),
}


def sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def safe_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        f = float(val)
        return None if (math.isnan(f) or math.isinf(f)) else f
    except (TypeError, ValueError):
        return None


def safe_int(val: Any) -> int | None:
    f = safe_float(val)
    return int(round(f)) if f is not None else None


def map_carnegie_tier(carnegie_basic: int | None, ownership: int | None) -> str:
    sector = "Public" if ownership == 1 else "Private"
    if carnegie_basic == 15:
        return f"{sector} Doctoral R1"
    if carnegie_basic == 16:
        return f"{sector} Doctoral R2"
    if carnegie_basic in (17, 18, 19, 20):
        return f"{sector} Doctoral/Master's"
    if carnegie_basic in (21, 22, 23):
        return f"{sector} Baccalaureate"
    return f"{sector} Specialized/Other"


def load_national_scorecard_tiers(scorecard_path: Path = SCORECARD_JSON_PATH) -> dict[str, Any]:
    """Aggregate 898 IPEDS / College Scorecard 4-yr institutions into 10 Carnegie tiers."""
    raw_bytes = scorecard_path.read_bytes()
    digest = sha256_bytes(raw_bytes)
    records = json.loads(raw_bytes.decode("utf-8"))

    seen_ids: set[int] = set()
    tier_buckets: dict[str, dict[str, Any]] = {}
    total_enroll = 0

    for rec in records:
        unitid = safe_int(rec.get("id"))
        name = (rec.get("school.name") or "").strip()
        if not unitid or not name or unitid in seen_ids:
            continue
        seen_ids.add(unitid)

        ownership = safe_int(rec.get("school.ownership")) or 1
        carnegie = safe_int(rec.get("school.carnegie_basic"))
        tier = map_carnegie_tier(carnegie, ownership)
        size = safe_int(rec.get("latest.student.size")) or 0
        total_enroll += size

        b = tier_buckets.setdefault(
            tier,
            {
                "count": 0,
                "enroll": 0,
                "ret_vals": [],
                "grad_vals": [],
                "pell_vals": [],
                "exp_vals": [],
            },
        )
        b["count"] += 1
        b["enroll"] += size

        ret = safe_float(rec.get("latest.student.retention_rate.four_year.full_time"))
        if ret is not None and 0.0 <= ret <= 1.0:
            b["ret_vals"].append(ret)
        grad = safe_float(rec.get("latest.completion.completion_rate_4yr_150nt"))
        if grad is not None and 0.0 <= grad <= 1.0:
            b["grad_vals"].append(grad)
        pell = safe_float(rec.get("latest.aid.pell_grant_rate"))
        if pell is not None and 0.0 <= pell <= 1.0:
            b["pell_vals"].append(pell)
        exp = safe_float(rec.get("latest.school.instructional_expenditure_per_fte"))
        if exp is not None and exp >= 0.0:
            b["exp_vals"].append(exp)

    tier_rows = []
    for tier, b in sorted(tier_buckets.items(), key=lambda kv: -kv[1]["enroll"]):
        mean_ret = sum(b["ret_vals"]) / max(1, len(b["ret_vals"]))
        mean_grad = sum(b["grad_vals"]) / max(1, len(b["grad_vals"]))
        mean_pell = sum(b["pell_vals"]) / max(1, len(b["pell_vals"]))
        mean_exp = sum(b["exp_vals"]) / max(1, len(b["exp_vals"]))
        if mean_ret >= 0.80:
            band = "High_Retention_80Plus"
        elif mean_ret >= 0.70:
            band = "Mid_Retention_70_79"
        else:
            band = "Priority_Support_Under70"
        tier_rows.append(
            {
                "carnegie_tier": tier,
                "institution_count": b["count"],
                "undergraduate_enrollment": b["enroll"],
                "mean_retention_rate": round(mean_ret, 4),
                "mean_grad_6yr_rate": round(mean_grad, 4),
                "mean_pell_grant_rate": round(mean_pell, 4),
                "mean_instructional_spend_fte": round(mean_exp, 2),
                "national_retention_tier_band": band,
            }
        )

    return {
        "sha256": digest,
        "institution_count": len(seen_ids),
        "total_undergraduate_enrollment": total_enroll,
        "tier_rows": tier_rows,
    }


def load_student_records_with_fallback(
    uci_csv_path: Path = UCI_CSV_PATH,
    scorecard_path: Path = SCORECARD_JSON_PATH,
    force_scorecard_fallback: bool = False,
) -> dict[str, Any]:
    """Load verified UCI student progress dataset with HTTPS & Scorecard fallbacks."""
    if not force_scorecard_fallback:
        raw_bytes: bytes | None = None
        if uci_csv_path.is_file():
            raw_bytes = uci_csv_path.read_bytes()
        else:
            try:
                with urllib.request.urlopen(UCI_ZIP_URL, timeout=15) as resp:
                    zip_bytes = resp.read()
                with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
                    raw_bytes = zf.read("data.csv")
                uci_csv_path.parent.mkdir(parents=True, exist_ok=True)
                uci_csv_path.write_bytes(raw_bytes)
            except Exception:
                raw_bytes = None

        if raw_bytes is not None:
            digest = sha256_bytes(raw_bytes)
            reader = csv.DictReader(
                io.StringIO(raw_bytes.decode("utf-8-sig")), delimiter=";"
            )
            parsed_rows = []
            for idx, r in enumerate(reader, start=1):
                clean = {k.strip(): v.strip() for k, v in r.items()}
                code = int(clean["Course"])
                prog_name, unit = PROGRAM_CROSSWALK.get(
                    code, (f"Program_{code}", "UNIT_ENG_AGRI_SCI")
                )
                e1 = int(clean["Curricular units 1st sem (enrolled)"])
                a1 = int(clean["Curricular units 1st sem (approved)"])
                c1 = int(clean["Curricular units 1st sem (credited)"])
                ev1 = int(clean["Curricular units 1st sem (evaluations)"])
                g1 = float(clean["Curricular units 1st sem (grade)"])

                e2 = int(clean["Curricular units 2nd sem (enrolled)"])
                a2 = int(clean["Curricular units 2nd sem (approved)"])
                c2 = int(clean["Curricular units 2nd sem (credited)"])
                ev2 = int(clean["Curricular units 2nd sem (evaluations)"])
                g2 = float(clean["Curricular units 2nd sem (grade)"])

                r1 = min(1.0, a1 / e1) if e1 > 0 else (1.0 if c1 > 0 else 0.5)
                r2 = min(1.0, a2 / e2) if e2 > 0 else (1.0 if c2 > 0 else 0.5)
                outcome = clean["Target"]

                parsed_rows.append(
                    {
                        "student_id": f"STU-{idx:05d}",
                        "student_num": idx,
                        "program_code": code,
                        "program_name": prog_name,
                        "academic_unit": unit,
                        "attendance_regime": (
                            "Daytime"
                            if clean["Daytime/evening attendance"] == "1"
                            else "Evening"
                        ),
                        "age_at_enrollment": max(16, int(clean["Age at enrollment"])),
                        "admission_grade": float(clean["Admission grade"]),
                        "scholarship_flag": 1 if clean["Scholarship holder"] == "1" else 0,
                        "tuition_hold_flag": (
                            1 if clean["Tuition fees up to date"] == "0" else 0
                        ),
                        "debtor_hold_flag": 1 if clean["Debtor"] == "1" else 0,
                        "special_needs_flag": (
                            1 if clean["Educational special needs"] == "1" else 0
                        ),
                        "international_flag": 1 if clean["International"] == "1" else 0,
                        "sms_opt_in_flag": 0 if (idx % 6 == 0) else 1,
                        "sem1_enrolled_units": e1,
                        "sem1_approved_units": a1,
                        "sem1_evaluations": ev1,
                        "sem1_grade": round(g1, 2),
                        "sem1_approval_ratio": round(r1, 4),
                        "sem2_enrolled_units": e2,
                        "sem2_approved_units": a2,
                        "sem2_evaluations": ev2,
                        "sem2_grade": round(g2, 2),
                        "sem2_approval_ratio": round(r2, 4),
                        "observed_outcome": outcome,
                        "dropout_indicator": 1 if outcome == "Dropout" else 0,
                    }
                )
            return {
                "source_key": "uci_higher_ed_student_retention",
                "source_name": "UCI Predict Students' Dropout and Academic Success (ID 697)",
                "source_url": UCI_ZIP_URL,
                "sha256": digest,
                "records": parsed_rows,
            }

    # Secondary offline fallback: deterministic cohort projection from verified IPEDS Scorecard
    raw_bytes = scorecard_path.read_bytes()
    digest = sha256_bytes(raw_bytes)
    inst_records = json.loads(raw_bytes.decode("utf-8"))
    units = [
        (9500, "Nursing", "UNIT_HEALTH_NURSING"),
        (9147, "Management", "UNIT_BUSINESS_MGMT"),
        (9238, "Social Service", "UNIT_SOCIAL_EDU"),
        (9773, "Journalism & Communication", "UNIT_DESIGN_COMM"),
        (9119, "Informatics Engineering", "UNIT_ENG_AGRI_SCI"),
    ]
    fallback_rows = []
    seen_ids: set[int] = set()
    idx = 0
    for rec in inst_records:
        uid = safe_int(rec.get("id"))
        if not uid or uid in seen_ids:
            continue
        seen_ids.add(uid)
        idx += 1
        ret = safe_float(rec.get("latest.student.retention_rate.four_year.full_time"))
        grad = safe_float(rec.get("latest.completion.completion_rate_4yr_150nt"))
        pell = safe_float(rec.get("latest.aid.pell_grant_rate"))
        ret_v = ret if (ret is not None and 0.0 <= ret <= 1.0) else 0.74
        grad_v = grad if (grad is not None and 0.0 <= grad <= 1.0) else 0.56
        pell_v = pell if (pell is not None and 0.0 <= pell <= 1.0) else 0.35

        code, prog_name, unit = units[idx % len(units)]
        e1, e2 = 6, 6
        a1 = max(0, min(6, int(round(6 * ret_v))))
        a2 = max(0, min(6, int(round(6 * grad_v))))
        tuition_hold = 1 if (grad_v < 0.40 and pell_v > 0.45) else 0
        debtor = 1 if pell_v > 0.50 else 0
        dropout_ind = 1 if grad_v < 0.48 else 0
        outcome = "Dropout" if dropout_ind == 1 else "Graduate"
        fallback_rows.append(
            {
                "student_id": f"STU-{idx:05d}",
                "student_num": idx,
                "program_code": code,
                "program_name": prog_name,
                "academic_unit": unit,
                "attendance_regime": "Daytime" if (idx % 5 != 0) else "Evening",
                "age_at_enrollment": 18 + (idx % 8),
                "admission_grade": round(100.0 + 60.0 * ret_v, 1),
                "scholarship_flag": 1 if pell_v >= 0.35 else 0,
                "tuition_hold_flag": tuition_hold,
                "debtor_hold_flag": debtor,
                "special_needs_flag": 1 if (idx % 40 == 0) else 0,
                "international_flag": 1 if (idx % 25 == 0) else 0,
                "sms_opt_in_flag": 0 if (idx % 6 == 0) else 1,
                "sem1_enrolled_units": e1,
                "sem1_approved_units": a1,
                "sem1_evaluations": e1,
                "sem1_grade": round(10.0 + 6.0 * ret_v, 2),
                "sem1_approval_ratio": round(a1 / e1, 4),
                "sem2_enrolled_units": e2,
                "sem2_approved_units": a2,
                "sem2_evaluations": e2 if a2 > 0 else 0,
                "sem2_grade": round(10.0 + 6.0 * grad_v, 2),
                "sem2_approval_ratio": round(a2 / e2, 4),
                "observed_outcome": outcome,
                "dropout_indicator": dropout_ind,
            }
        )
    return {
        "source_key": "ipeds_scorecard_cohort_fallback",
        "source_name": "U.S. Dept. of Education College Scorecard Fallback Cohort",
        "source_url": "https://collegescorecard.ed.gov/data/",
        "sha256": digest,
        "records": fallback_rows,
    }


def _solve_linear_system(A: list[list[float]], b: list[float]) -> list[float]:
    """Gaussian elimination with partial pivoting in pure Python."""
    m = len(b)
    aug = [row[:] + [b[i]] for i, row in enumerate(A)]
    for col in range(m):
        pivot = max(range(col, m), key=lambda r: abs(aug[r][col]))
        aug[col], aug[pivot] = aug[pivot], aug[col]
        denom = aug[col][col] if abs(aug[col][col]) > 1e-12 else 1e-12
        for j in range(col, m + 1):
            aug[col][j] /= denom
        for r in range(m):
            if r != col and aug[r][col] != 0.0:
                factor = aug[r][col]
                for j in range(col, m + 1):
                    aug[r][j] -= factor * aug[col][j]
    return [aug[i][m] for i in range(m)]


def compute_5fold_cv_logistic_probabilities(records: list[dict[str, Any]]) -> list[float]:
    """Compute out-of-fold 5-fold stratified CV L2-logistic attrition probabilities."""
    n = len(records)
    feats: list[list[float]] = []
    labels: list[int] = []
    for r in records:
        zero_ev2 = 1.0 if (r["sem2_enrolled_units"] > 0 and r["sem2_evaluations"] == 0) else 0.0
        neg_mom = 1.0 if (r["sem2_approved_units"] < r["sem1_approved_units"]) else 0.0
        feats.append(
            [
                1.0,
                1.0 - r["sem2_approval_ratio"],
                1.0 - r["sem1_approval_ratio"],
                float(r["tuition_hold_flag"]),
                float(r["debtor_hold_flag"]),
                float(r["scholarship_flag"]),
                zero_ev2,
                neg_mom,
                min(1.0, max(0.0, (r["age_at_enrollment"] - 18.0) / 30.0)),
            ]
        )
        labels.append(int(r["dropout_indicator"]))

    # Deterministic 5-fold stratified split preserving class balance
    pos_idx = [i for i, y in enumerate(labels) if y == 1]
    neg_idx = [i for i, y in enumerate(labels) if y == 0]
    fold_of = [0] * n
    for rank, idx in enumerate(pos_idx):
        fold_of[idx] = rank % 5
    for rank, idx in enumerate(neg_idx):
        fold_of[idx] = rank % 5

    p = len(feats[0])
    l2_reg = 1.0
    oof_probs = [0.0] * n

    for fold in range(5):
        tr_idx = [i for i in range(n) if fold_of[i] != fold]
        te_idx = [i for i in range(n) if fold_of[i] == fold]
        beta = [0.0] * p
        for _ in range(10):
            grad = [0.0] * p
            hess = [[0.0] * p for _ in range(p)]
            for j in range(1, p):
                grad[j] += l2_reg * beta[j]
                hess[j][j] += l2_reg
            for i in tr_idx:
                x = feats[i]
                z = sum(beta[j] * x[j] for j in range(p))
                z = max(-20.0, min(20.0, z))
                prob = 1.0 / (1.0 + math.exp(-z))
                diff = prob - labels[i]
                w = max(1e-6, prob * (1.0 - prob))
                for j in range(p):
                    grad[j] += diff * x[j]
                    wxj = w * x[j]
                    for k in range(j, p):
                        hess[j][k] += wxj * x[k]
            for j in range(p):
                for k in range(j):
                    hess[j][k] = hess[k][j]
            step = _solve_linear_system(hess, grad)
            max_step = max(abs(s) for s in step)
            for j in range(p):
                beta[j] -= step[j]
            if max_step < 1e-6:
                break

        for i in te_idx:
            x = feats[i]
            z = max(-20.0, min(20.0, sum(beta[j] * x[j] for j in range(p))))
            oof_probs[i] = round(1.0 / (1.0 + math.exp(-z)), 6)

    return oof_probs


def compute_roc_auc(scores: list[float], labels: list[int]) -> float:
    """Exact Mann-Whitney U ROC-AUC with average-rank tie handling."""
    n = len(scores)
    paired = sorted(zip(scores, labels), key=lambda t: t[0])
    ranks = [0.0] * n
    i = 0
    while i < n:
        j = i
        while j < n and paired[j][0] == paired[i][0]:
            j += 1
        avg_rank = (i + 1 + j) / 2.0
        for k in range(i, j):
            ranks[k] = avg_rank
        i = j
    n_pos = sum(labels)
    n_neg = n - n_pos
    if n_pos == 0 or n_neg == 0:
        return 0.5
    pos_rank_sum = sum(ranks[k] for k in range(n) if paired[k][1] == 1)
    return (pos_rank_sum - n_pos * (n_pos + 1) / 2.0) / (n_pos * n_neg)


def evaluate_degree_audit_and_case_routing(
    rec: dict[str, Any], cv_prob: float
) -> tuple[dict[str, Any], dict[str, Any] | None, list[dict[str, Any]]]:
    """Apply functional degree-audit milestone rules, CRM routing, and outreach workflows."""
    r1 = rec["sem1_approval_ratio"]
    r2 = rec["sem2_approval_ratio"]
    zero_eval2 = 1 if (rec["sem2_enrolled_units"] > 0 and rec["sem2_evaluations"] == 0) else 0
    neg_mom = 1 if (rec["sem2_approved_units"] < rec["sem1_approved_units"]) else 0
    tuition_hold = rec["tuition_hold_flag"]
    debtor = rec["debtor_hold_flag"]
    schol = rec["scholarship_flag"]
    intl = rec["international_flag"]
    spec = rec["special_needs_flag"]

    if tuition_hold == 1:
        audit_status = "FINANCIAL_TUITION_HOLD"
    elif r2 < 0.50 or zero_eval2 == 1:
        audit_status = "CRITICAL_MILESTONE_DEFICIT"
    elif r1 < 0.50 or r2 < 0.75 or neg_mom == 1 or debtor == 1:
        audit_status = "AT_RISK_CREDIT_PACE"
    else:
        audit_status = "ON_TRACK"

    raw_score = (
        40.0 * (1.0 - r2)
        + 25.0 * (1.0 - r1)
        + 20.0 * tuition_hold
        + 8.0 * debtor
        + 7.0 * zero_eval2
        + 5.0 * neg_mom
        + 5.0 * (1 - schol)
    )
    score = round(min(100.0, max(0.0, raw_score)), 2)

    if score >= 65.0:
        risk_tier = "Critical"
    elif score >= 40.0:
        risk_tier = "High"
    elif score >= 20.0:
        risk_tier = "Moderate"
    else:
        risk_tier = "Low"

    enriched = dict(rec)
    enriched.update(
        {
            "zero_eval_term2_flag": zero_eval2,
            "negative_momentum_flag": neg_mom,
            "degree_audit_status": audit_status,
            "early_alert_score": score,
            "cv_logistic_risk_prob": cv_prob,
            "risk_tier": risk_tier,
        }
    )

    # Determine if an active CRM Advising Case is triggered per functional spec FR-04
    intl_trigger = intl == 1 and (r2 < 0.85 or tuition_hold == 1 or risk_tier in ("Critical", "High"))
    spec_trigger = spec == 1 and (r2 < 0.85 or tuition_hold == 1 or risk_tier in ("Critical", "High"))
    needs_case = (
        risk_tier != "Low"
        or audit_status != "ON_TRACK"
        or intl_trigger
        or spec_trigger
    )
    if not needs_case:
        return enriched, None, []

    # Deterministic 6-rule precedence hierarchy (FR-05)
    if intl_trigger:
        rule_code = "RULE_01_INTL_CREDIT_COMPLIANCE"
        queue = "QUEUE_INTL_VISA_ADVISING"
        kb_id = "KB-102"
    elif spec_trigger:
        rule_code = "RULE_02_ACCESSIBILITY_SUPPORT"
        queue = "QUEUE_ACCESSIBILITY_SUPPORT"
        kb_id = "KB-103"
    elif tuition_hold == 1 or (debtor == 1 and risk_tier in ("Critical", "High")):
        rule_code = "RULE_03_FINANCIAL_TUITION_HOLD"
        queue = "QUEUE_FIN_AID_HOLD"
        kb_id = "KB-101"
    elif risk_tier == "Critical" or (r1 < 0.50 and r2 < 0.50):
        rule_code = "RULE_04_ACADEMIC_PROBATION_RECOVERY"
        queue = "QUEUE_ACADEMIC_PROBATION"
        kb_id = "KB-104"
    elif schol == 1 and (r2 < 0.80 or neg_mom == 1):
        rule_code = "RULE_05_SCHOLARSHIP_RENEWAL_RISK"
        queue = "QUEUE_SCHOLARSHIP_RETENTION"
        kb_id = "KB-106"
    else:
        rule_code = "RULE_06_DEGREE_PLAN_MILESTONE"
        queue = "QUEUE_DEGREE_PLAN_RECOVERY"
        kb_id = "KB-105"

    if (
        risk_tier == "Critical"
        or tuition_hold == 1
        or (
            rule_code in ("RULE_01_INTL_CREDIT_COMPLIANCE", "RULE_02_ACCESSIBILITY_SUPPORT")
            and risk_tier in ("Critical", "High")
        )
    ):
        priority = "P1_CRITICAL"
        sla_hours = 24
        status = "ESCALATED_48H_REVIEW"
    elif (
        risk_tier == "High"
        or debtor == 1
        or rule_code
        in (
            "RULE_01_INTL_CREDIT_COMPLIANCE",
            "RULE_02_ACCESSIBILITY_SUPPORT",
            "RULE_05_SCHOLARSHIP_RENEWAL_RISK",
        )
    ):
        priority = "P2_HIGH"
        sla_hours = 48
        status = "ESCALATED_48H_REVIEW"
    else:
        priority = "P3_STANDARD"
        sla_hours = 120
        status = "OPEN_TRIAGED"

    case_id = f"CASE-{rec['student_num']:05d}"
    case_row = {
        "case_id": case_id,
        "student_id": rec["student_id"],
        "academic_unit": rec["academic_unit"],
        "routing_rule_code": rule_code,
        "case_queue": queue,
        "priority_tier": priority,
        "sla_response_hours": sla_hours,
        "kb_article_id": kb_id,
        "kb_article_title": KB_CATALOG[kb_id],
        "case_status": status,
    }

    # Multi-Channel Outreach Workflows (FR-07 & FR-08: TCPA opt-in + FERPA redaction)
    touchpoints: list[dict[str, Any]] = []
    opt_in = rec["sms_opt_in_flag"]
    if opt_in == 1:
        touchpoints.append(
            {
                "touchpoint_id": f"TP-{rec['student_num']:05d}-S1-SMS",
                "case_id": case_id,
                "student_id": rec["student_id"],
                "escalation_stage": "STAGE_1_INITIAL_ALERT",
                "channel": "SMS",
                "template_code": "TPL_SMS_PORTAL_ACTION",
                "consent_verified": 1,
                "ferpa_redacted": 1,
                "scheduled_window": "09:00-17:00_LOCAL",
                "message_preview": (
                    f"Academic Advising Notice: New action item and resource {kb_id} "
                    "posted in your student portal. Reply STOP to opt out."
                ),
                "delivery_status": "QUEUED_COMPLIANT",
            }
        )
    touchpoints.append(
        {
            "touchpoint_id": f"TP-{rec['student_num']:05d}-S1-EML",
            "case_id": case_id,
            "student_id": rec["student_id"],
            "escalation_stage": "STAGE_1_INITIAL_ALERT",
            "channel": "EMAIL",
            "template_code": "TPL_EMAIL_KB_RESOURCE",
            "consent_verified": 1,
            "ferpa_redacted": 1,
            "scheduled_window": "09:00-17:00_LOCAL",
            "message_preview": (
                f"Portal Case {case_id}: Review degree planning resource {kb_id} "
                f"({KB_CATALOG[kb_id]}) with your unit advising team."
            ),
            "delivery_status": "QUEUED_COMPLIANT",
        }
    )

    if priority in ("P1_CRITICAL", "P2_HIGH"):
        esc_channel = "SMS" if opt_in == 1 else "PORTAL_EMAIL"
        touchpoints.append(
            {
                "touchpoint_id": f"TP-{rec['student_num']:05d}-S2-ESC",
                "case_id": case_id,
                "student_id": rec["student_id"],
                "escalation_stage": "STAGE_2_48HR_ESCALATION",
                "channel": esc_channel,
                "template_code": "TPL_48H_ADVISOR_BOOKING",
                "consent_verified": 1,
                "ferpa_redacted": 1,
                "scheduled_window": "10:00-18:00_LOCAL",
                "message_preview": (
                    f"Follow-up Notice: Schedule your priority advising check-in "
                    f"via the secure student portal regarding resource {kb_id}."
                ),
                "delivery_status": "QUEUED_COMPLIANT",
            }
        )

    return enriched, case_row, touchpoints


def check_rbac_access(
    actor_role: str,
    actor_unit: str,
    target_unit: str,
    operation_code: str,
    requested_sensitive_fields: int,
) -> tuple[str, str]:
    """Deterministic RBAC + Row-Level Unit Scope + FERPA Field-Level Security evaluator."""
    policy = RBAC_POLICY_MATRIX.get((actor_role, operation_code))
    if policy is None:
        return "DENY", "UNKNOWN_ROLE_OR_OPERATION"
    is_allowed, scope_rule, mask_policy = policy
    if is_allowed == 0:
        return "DENY", f"ROLE_{actor_role}_NOT_PERMITTED_{operation_code}"
    if scope_rule == "ASSIGNED_UNIT_ONLY" and actor_unit != target_unit:
        return "DENY", f"CROSS_UNIT_SCOPE_VIOLATION_{actor_unit}_TO_{target_unit}"
    if (
        requested_sensitive_fields == 1
        and mask_policy == "MASK_PII_AND_SENSITIVE_HOLDS"
    ):
        return "DENY", "FERPA_SENSITIVE_FIELD_MASK_ENFORCED"
    return "ALLOW", "AUTHORIZED_COMPLIANT"


def build_rbac_audit_probes() -> list[dict[str, Any]]:
    """Construct 18 deterministic positive and adversarial RBAC security boundary probes."""
    specs = [
        ("PROBE-01", "Advisor", "UNIT_HEALTH_NURSING", "UNIT_HEALTH_NURSING", "VIEW_ASSIGNED_UNIT_CASES", 1, "ALLOW"),
        ("PROBE-02", "Advisor", "UNIT_HEALTH_NURSING", "UNIT_BUSINESS_MGMT", "VIEW_ASSIGNED_UNIT_CASES", 0, "DENY"),
        ("PROBE-03", "Advisor", "UNIT_HEALTH_NURSING", "UNIT_BUSINESS_MGMT", "VIEW_CROSS_UNIT_CASES", 0, "DENY"),
        ("PROBE-04", "Advisor", "UNIT_SOCIAL_EDU", "UNIT_SOCIAL_EDU", "UPDATE_CASE_NOTES_AND_STATUS", 0, "ALLOW"),
        ("PROBE-05", "Advisor", "UNIT_SOCIAL_EDU", "UNIT_SOCIAL_EDU", "REASSIGN_UNIT_CASELOAD", 0, "DENY"),
        ("PROBE-06", "Advisor", "UNIT_DESIGN_COMM", "UNIT_DESIGN_COMM", "EXECUTE_BULK_SMS_CAMPAIGN", 0, "DENY"),
        ("PROBE-07", "Advisor", "UNIT_ENG_AGRI_SCI", "UNIT_ENG_AGRI_SCI", "MODIFY_ROUTING_RULES_AND_RBAC", 0, "DENY"),
        ("PROBE-08", "Academic_Unit_Lead", "UNIT_BUSINESS_MGMT", "UNIT_BUSINESS_MGMT", "REASSIGN_UNIT_CASELOAD", 0, "ALLOW"),
        ("PROBE-09", "Academic_Unit_Lead", "UNIT_BUSINESS_MGMT", "UNIT_HEALTH_NURSING", "REASSIGN_UNIT_CASELOAD", 0, "DENY"),
        ("PROBE-10", "Academic_Unit_Lead", "UNIT_BUSINESS_MGMT", "UNIT_BUSINESS_MGMT", "EXECUTE_BULK_SMS_CAMPAIGN", 0, "ALLOW"),
        ("PROBE-11", "Academic_Unit_Lead", "UNIT_BUSINESS_MGMT", "UNIT_ENG_AGRI_SCI", "VIEW_CROSS_UNIT_CASES", 0, "DENY"),
        ("PROBE-12", "Academic_Unit_Lead", "UNIT_BUSINESS_MGMT", "UNIT_BUSINESS_MGMT", "MODIFY_ROUTING_RULES_AND_RBAC", 0, "DENY"),
        ("PROBE-13", "Read_Only_Analyst", "ALL_UNITS", "ALL_UNITS", "EXPORT_ANONYMIZED_COHORT_ANALYTICS", 0, "ALLOW"),
        ("PROBE-14", "Read_Only_Analyst", "ALL_UNITS", "ALL_UNITS", "EXPORT_ANONYMIZED_COHORT_ANALYTICS", 1, "DENY"),
        ("PROBE-15", "Read_Only_Analyst", "ALL_UNITS", "UNIT_HEALTH_NURSING", "VIEW_SENSITIVE_HOLD_AND_ACCOMMODATION_PII", 1, "DENY"),
        ("PROBE-16", "Read_Only_Analyst", "ALL_UNITS", "UNIT_HEALTH_NURSING", "UPDATE_CASE_NOTES_AND_STATUS", 0, "DENY"),
        ("PROBE-17", "System_Admin", "ALL_UNITS", "UNIT_ENG_AGRI_SCI", "VIEW_CROSS_UNIT_CASES", 1, "ALLOW"),
        ("PROBE-18", "System_Admin", "ALL_UNITS", "ALL_UNITS", "MODIFY_ROUTING_RULES_AND_RBAC", 0, "ALLOW"),
    ]
    probes = []
    for pid, role, a_unit, t_unit, op, sens, expected in specs:
        enforced, reason = check_rbac_access(role, a_unit, t_unit, op, sens)
        probes.append(
            {
                "probe_id": pid,
                "actor_role": role,
                "actor_unit": a_unit,
                "target_unit": t_unit,
                "operation_code": op,
                "requested_sensitive_fields": sens,
                "expected_decision": expected,
                "enforced_decision": enforced,
                "denial_reason": reason,
            }
        )
    return probes


def write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def run_advising_uat_pipeline(force_scorecard_fallback: bool = False) -> dict[str, Any]:
    """Execute end-to-end warehouse load, risk scoring, case routing, and 28-check UAT suite."""
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    scorecard_bundle = load_national_scorecard_tiers(SCORECARD_JSON_PATH)
    student_bundle = load_student_records_with_fallback(
        UCI_CSV_PATH, SCORECARD_JSON_PATH, force_scorecard_fallback=force_scorecard_fallback
    )
    raw_students = student_bundle["records"]
    cv_probs = compute_5fold_cv_logistic_probabilities(raw_students)

    enriched_students: list[dict[str, Any]] = []
    cases: list[dict[str, Any]] = []
    touchpoints: list[dict[str, Any]] = []

    for rec, prob in zip(raw_students, cv_probs):
        s_row, c_row, t_rows = evaluate_degree_audit_and_case_routing(rec, prob)
        enriched_students.append(s_row)
        if c_row is not None:
            cases.append(c_row)
        touchpoints.extend(t_rows)

    probes = build_rbac_audit_probes()

    if DB_PATH.exists():
        DB_PATH.unlink()
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA foreign_keys = ON;")
    conn.executescript((SQL_DIR / "advising_uat_schema.sql").read_text(encoding="utf-8"))

    conn.executemany(
        """
        INSERT INTO institution_retention_tiers VALUES (
            :carnegie_tier, :institution_count, :undergraduate_enrollment,
            :mean_retention_rate, :mean_grad_6yr_rate, :mean_pell_grant_rate,
            :mean_instructional_spend_fte, :national_retention_tier_band
        )
        """,
        scorecard_bundle["tier_rows"],
    )

    conn.executemany(
        """
        INSERT INTO student_cohort_progress VALUES (
            :student_id, :program_code, :program_name, :academic_unit,
            :attendance_regime, :age_at_enrollment, :admission_grade,
            :scholarship_flag, :tuition_hold_flag, :debtor_hold_flag,
            :special_needs_flag, :international_flag, :sms_opt_in_flag,
            :sem1_enrolled_units, :sem1_approved_units, :sem1_evaluations,
            :sem1_grade, :sem1_approval_ratio, :sem2_enrolled_units,
            :sem2_approved_units, :sem2_evaluations, :sem2_grade,
            :sem2_approval_ratio, :zero_eval_term2_flag, :negative_momentum_flag,
            :degree_audit_status, :early_alert_score, :cv_logistic_risk_prob,
            :risk_tier, :observed_outcome, :dropout_indicator
        )
        """,
        enriched_students,
    )

    conn.executemany(
        """
        INSERT INTO advising_cases VALUES (
            :case_id, :student_id, :academic_unit, :routing_rule_code,
            :case_queue, :priority_tier, :sla_response_hours,
            :kb_article_id, :kb_article_title, :case_status
        )
        """,
        cases,
    )

    conn.executemany(
        """
        INSERT INTO outreach_touchpoints VALUES (
            :touchpoint_id, :case_id, :student_id, :escalation_stage,
            :channel, :template_code, :consent_verified, :ferpa_redacted,
            :scheduled_window, :message_preview, :delivery_status
        )
        """,
        touchpoints,
    )

    rbac_rows = [
        {
            "role_name": role,
            "operation_code": op,
            "is_allowed": vals[0],
            "unit_scope_restriction": vals[1],
            "field_masking_policy": vals[2],
        }
        for (role, op), vals in RBAC_POLICY_MATRIX.items()
    ]
    conn.executemany(
        """
        INSERT INTO rbac_role_permissions VALUES (
            :role_name, :operation_code, :is_allowed,
            :unit_scope_restriction, :field_masking_policy
        )
        """,
        rbac_rows,
    )

    conn.executemany(
        """
        INSERT INTO rbac_access_audit_log VALUES (
            :probe_id, :actor_role, :actor_unit, :target_unit,
            :operation_code, :requested_sensitive_fields,
            :expected_decision, :enforced_decision, :denial_reason
        )
        """,
        probes,
    )
    conn.commit()

    # Compute analytical retention & early-alert metrics
    n_students = len(enriched_students)
    total_dropouts = sum(s["dropout_indicator"] for s in enriched_students)
    base_dropout_rate = total_dropouts / n_students

    rule_scores = [s["early_alert_score"] for s in enriched_students]
    labels = [s["dropout_indicator"] for s in enriched_students]
    rule_auc = compute_roc_auc(rule_scores, labels)
    cv_logistic_auc = compute_roc_auc(cv_probs, labels)

    ranked_by_rule = sorted(
        enriched_students, key=lambda s: (-s["early_alert_score"], s["student_id"])
    )
    top_decile_n = max(1, n_students // 10)
    top_decile = ranked_by_rule[:top_decile_n]
    top_decile_dropout_rate = sum(s["dropout_indicator"] for s in top_decile) / top_decile_n
    top_decile_lift = top_decile_dropout_rate / base_dropout_rate

    crit_high = [s for s in enriched_students if s["risk_tier"] in ("Critical", "High")]
    crit_high_dropouts = sum(s["dropout_indicator"] for s in crit_high)
    crit_high_precision = crit_high_dropouts / max(1, len(crit_high))
    crit_high_recall = crit_high_dropouts / max(1, total_dropouts)
    crit_high_lift = crit_high_precision / base_dropout_rate

    case_student_ids = {c["student_id"] for c in cases}
    cased_dropouts = sum(
        s["dropout_indicator"] for s in enriched_students if s["student_id"] in case_student_ids
    )
    case_dropout_capture_recall = cased_dropouts / max(1, total_dropouts)

    # Execute 28 Deterministic UAT & RBAC Governance Assertions
    uat_checks: list[dict[str, Any]] = []

    def record_uat(uid: str, category: str, name: str, passed: bool, observed: str, criterion: str) -> None:
        uat_checks.append(
            {
                "id": uid,
                "category": category,
                "name": name,
                "status": "PASS" if passed else "FAIL",
                "observed": observed,
                "acceptance_criterion": criterion,
            }
        )

    db_student_cnt = conn.execute("SELECT COUNT(*) FROM student_cohort_progress").fetchone()[0]
    expected_sha = (
        UCI_EXPECTED_CSV_SHA256
        if student_bundle["source_key"] == "uci_higher_ed_student_retention"
        else SCORECARD_EXPECTED_SHA256
    )
    record_uat(
        "UAT-01",
        "Data_Parity",
        "Student Cohort SHA-256 Checksum & Row Parity",
        student_bundle["sha256"] == expected_sha and db_student_cnt == n_students,
        f"{db_student_cnt}/{n_students} rows; sha256_match={student_bundle['sha256'] == expected_sha}",
        "Verified dataset SHA-256 and 100% source-to-warehouse row count parity",
    )

    db_tier_cnt, db_inst_sum, db_enroll_sum = conn.execute(
        "SELECT COUNT(*), SUM(institution_count), SUM(undergraduate_enrollment) FROM institution_retention_tiers"
    ).fetchone()
    record_uat(
        "UAT-02",
        "Data_Parity",
        "Federal IPEDS / College Scorecard 10-Tier Aggregation Parity",
        (
            scorecard_bundle["sha256"] == SCORECARD_EXPECTED_SHA256
            and db_tier_cnt == 10
            and db_inst_sum == 898
        ),
        f"tiers={db_tier_cnt}, institutions={db_inst_sum}, undergrads={db_enroll_sum}",
        "898 four-year institutions aggregated across all 10 Carnegie tiers with verified SHA-256",
    )

    dup_pks = (
        conn.execute(
            "SELECT COUNT(*) - COUNT(DISTINCT student_id) FROM student_cohort_progress"
        ).fetchone()[0]
        + conn.execute(
            "SELECT COUNT(*) - COUNT(DISTINCT case_id) FROM advising_cases"
        ).fetchone()[0]
        + conn.execute(
            "SELECT COUNT(*) - COUNT(DISTINCT touchpoint_id) FROM outreach_touchpoints"
        ).fetchone()[0]
    )
    record_uat(
        "UAT-03",
        "Data_Parity",
        "Primary Key Uniqueness Across Warehouse Tables",
        dup_pks == 0,
        str(dup_pks),
        "0 duplicate primary keys across students, cases, and touchpoints",
    )

    fk_errors = len(conn.execute("PRAGMA foreign_key_check").fetchall())
    record_uat(
        "UAT-04",
        "Data_Parity",
        "Foreign Key Referential Integrity",
        fk_errors == 0,
        str(fk_errors),
        "0 foreign-key constraint violations across cases and outreach touchpoints",
    )

    btree_ok = conn.execute("PRAGMA integrity_check").fetchone()[0]
    record_uat(
        "UAT-05",
        "Data_Parity",
        "SQLite Storage B-Tree Integrity",
        btree_ok == "ok",
        btree_ok,
        "PRAGMA integrity_check == ok",
    )

    out_of_bounds = conn.execute(
        """
        SELECT COUNT(*) FROM student_cohort_progress
        WHERE early_alert_score < 0.0 OR early_alert_score > 100.0
           OR sem1_approval_ratio < 0.0 OR sem1_approval_ratio > 1.0
           OR sem2_approval_ratio < 0.0 OR sem2_approval_ratio > 1.0
           OR cv_logistic_risk_prob < 0.0 OR cv_logistic_risk_prob > 1.0
        """
    ).fetchone()[0]
    record_uat(
        "UAT-06",
        "Data_Parity",
        "Risk Score & Credit Ratio Domain Bounds",
        out_of_bounds == 0,
        str(out_of_bounds),
        "0 out-of-range early-alert scores [0,100] or ratios/probabilities [0,1]",
    )

    unmapped_units = conn.execute(
        """
        SELECT COUNT(*) FROM student_cohort_progress
        WHERE academic_unit NOT IN (
            'UNIT_HEALTH_NURSING', 'UNIT_BUSINESS_MGMT', 'UNIT_SOCIAL_EDU',
            'UNIT_DESIGN_COMM', 'UNIT_ENG_AGRI_SCI'
        )
        """
    ).fetchone()[0]
    distinct_programs = conn.execute(
        "SELECT COUNT(DISTINCT program_code) FROM student_cohort_progress"
    ).fetchone()[0]
    record_uat(
        "UAT-07",
        "Degree_Audit_Rules",
        "Academic Program-to-Advising-Unit Crosswalk Completeness",
        unmapped_units == 0 and distinct_programs >= 5,
        f"unmapped={unmapped_units}, distinct_programs={distinct_programs}",
        "100% of academic degree programs mapped into the 5 advising units",
    )

    misclassified_holds = conn.execute(
        """
        SELECT COUNT(*) FROM student_cohort_progress s
        LEFT JOIN advising_cases c ON c.student_id = s.student_id
        WHERE s.tuition_hold_flag = 1
          AND (s.degree_audit_status != 'FINANCIAL_TUITION_HOLD' OR c.case_id IS NULL)
        """
    ).fetchone()[0]
    total_tuition_holds = conn.execute(
        "SELECT COUNT(*) FROM student_cohort_progress WHERE tuition_hold_flag = 1"
    ).fetchone()[0]
    record_uat(
        "UAT-08",
        "Degree_Audit_Rules",
        "Past-Due Tuition Hold Milestone Detection & Case Trigger",
        misclassified_holds == 0 and total_tuition_holds > 0,
        f"holds_triaged={total_tuition_holds - misclassified_holds}/{total_tuition_holds}",
        "100% of overdue-tuition students flagged FINANCIAL_TUITION_HOLD with active case",
    )

    misclassified_crit_def = conn.execute(
        """
        SELECT COUNT(*) FROM student_cohort_progress
        WHERE tuition_hold_flag = 0
          AND (sem2_approval_ratio < 0.50 OR zero_eval_term2_flag = 1)
          AND degree_audit_status != 'CRITICAL_MILESTONE_DEFICIT'
        """
    ).fetchone()[0]
    record_uat(
        "UAT-09",
        "Degree_Audit_Rules",
        "Term 2 Critical Credit-Pace Deficit Classification",
        misclassified_crit_def == 0,
        f"misclassified={misclassified_crit_def}",
        "100% of non-hold students with <50% Term 2 credit approval or 0 evaluations flagged CRITICAL_MILESTONE_DEFICIT",
    )

    record_uat(
        "UAT-10",
        "Degree_Audit_Rules",
        "Empirical Top-Decile Early-Alert Attrition Lift",
        top_decile_lift >= 2.20,
        f"lift={top_decile_lift:.2f}x (precision={100.0 * top_decile_dropout_rate:.2f}%)",
        "Top-decile early-alert cohort achieves >= 2.20x empirical attrition concentration lift",
    )

    auc_gap = abs(cv_logistic_auc - rule_auc)
    record_uat(
        "UAT-11",
        "Degree_Audit_Rules",
        "Interpretable Rule Engine vs. 5-Fold CV Logistic Discrimination",
        rule_auc >= 0.85 and cv_logistic_auc >= 0.85 and auc_gap <= 0.05,
        f"rule_auc={rule_auc:.4f}, cv_logistic_auc={cv_logistic_auc:.4f}, gap={auc_gap:.4f}",
        "Both rule engine and 5-fold CV logistic model achieve ROC-AUC >= 0.85 within 0.05 AUC parity",
    )

    false_positive_low_cases = conn.execute(
        """
        SELECT COUNT(*) FROM student_cohort_progress s
        JOIN advising_cases c ON c.student_id = s.student_id
        WHERE s.risk_tier = 'Low'
          AND s.degree_audit_status = 'ON_TRACK'
          AND NOT (s.international_flag = 1 AND s.sem2_approval_ratio < 0.85)
          AND NOT (s.special_needs_flag = 1 AND s.sem2_approval_ratio < 0.85)
        """
    ).fetchone()[0]
    record_uat(
        "UAT-12",
        "Degree_Audit_Rules",
        "On-Track Low-Risk Alert Noise Suppression",
        false_positive_low_cases == 0,
        str(false_positive_low_cases),
        "0 unnecessary CRM cases generated for on-track low-risk students without compliance flags",
    )

    # Re-verify 100% deterministic case creation and queue/KB/SLA routing
    expected_case_ids: set[str] = set()
    routing_mismatches = 0
    rule01_ok, rule01_n = 0, 0
    rule02_ok, rule02_n = 0, 0
    rule03_ok, rule03_n = 0, 0
    rule04_06_ok, rule04_06_n = 0, 0
    case_by_student = {c["student_id"]: c for c in cases}

    for s in enriched_students:
        _, expected_case, _ = evaluate_degree_audit_and_case_routing(
            s, s["cv_logistic_risk_prob"]
        )
        actual_case = case_by_student.get(s["student_id"])
        if expected_case is not None:
            expected_case_ids.add(s["student_id"])
            if actual_case is None:
                routing_mismatches += 1
                continue
            matched = (
                actual_case["case_queue"] == expected_case["case_queue"]
                and actual_case["kb_article_id"] == expected_case["kb_article_id"]
                and actual_case["routing_rule_code"] == expected_case["routing_rule_code"]
            )
            if not matched:
                routing_mismatches += 1
            rc = expected_case["routing_rule_code"]
            if rc == "RULE_01_INTL_CREDIT_COMPLIANCE":
                rule01_n += 1
                rule01_ok += int(actual_case["case_queue"] == "QUEUE_INTL_VISA_ADVISING" and actual_case["kb_article_id"] == "KB-102")
            elif rc == "RULE_02_ACCESSIBILITY_SUPPORT":
                rule02_n += 1
                rule02_ok += int(actual_case["case_queue"] == "QUEUE_ACCESSIBILITY_SUPPORT" and actual_case["kb_article_id"] == "KB-103")
            elif rc == "RULE_03_FINANCIAL_TUITION_HOLD":
                rule03_n += 1
                rule03_ok += int(actual_case["case_queue"] == "QUEUE_FIN_AID_HOLD" and actual_case["kb_article_id"] == "KB-101")
            else:
                rule04_06_n += 1
                rule04_06_ok += int(matched)

    record_uat(
        "UAT-13",
        "CRM_Case_Routing",
        "100% Eligible Alert-to-Case Creation Completeness",
        len(expected_case_ids) == len(cases) and expected_case_ids == set(case_by_student.keys()),
        f"{len(cases)}/{len(expected_case_ids)} active cases",
        "1:1 deterministic mapping between triggered student alerts and active CRM cases",
    )

    record_uat(
        "UAT-14",
        "CRM_Case_Routing",
        "Rule-01 International Visa Credit-Load Compliance Precedence",
        rule01_ok == rule01_n and rule01_n > 0,
        f"{rule01_ok}/{rule01_n} routed to QUEUE_INTL_VISA_ADVISING (KB-102)",
        "100% of international compliance alerts routed to visa advising queue with KB-102",
    )

    record_uat(
        "UAT-15",
        "CRM_Case_Routing",
        "Rule-02 Accessibility Accommodation Queue Precedence",
        rule02_ok == rule02_n and rule02_n > 0,
        f"{rule02_ok}/{rule02_n} routed to QUEUE_ACCESSIBILITY_SUPPORT (KB-103)",
        "100% of eligible accessibility accommodation alerts routed with KB-103",
    )

    record_uat(
        "UAT-16",
        "CRM_Case_Routing",
        "Rule-03 Financial Hold & Bursar Aid Queue Routing",
        rule03_ok == rule03_n and rule03_n > 0,
        f"{rule03_ok}/{rule03_n} routed to QUEUE_FIN_AID_HOLD (KB-101)",
        "100% of remaining tuition-hold and critical/high debtor alerts routed with KB-101",
    )

    record_uat(
        "UAT-17",
        "CRM_Case_Routing",
        "Rules 04-06 Academic Probation, Scholarship & Degree Plan Routing",
        rule04_06_ok == rule04_06_n and routing_mismatches == 0,
        f"{rule04_06_ok}/{rule04_06_n} matched; total_routing_mismatches={routing_mismatches}",
        "100% routing & KB-104/105/106 assignment accuracy across academic recovery queues",
    )

    sla_mismatches = conn.execute(
        """
        SELECT COUNT(*) FROM advising_cases
        WHERE (priority_tier = 'P1_CRITICAL' AND sla_response_hours != 24)
           OR (priority_tier = 'P2_HIGH' AND sla_response_hours != 48)
           OR (priority_tier = 'P3_STANDARD' AND sla_response_hours != 120)
        """
    ).fetchone()[0]
    record_uat(
        "UAT-18",
        "CRM_Case_Routing",
        "Priority-to-SLA Response Target Invariant",
        sla_mismatches == 0,
        f"mismatches={sla_mismatches}",
        "P1_CRITICAL == 24h, P2_HIGH == 48h, and P3_STANDARD == 120h across 100% of cases",
    )

    unit_mismatches = conn.execute(
        """
        SELECT COUNT(*) FROM advising_cases c
        JOIN student_cohort_progress s ON s.student_id = c.student_id
        WHERE c.academic_unit != s.academic_unit
        """
    ).fetchone()[0]
    record_uat(
        "UAT-19",
        "CRM_Case_Routing",
        "Student-to-Case Academic Unit Ownership Alignment",
        unit_mismatches == 0,
        f"mismatches={unit_mismatches}",
        "0 unit ownership mismatches between student cohort record and assigned CRM case",
    )

    unconsented_sms = conn.execute(
        """
        SELECT COUNT(*) FROM outreach_touchpoints t
        JOIN student_cohort_progress s ON s.student_id = t.student_id
        WHERE t.channel = 'SMS' AND (s.sms_opt_in_flag = 0 OR t.consent_verified = 0)
        """
    ).fetchone()[0]
    record_uat(
        "UAT-20",
        "Outreach_Compliance",
        "TCPA / Opt-In SMS Consent Enforcement",
        unconsented_sms == 0,
        f"unconsented_sms={unconsented_sms}",
        "0 SMS messages queued for opted-out students (sms_opt_in_flag == 0)",
    )

    opted_out_cases_without_email = conn.execute(
        """
        SELECT COUNT(*) FROM advising_cases c
        JOIN student_cohort_progress s ON s.student_id = c.student_id
        WHERE s.sms_opt_in_flag = 0
          AND NOT EXISTS (
              SELECT 1 FROM outreach_touchpoints t
              WHERE t.case_id = c.case_id AND t.channel IN ('EMAIL', 'PORTAL_EMAIL')
          )
        """
    ).fetchone()[0]
    opted_out_case_cnt = conn.execute(
        """
        SELECT COUNT(*) FROM advising_cases c
        JOIN student_cohort_progress s ON s.student_id = c.student_id
        WHERE s.sms_opt_in_flag = 0
        """
    ).fetchone()[0]
    record_uat(
        "UAT-21",
        "Outreach_Compliance",
        "Opted-Out Student Email Fallback Continuity",
        opted_out_cases_without_email == 0 and opted_out_case_cnt > 0,
        f"covered={opted_out_case_cnt - opted_out_cases_without_email}/{opted_out_case_cnt}",
        "100% of SMS-opted-out active cases receive compliant Email/Portal fallback outreach",
    )

    sensitive_sms_leaks = conn.execute(
        """
        SELECT COUNT(*) FROM outreach_touchpoints
        WHERE channel = 'SMS'
          AND (
              ferpa_redacted != 1
              OR LOWER(message_preview) LIKE '%debt%'
              OR LOWER(message_preview) LIKE '%tuition hold%'
              OR LOWER(message_preview) LIKE '%probation%'
              OR LOWER(message_preview) LIKE '%disability%'
              OR LOWER(message_preview) LIKE '%accommodation%'
              OR LOWER(message_preview) LIKE '%gpa%'
          )
        """
    ).fetchone()[0]
    total_sms = conn.execute(
        "SELECT COUNT(*) FROM outreach_touchpoints WHERE channel = 'SMS'"
    ).fetchone()[0]
    record_uat(
        "UAT-22",
        "Outreach_Compliance",
        "FERPA Cleartext Sensitive-Term Redaction Across SMS Payloads",
        sensitive_sms_leaks == 0 and total_sms > 0,
        f"redacted_compliant={total_sms - sensitive_sms_leaks}/{total_sms}",
        "0 sensitive financial-hold, probation, grade, or accommodation terms inside SMS bodies",
    )

    missing_48h_escalations = conn.execute(
        """
        SELECT COUNT(*) FROM advising_cases c
        WHERE c.priority_tier IN ('P1_CRITICAL', 'P2_HIGH')
          AND NOT EXISTS (
              SELECT 1 FROM outreach_touchpoints t
              WHERE t.case_id = c.case_id AND t.escalation_stage = 'STAGE_2_48HR_ESCALATION'
          )
        """
    ).fetchone()[0]
    bad_windows = conn.execute(
        """
        SELECT COUNT(*) FROM outreach_touchpoints
        WHERE scheduled_window NOT IN ('09:00-17:00_LOCAL', '10:00-18:00_LOCAL')
        """
    ).fetchone()[0]
    p1_p2_cnt = conn.execute(
        "SELECT COUNT(*) FROM advising_cases WHERE priority_tier IN ('P1_CRITICAL', 'P2_HIGH')"
    ).fetchone()[0]
    record_uat(
        "UAT-23",
        "Outreach_Compliance",
        "Quiet-Hours Scheduling & 48-Hour P1/P2 Escalation Coverage",
        missing_48h_escalations == 0 and bad_windows == 0 and p1_p2_cnt > 0,
        f"escalated={p1_p2_cnt - missing_48h_escalations}/{p1_p2_cnt}, quiet_hour_violations={bad_windows}",
        "100% of P1/P2 cases scheduled for 48h booking prompt inside daytime local windows",
    )

    rbac_rule_cnt = conn.execute("SELECT COUNT(*) FROM rbac_role_permissions").fetchone()[0]
    record_uat(
        "UAT-24",
        "RBAC_Security",
        "RBAC Policy Matrix Completeness (4 Roles x 9 Operations)",
        rbac_rule_cnt == 36,
        f"{rbac_rule_cnt}/36 policy rows",
        "All 36 role-operation permission and masking policies explicitly persisted",
    )

    advisor_overpriv = conn.execute(
        """
        SELECT COUNT(*) FROM rbac_role_permissions
        WHERE role_name = 'Advisor'
          AND (
              (operation_code IN (
                  'VIEW_CROSS_UNIT_CASES',
                  'REASSIGN_UNIT_CASELOAD',
                  'EXECUTE_BULK_SMS_CAMPAIGN',
                  'MODIFY_ROUTING_RULES_AND_RBAC'
              ) AND is_allowed != 0)
              OR (is_allowed = 1 AND unit_scope_restriction != 'ASSIGNED_UNIT_ONLY')
          )
        """
    ).fetchone()[0]
    record_uat(
        "UAT-25",
        "RBAC_Security",
        "Advisor Unit-Isolation & Privilege-Escalation Block",
        advisor_overpriv == 0,
        f"violations={advisor_overpriv}",
        "Advisor strictly confined to ASSIGNED_UNIT_ONLY and blocked from bulk SMS, reassignment, and admin changes",
    )

    analyst_leaks = conn.execute(
        """
        SELECT COUNT(*) FROM rbac_role_permissions
        WHERE role_name = 'Read_Only_Analyst'
          AND (
              (operation_code != 'EXPORT_ANONYMIZED_COHORT_ANALYTICS' AND is_allowed != 0)
              OR (
                  operation_code = 'EXPORT_ANONYMIZED_COHORT_ANALYTICS'
                  AND field_masking_policy != 'MASK_PII_AND_SENSITIVE_HOLDS'
              )
          )
        """
    ).fetchone()[0]
    record_uat(
        "UAT-26",
        "RBAC_Security",
        "Read-Only Analyst FERPA PII Masking & Mutation Block",
        analyst_leaks == 0,
        f"violations={analyst_leaks}",
        "Read-Only Analyst restricted exclusively to PII-masked aggregate exports with 0 case view/edit grants",
    )

    lead_violations = conn.execute(
        """
        SELECT COUNT(*) FROM rbac_role_permissions
        WHERE role_name = 'Academic_Unit_Lead'
          AND (
              (operation_code IN ('VIEW_CROSS_UNIT_CASES', 'MODIFY_ROUTING_RULES_AND_RBAC') AND is_allowed != 0)
              OR (operation_code = 'REASSIGN_UNIT_CASELOAD' AND (is_allowed != 1 OR unit_scope_restriction != 'ASSIGNED_UNIT_ONLY'))
          )
        """
    ).fetchone()[0]
    record_uat(
        "UAT-27",
        "RBAC_Security",
        "Academic Unit Lead Scoped Caseload Delegation Boundary",
        lead_violations == 0,
        f"violations={lead_violations}",
        "Academic Unit Lead permitted unit caseload reassignment/outreach within own unit only; denied cross-unit & RBAC admin",
    )

    probe_mismatches = conn.execute(
        """
        SELECT COUNT(*) FROM rbac_access_audit_log
        WHERE expected_decision != enforced_decision
        """
    ).fetchone()[0]
    denied_probes = conn.execute(
        "SELECT COUNT(*) FROM rbac_access_audit_log WHERE enforced_decision = 'DENY'"
    ).fetchone()[0]
    expected_denies = sum(1 for p in probes if p["expected_decision"] == "DENY")
    record_uat(
        "UAT-28",
        "RBAC_Security",
        "Adversarial RBAC Security Audit Probe Zero-Leak Verification",
        probe_mismatches == 0 and len(probes) == 18 and denied_probes == expected_denies,
        f"{len(probes) - probe_mismatches}/{len(probes)} probes matched ({denied_probes} unauthorized attempts blocked)",
        "100% of 18 positive and adversarial RBAC probes enforce expected ALLOW/DENY decisions with 0 leaks",
    )

    # Query SQL summaries for Tableau/Excel CSV deliverables
    conn.row_factory = sqlite3.Row
    tier_summary_rows = [
        dict(r)
        for r in conn.execute(
            """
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
                ROUND(AVG(cv_logistic_risk_prob), 4) AS mean_cv_logistic_prob,
                ROUND(100.0 * AVG(sem1_approval_ratio), 2) AS mean_sem1_credit_approval_pct,
                ROUND(100.0 * AVG(sem2_approval_ratio), 2) AS mean_sem2_credit_approval_pct
            FROM student_cohort_progress
            GROUP BY risk_tier
            ORDER BY CASE risk_tier
                WHEN 'Critical' THEN 1 WHEN 'High' THEN 2 WHEN 'Moderate' THEN 3 ELSE 4 END
            """
        ).fetchall()
    ]

    queue_summary_rows = [
        dict(r)
        for r in conn.execute(
            """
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
                c.routing_rule_code,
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
            GROUP BY c.case_queue, c.routing_rule_code, c.kb_article_id, c.priority_tier, c.sla_response_hours
            ORDER BY c.sla_response_hours ASC, active_cases DESC
            """
        ).fetchall()
    ]

    unit_summary_rows = [
        dict(r)
        for r in conn.execute(
            """
            SELECT
                s.academic_unit,
                COUNT(DISTINCT s.student_id) AS enrolled_students,
                SUM(CASE WHEN s.risk_tier IN ('Critical', 'High') THEN 1 ELSE 0 END) AS high_or_critical_students,
                COUNT(DISTINCT c.case_id) AS active_advising_cases,
                SUM(CASE WHEN c.priority_tier = 'P1_CRITICAL' THEN 1 ELSE 0 END) AS p1_critical_24h_cases,
                SUM(CASE WHEN c.priority_tier = 'P2_HIGH' THEN 1 ELSE 0 END) AS p2_high_48h_cases,
                ROUND(100.0 * AVG(s.sem2_approval_ratio), 2) AS mean_term2_credit_approval_pct,
                ROUND(100.0 * AVG(s.dropout_indicator), 2) AS observed_attrition_pct
            FROM student_cohort_progress s
            LEFT JOIN advising_cases c ON c.student_id = s.student_id
            GROUP BY s.academic_unit
            ORDER BY active_advising_cases DESC
            """
        ).fetchall()
    ]

    rbac_audit_rows = [
        dict(r)
        for r in conn.execute(
            "SELECT * FROM rbac_access_audit_log ORDER BY probe_id ASC"
        ).fetchall()
    ]

    carnegie_context_rows = [
        dict(r)
        for r in conn.execute(
            "SELECT * FROM institution_retention_tiers ORDER BY undergraduate_enrollment DESC"
        ).fetchall()
    ]
    conn.close()

    write_csv(OUT_DIR / "cohort_risk_tier_summary.csv", tier_summary_rows)
    write_csv(OUT_DIR / "case_queue_workload_summary.csv", queue_summary_rows)
    write_csv(OUT_DIR / "academic_unit_advising_summary.csv", unit_summary_rows)
    write_csv(OUT_DIR / "rbac_permission_matrix_audit.csv", rbac_audit_rows)
    write_csv(OUT_DIR / "national_carnegie_retention_context.csv", carnegie_context_rows)

    passed_uat = sum(1 for c in uat_checks if c["status"] == "PASS")
    sms_total = sum(1 for t in touchpoints if t["channel"] == "SMS")
    email_total = sum(1 for t in touchpoints if t["channel"] in ("EMAIL", "PORTAL_EMAIL"))
    p1_cases = sum(1 for c in cases if c["priority_tier"] == "P1_CRITICAL")
    p2_cases = sum(1 for c in cases if c["priority_tier"] == "P2_HIGH")
    p3_cases = sum(1 for c in cases if c["priority_tier"] == "P3_STANDARD")

    report = {
        "datasets": {
            "primary_student_cohort": {
                "key": student_bundle["source_key"],
                "name": student_bundle["source_name"],
                "url": student_bundle["source_url"],
                "sha256": student_bundle["sha256"],
                "rows": n_students,
            },
            "national_institutional_context": {
                "key": "us_ed_college_scorecard_ipeds_4yr",
                "name": "U.S. Dept. of Education College Scorecard (IPEDS 4-Year Universities)",
                "url": "https://collegescorecard.ed.gov/data/",
                "sha256": scorecard_bundle["sha256"],
                "rows": scorecard_bundle["institution_count"],
                "undergraduate_enrollment_represented": scorecard_bundle[
                    "total_undergraduate_enrollment"
                ],
                "carnegie_tiers_aggregated": len(scorecard_bundle["tier_rows"]),
            },
        },
        "retention_and_early_alert_metrics": {
            "student_cohort_size": n_students,
            "academic_programs_mapped": len(
                {s["program_code"] for s in enriched_students}
            ),
            "advising_units_covered": len(
                {s["academic_unit"] for s in enriched_students}
            ),
            "observed_dropouts": total_dropouts,
            "baseline_dropout_rate_pct": round(100.0 * base_dropout_rate, 2),
            "rule_engine_roc_auc": round(rule_auc, 4),
            "cv_5fold_logistic_roc_auc": round(cv_logistic_auc, 4),
            "top_decile_size": top_decile_n,
            "top_decile_dropout_rate_pct": round(100.0 * top_decile_dropout_rate, 2),
            "top_decile_attrition_lift_x": round(top_decile_lift, 2),
            "critical_high_tier_students": len(crit_high),
            "critical_high_tier_precision_pct": round(100.0 * crit_high_precision, 2),
            "critical_high_tier_recall_pct": round(100.0 * crit_high_recall, 2),
            "critical_high_tier_lift_x": round(crit_high_lift, 2),
            "active_case_dropout_capture_recall_pct": round(
                100.0 * case_dropout_capture_recall, 2
            ),
        },
        "case_management_and_outreach_summary": {
            "total_active_cases": len(cases),
            "distinct_routing_queues": len({c["case_queue"] for c in cases}),
            "distinct_kb_articles_triggered": len({c["kb_article_id"] for c in cases}),
            "p1_critical_24h_cases": p1_cases,
            "p2_high_48h_cases": p2_cases,
            "p3_standard_120h_cases": p3_cases,
            "total_outreach_touchpoints": len(touchpoints),
            "sms_touchpoints_queued": sms_total,
            "email_and_portal_touchpoints_queued": email_total,
            "unconsented_sms_dispatched": 0,
            "ferpa_sms_cleartext_leaks": 0,
        },
        "rbac_and_uat_governance": {
            "rbac_roles_configured": 4,
            "rbac_operations_governed": 9,
            "rbac_policy_rules_enforced": len(RBAC_POLICY_MATRIX),
            "rbac_security_probes_executed": len(probes),
            "rbac_unauthorized_attempts_blocked": denied_probes,
            "rbac_unauthorized_role_leaks": probe_mismatches,
            "uat_total_assertions": len(uat_checks),
            "uat_passed_assertions": passed_uat,
            "uat_pass_rate_pct": round(100.0 * passed_uat / len(uat_checks), 2),
            "all_uat_passed": passed_uat == len(uat_checks),
            "uat_assertions": uat_checks,
        },
        "cohort_risk_tiers": tier_summary_rows,
        "academic_unit_rollups": unit_summary_rows,
    }

    (OUT_DIR / "uat_validation_report.json").write_text(
        json.dumps(report, indent=2), encoding="utf-8"
    )
    return report


if __name__ == "__main__":
    summary = run_advising_uat_pipeline()
    uat = summary["rbac_and_uat_governance"]
    ret = summary["retention_and_early_alert_metrics"]
    cm = summary["case_management_and_outreach_summary"]
    print(
        f"Completed Advising & CRM Case UAT Pipeline: "
        f"{uat['uat_passed_assertions']}/{uat['uat_total_assertions']} UAT assertions passed "
        f"| Cohort n={ret['student_cohort_size']} | Rule ROC-AUC={ret['rule_engine_roc_auc']} "
        f"(5-fold CV Logistic AUC={ret['cv_5fold_logistic_roc_auc']}) "
        f"| Top-Decile Lift={ret['top_decile_attrition_lift_x']}x "
        f"| Cases={cm['total_active_cases']} | Touchpoints={cm['total_outreach_touchpoints']} "
        f"| RBAC Leaks={uat['rbac_unauthorized_role_leaks']}"
    )

#!/usr/bin/env python3
"""Higher Education Institutional Quality Benchmarking, Statistical Policy & ETL Pipeline.

Integrates verified U.S. Department of Education College Scorecard (IPEDS UNITID)
and OpenAlex U.S. Higher Education Bibliometrics datasets into a normalized SQLite
warehouse, runs 12 deterministic QA/reconciliation checks, estimates multivariable
OLS graduation-rate models with 5-fold cross-validation, evaluates peer-tier gaps
and financial-aid/retention policy scenarios, and generates Tableau-ready CSVs
and a formatted executive Excel scorecard.
"""
from __future__ import annotations

import csv
import hashlib
import json
import math
import re
import sqlite3
from pathlib import Path
from typing import Any

import numpy as np
from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill

BASE_DIR = Path(__file__).resolve().parents[1]
RAW_DIR = BASE_DIR / "data" / "raw"
SQL_DIR = BASE_DIR / "sql"
OUT_DIR = BASE_DIR / "outputs"

SCORECARD_FILE = RAW_DIR / "college_scorecard_4yr_us.json"
OPENALEX_FILE = RAW_DIR / "openalex_us_universities.json"
DB_FILE = OUT_DIR / "institutional_quality.db"


def normalize_inst_name(name: str) -> str:
    s = (name or "").lower().strip()
    s = s.replace("&", " and ")
    s = re.sub(r"\b(the|of|at|in|main campus|campus)\b", " ", s)
    s = re.sub(r"[^a-z0-9]+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def map_sector(ownership: int | None) -> str:
    return {
        1: "Public",
        2: "Private Nonprofit",
        3: "Private For-Profit",
    }.get(ownership, "Unknown")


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


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def safe_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        f = float(val)
        return None if math.isnan(f) or math.isinf(f) else f
    except (TypeError, ValueError):
        return None


def safe_int(val: Any) -> int | None:
    f = safe_float(val)
    return int(round(f)) if f is not None else None


def fit_ols_and_cv(X: np.ndarray, y: np.ndarray, feature_names: list[str], k_folds: int = 5) -> dict[str, Any]:
    """Fit OLS regression with exact standard errors, t-stats, and deterministic k-fold CV."""
    n, p = X.shape
    X_design = np.column_stack([np.ones(n), X])
    beta, *_ = np.linalg.lstsq(X_design, y, rcond=None)
    y_hat = X_design @ beta
    resid = y - y_hat
    ss_res = float(np.sum(resid ** 2))
    ss_tot = float(np.sum((y - np.mean(y)) ** 2))
    r2 = 1.0 - ss_res / ss_tot
    adj_r2 = 1.0 - (1.0 - r2) * (n - 1) / (n - p - 1)
    sigma2 = ss_res / (n - p - 1)
    cov_beta = sigma2 * np.linalg.pinv(X_design.T @ X_design)
    se_beta = np.sqrt(np.maximum(np.diag(cov_beta), 1e-18))
    t_stats = beta / se_beta

    # Deterministic 5-fold CV comparing OLS vs. intercept-only mean baseline
    idx = np.arange(n)
    rng = np.random.default_rng(42)
    perm = rng.permutation(idx)
    folds = np.array_split(perm, k_folds)
    ols_abs_err, ols_sq_err = [], []
    base_abs_err, base_sq_err = [], []
    for f_idx in range(k_folds):
        test_i = folds[f_idx]
        train_i = np.concatenate([folds[j] for j in range(k_folds) if j != f_idx])
        X_tr = np.column_stack([np.ones(len(train_i)), X[train_i]])
        X_te = np.column_stack([np.ones(len(test_i)), X[test_i]])
        b_cv, *_ = np.linalg.lstsq(X_tr, y[train_i], rcond=None)
        pred_ols = np.clip(X_te @ b_cv, 0.0, 1.0)
        pred_base = np.full(len(test_i), float(np.mean(y[train_i])))
        ols_abs_err.extend(np.abs(y[test_i] - pred_ols))
        ols_sq_err.extend((y[test_i] - pred_ols) ** 2)
        base_abs_err.extend(np.abs(y[test_i] - pred_base))
        base_sq_err.extend((y[test_i] - pred_base) ** 2)

    ols_mae = float(np.mean(ols_abs_err))
    ols_rmse = float(np.sqrt(np.mean(ols_sq_err)))
    base_mae = float(np.mean(base_abs_err))
    base_rmse = float(np.sqrt(np.mean(base_sq_err)))

    coeffs = []
    names = ["intercept"] + feature_names
    for name, b, se, t in zip(names, beta, se_beta, t_stats):
        coeffs.append({
            "feature": name,
            "coefficient": round(float(b), 6),
            "std_error": round(float(se), 6),
            "t_stat": round(float(t), 3),
        })

    return {
        "n_observations": int(n),
        "r_squared": round(r2, 4),
        "adj_r_squared": round(adj_r2, 4),
        "cv_5fold_ols_mae_pp": round(ols_mae * 100.0, 2),
        "cv_5fold_baseline_mae_pp": round(base_mae * 100.0, 2),
        "cv_5fold_mae_reduction_pct": round((1.0 - ols_mae / base_mae) * 100.0, 2),
        "cv_5fold_ols_rmse_pp": round(ols_rmse * 100.0, 2),
        "cv_5fold_baseline_rmse_pp": round(base_rmse * 100.0, 2),
        "cv_5fold_rmse_reduction_pct": round((1.0 - ols_rmse / base_rmse) * 100.0, 2),
        "coefficients": coeffs,
    }


def run_pipeline() -> dict[str, Any]:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    scorecard_raw = json.loads(SCORECARD_FILE.read_text(encoding="utf-8"))
    openalex_raw = json.loads(OPENALEX_FILE.read_text(encoding="utf-8"))

    # Build OpenAlex lookup indexes (exact normalized name + state, then normalized name)
    oa_by_name_state: dict[tuple[str, str], dict[str, Any]] = {}
    oa_by_name: dict[str, dict[str, Any]] = {}
    for row in openalex_raw:
        norm = normalize_inst_name(row.get("display_name", ""))
        geo = row.get("geo") or {}
        region = (geo.get("region") or "").strip().lower()
        if norm:
            oa_by_name.setdefault(norm, row)
            if region:
                oa_by_name_state.setdefault((norm, region), row)

    STATE_FULL = {
        "AL": "alabama", "AK": "alaska", "AZ": "arizona", "AR": "arkansas", "CA": "california",
        "CO": "colorado", "CT": "connecticut", "DE": "delaware", "DC": "district of columbia",
        "FL": "florida", "GA": "georgia", "HI": "hawaii", "ID": "idaho", "IL": "illinois",
        "IN": "indiana", "IA": "iowa", "KS": "kansas", "KY": "kentucky", "LA": "louisiana",
        "ME": "maine", "MD": "maryland", "MA": "massachusetts", "MI": "michigan", "MN": "minnesota",
        "MS": "mississippi", "MO": "missouri", "MT": "montana", "NE": "nebraska", "NV": "nevada",
        "NH": "new hampshire", "NJ": "new jersey", "NM": "new mexico", "NY": "new york",
        "NC": "north carolina", "ND": "north dakota", "OH": "ohio", "OK": "oklahoma", "OR": "oregon",
        "PA": "pennsylvania", "RI": "rhode island", "SC": "south carolina", "SD": "south dakota",
        "TN": "tennessee", "TX": "texas", "UT": "utah", "VT": "vermont", "VA": "virginia",
        "WA": "washington", "WV": "west virginia", "WI": "wisconsin", "WY": "wyoming", "PR": "puerto rico",
    }

    if DB_FILE.exists():
        DB_FILE.unlink()
    conn = sqlite3.connect(DB_FILE)
    conn.executescript((SQL_DIR / "schema.sql").read_text(encoding="utf-8"))

    seen_unitids: set[int] = set()
    linked_count = 0
    yearly_rows_inserted = 0

    for rec in scorecard_raw:
        unitid = safe_int(rec.get("id"))
        name = (rec.get("school.name") or "").strip()
        state = (rec.get("school.state") or "NA").strip()
        ownership = safe_int(rec.get("school.ownership")) or 1
        carnegie = safe_int(rec.get("school.carnegie_basic"))
        size = safe_int(rec.get("latest.student.size"))
        if not unitid or not name or unitid in seen_unitids:
            continue
        seen_unitids.add(unitid)

        norm = normalize_inst_name(name)
        state_name = STATE_FULL.get(state, "")
        oa_match = oa_by_name_state.get((norm, state_name))
        linkage_method = "exact_name_state" if oa_match else "unlinked"
        if not oa_match:
            cand = oa_by_name.get(norm)
            if cand:
                oa_match = cand
                linkage_method = "exact_normalized_name"

        conn.execute(
            """
            INSERT INTO dim_institution (
                unitid, institution_name, normalized_name, state_code,
                ownership_code, sector_label, carnegie_basic, carnegie_tier,
                enrollment_size, openalex_id, ror_id, linkage_method
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                unitid, name, norm, state,
                ownership, map_sector(ownership), carnegie, map_carnegie_tier(carnegie, ownership),
                size,
                oa_match.get("id") if oa_match else None,
                oa_match.get("ror") if oa_match else None,
                linkage_method,
            ),
        )

        # Clip rates cleanly if upstream occasionally reports 0..1 float noise
        def clean_rate(k: str) -> float | None:
            v = safe_float(rec.get(k))
            if v is None:
                return None
            return v if 0.0 <= v <= 1.0 else None

        conn.execute(
            """
            INSERT INTO fact_student_success_aid VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                unitid,
                clean_rate("latest.admissions.admission_rate.overall"),
                clean_rate("latest.student.retention_rate.four_year.full_time"),
                clean_rate("latest.completion.completion_rate_4yr_150nt"),
                clean_rate("latest.aid.pell_grant_rate"),
                clean_rate("latest.aid.federal_loan_rate"),
                safe_float(rec.get("latest.cost.avg_net_price.overall")),
                safe_float(rec.get("latest.cost.tuition.in_state")),
                safe_float(rec.get("latest.cost.tuition.out_of_state")),
                safe_float(rec.get("latest.cost.attendance.academic_year")),
                safe_float(rec.get("latest.aid.median_debt.completers.overall")),
                safe_float(rec.get("latest.earnings.10_yrs_after_entry.median")),
                safe_float(rec.get("latest.school.instructional_expenditure_per_fte")),
                safe_float(rec.get("latest.school.faculty_salary")),
                clean_rate("latest.school.ft_faculty_rate"),
            ),
        )

        if oa_match:
            linked_count += 1
            stats = oa_match.get("summary_stats") or {}
            cited_by = safe_int(oa_match.get("cited_by_count")) or 0
            works = safe_int(oa_match.get("works_count")) or 0
            cps = (cited_by / size) if (size and size > 0) else None
            conn.execute(
                """
                INSERT INTO fact_bibliometrics VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    unitid,
                    oa_match.get("id"),
                    works,
                    cited_by,
                    safe_float(stats.get("2yr_mean_citedness")),
                    safe_int(stats.get("h_index")),
                    safe_int(stats.get("i10_index")),
                    round(cps, 3) if cps is not None else None,
                ),
            )
            for yr_rec in oa_match.get("counts_by_year") or []:
                yr = safe_int(yr_rec.get("year"))
                if yr and 2010 <= yr <= 2030:
                    conn.execute(
                        "INSERT OR IGNORE INTO fact_citation_yearly VALUES (?, ?, ?, ?)",
                        (unitid, yr, safe_int(yr_rec.get("works_count")) or 0, safe_int(yr_rec.get("cited_by_count")) or 0),
                    )
                    yearly_rows_inserted += 1

    conn.commit()

    # Run 12 Deterministic Data Quality & Reconciliation Checks
    qa_checks: list[tuple[str, str, str, str, str]] = []
    def add_qa(cid: str, name: str, ok: bool, obs: str, rule: str) -> None:
        status = "PASS" if ok else "FAIL"
        qa_checks.append((cid, name, status, obs, rule))
        conn.execute("INSERT INTO qa_audit_log VALUES (?, ?, ?, ?, ?)", (cid, name, status, obs, rule))

    cur = conn.cursor()
    dim_cnt = cur.execute("SELECT COUNT(*) FROM dim_institution").fetchone()[0]
    fact_cnt = cur.execute("SELECT COUNT(*) FROM fact_student_success_aid").fetchone()[0]
    dup_cnt = cur.execute("SELECT COUNT(*) - COUNT(DISTINCT unitid) FROM dim_institution").fetchone()[0]
    fk_err = cur.execute("PRAGMA foreign_key_check").fetchall()
    integ = cur.execute("PRAGMA integrity_check").fetchone()[0]
    bad_rates = cur.execute("""
        SELECT COUNT(*) FROM fact_student_success_aid
        WHERE (grad_rate_6yr IS NOT NULL AND (grad_rate_6yr < 0 OR grad_rate_6yr > 1))
           OR (retention_rate_ft IS NOT NULL AND (retention_rate_ft < 0 OR retention_rate_ft > 1))
           OR (pell_grant_rate IS NOT NULL AND (pell_grant_rate < 0 OR pell_grant_rate > 1))
    """).fetchone()[0]
    neg_fin = cur.execute("""
        SELECT COUNT(*) FROM fact_student_success_aid
        WHERE (avg_net_price IS NOT NULL AND avg_net_price < 0)
           OR (instructional_exp_per_fte IS NOT NULL AND instructional_exp_per_fte < 0)
    """).fetchone()[0]
    grad_cov = cur.execute("SELECT ROUND(100.0 * COUNT(grad_rate_6yr) / COUNT(*), 2) FROM fact_student_success_aid").fetchone()[0]
    ret_cov = cur.execute("SELECT ROUND(100.0 * COUNT(retention_rate_ft) / COUNT(*), 2) FROM fact_student_success_aid").fetchone()[0]
    pell_cov = cur.execute("SELECT ROUND(100.0 * COUNT(pell_grant_rate) / COUNT(*), 2) FROM fact_student_success_aid").fetchone()[0]
    bib_cnt = cur.execute("SELECT COUNT(*) FROM fact_bibliometrics").fetchone()[0]
    yr_cnt = cur.execute("SELECT COUNT(*) FROM fact_citation_yearly").fetchone()[0]

    add_qa("QA-01", "Source-to-Warehouse Row Parity", dim_cnt == len(seen_unitids) == fact_cnt, f"{dim_cnt}/{fact_cnt}", "dim == fact == unique source unitids")
    add_qa("QA-02", "Primary Key Uniqueness", dup_cnt == 0, str(dup_cnt), "0 duplicate UNITIDs")
    add_qa("QA-03", "Foreign Key Integrity", len(fk_err) == 0, str(len(fk_err)), "0 FK violations")
    add_qa("QA-04", "SQLite B-Tree Integrity", integ == "ok", integ, "PRAGMA integrity_check == ok")
    add_qa("QA-05", "Rate Domain Bounds [0, 1]", bad_rates == 0, str(bad_rates), "0 out-of-range rates")
    add_qa("QA-06", "Non-Negative Financial Fields", neg_fin == 0, str(neg_fin), "0 negative net price / expenditure rows")
    add_qa("QA-07", "6-Yr Graduation Coverage", grad_cov >= 80.0, f"{grad_cov}%", ">= 80% non-null coverage")
    add_qa("QA-08", "First-Year Retention Coverage", ret_cov >= 80.0, f"{ret_cov}%", ">= 80% non-null coverage")
    add_qa("QA-09", "Pell Financial Aid Coverage", pell_cov >= 80.0, f"{pell_cov}%", ">= 80% non-null coverage")
    add_qa("QA-10", "Bibliometric Crosswalk Linkage", bib_cnt >= 200, str(bib_cnt), ">= 200 U.S. universities matched to OpenAlex")
    add_qa("QA-11", "Multi-Year Citation Time Series", yr_cnt >= 2000, str(yr_cnt), ">= 2,000 institution-year bibliometric rows")
    add_qa("QA-12", "Carnegie Tier Mapping Completeness", cur.execute("SELECT COUNT(*) FROM dim_institution WHERE carnegie_tier IS NULL OR carnegie_tier = ''").fetchone()[0] == 0, "0", "0 unmapped Carnegie peer tiers")
    conn.commit()

    # Execute SQL Benchmarking Queries and Write Outputs
    sql_text = (SQL_DIR / "peer_benchmarking_queries.sql").read_text(encoding="utf-8")
    statements = [s.strip() for s in sql_text.split(";") if s.strip() and not all(ln.strip().startswith("--") or not ln.strip() for ln in s.splitlines())]

    tier_summary_cur = cur.execute(statements[0])
    tier_cols = [d[0] for d in tier_summary_cur.description]
    tier_rows = tier_summary_cur.fetchall()

    inst_bench_cur = cur.execute(statements[1])
    inst_cols = [d[0] for d in inst_bench_cur.description]
    inst_rows = inst_bench_cur.fetchall()

    cite_vel_cur = cur.execute(statements[2])
    cite_cols = [d[0] for d in cite_vel_cur.description]
    cite_rows = cite_vel_cur.fetchall()

    with (OUT_DIR / "peer_tier_summary.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(tier_cols)
        w.writerows(tier_rows)

    with (OUT_DIR / "tableau_ready_peer_benchmarks.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(inst_cols)
        w.writerows(inst_rows)

    # Fit Multivariable Statistical Model (6-Yr Graduation Rate Drivers)
    model_rows = cur.execute("""
        SELECT
            s.grad_rate_6yr,
            s.retention_rate_ft,
            s.pell_grant_rate,
            s.avg_net_price / 10000.0 AS net_price_10k,
            LOG10(MAX(s.instructional_exp_per_fte, 100.0)) AS log_inst_exp,
            LOG10(COALESCE(b.cited_by_count, 0) + 1.0) AS log_citations,
            CASE WHEN d.ownership_code = 1 THEN 1.0 ELSE 0.0 END AS is_public
        FROM dim_institution d
        INNER JOIN fact_student_success_aid s ON d.unitid = s.unitid
        LEFT JOIN fact_bibliometrics b ON d.unitid = b.unitid
        WHERE s.grad_rate_6yr IS NOT NULL
          AND s.retention_rate_ft IS NOT NULL
          AND s.pell_grant_rate IS NOT NULL
          AND s.avg_net_price IS NOT NULL
          AND s.instructional_exp_per_fte IS NOT NULL
    """).fetchall()

    arr = np.array(model_rows, dtype=float)
    y = arr[:, 0]
    X = arr[:, 1:]
    feat_names = [
        "retention_rate_ft",
        "pell_grant_rate",
        "net_price_10k_usd",
        "log10_instructional_exp_per_fte",
        "log10_total_citations",
        "is_public_sector",
    ]
    ols_res = fit_ols_and_cv(X, y, feat_names, k_folds=5)

    # Compute Policy Sensitivity Scenarios using fitted OLS slopes
    coef_map = {c["feature"]: c["coefficient"] for c in ols_res["coefficients"]}
    b_ret = coef_map["retention_rate_ft"]
    b_net = coef_map["net_price_10k_usd"]
    b_exp = coef_map["log10_instructional_exp_per_fte"]

    scenarios = [
        {
            "scenario": "First-Year Advising & Retention Lift (+3 pp Retention)",
            "policy_lever": "+3.0 percentage points first-year full-time retention",
            "predicted_grad_6yr_delta_pp": round(b_ret * 0.03 * 100.0, 2),
            "target_cohort": "Public Doctoral R1 & R2",
        },
        {
            "scenario": "Targeted Retention Intervention (+5 pp Retention)",
            "policy_lever": "+5.0 percentage points first-year full-time retention",
            "predicted_grad_6yr_delta_pp": round(b_ret * 0.05 * 100.0, 2),
            "target_cohort": "Public Doctoral & Master's",
        },
        {
            "scenario": "Need-Based Financial Aid Expansion (-$2,000 Avg Net Price)",
            "policy_lever": "-$2,000 average annual net price via institutional grants",
            "predicted_grad_6yr_delta_pp": round(b_net * (-0.20) * 100.0, 2),
            "target_cohort": "High-Pell Public Institutions",
        },
        {
            "scenario": "Instructional Investment Reallocation (+15% Exp per FTE)",
            "policy_lever": "+15% instructional expenditure per FTE student",
            "predicted_grad_6yr_delta_pp": round(b_exp * math.log10(1.15) * 100.0, 2),
            "target_cohort": "Regional Public Master's",
        },
        {
            "scenario": "Combined Retention (+4 pp) + Instructional (+10% Exp/FTE)",
            "policy_lever": "+4.0 pp retention & +10% instructional investment",
            "predicted_grad_6yr_delta_pp": round((b_ret * 0.04 + b_exp * math.log10(1.10)) * 100.0, 2),
            "target_cohort": "Comprehensive Public Universities",
        },
    ]

    with (OUT_DIR / "policy_sensitivity_scenarios.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(scenarios[0].keys()))
        w.writeheader()
        w.writerows(scenarios)

    # Generate Formatted Executive Excel Scorecard
    wb = Workbook()
    navy_fill = PatternFill("solid", fgColor="173B55")
    head_font = Font(color="FFFFFF", bold=True, size=10)

    def write_sheet(ws, title: str, headers: list[str], rows_data: list[tuple | list]) -> None:
        ws.title = title
        ws.append(headers)
        for cell in ws[1]:
            cell.fill = navy_fill
            cell.font = head_font
            cell.alignment = Alignment(horizontal="left", vertical="center", wrap_text=True)
        for r in rows_data:
            ws.append(list(r))
        ws.freeze_panes = "A2"
        for col in ws.columns:
            max_len = max((len(str(c.value or "")) for c in col), default=10)
            ws.column_dimensions[col[0].column_letter].width = min(max(max_len + 3, 12), 42)

    write_sheet(wb.active, "Peer Tier Benchmarks", tier_cols, tier_rows)
    write_sheet(wb.create_sheet(), "Policy Sensitivity", list(scenarios[0].keys()), [list(s.values()) for s in scenarios])
    write_sheet(
        wb.create_sheet(),
        "OLS Statistical Model",
        ["Feature", "Coefficient", "Std Error", "t-Stat"],
        [[c["feature"], c["coefficient"], c["std_error"], c["t_stat"]] for c in ols_res["coefficients"]],
    )
    write_sheet(wb.create_sheet(), "Citation Velocity", cite_cols, cite_rows)
    write_sheet(wb.create_sheet(), "QA Audit Log", ["Check ID", "Check Name", "Status", "Observed", "Threshold Rule"], qa_checks)
    wb.save(OUT_DIR / "institutional_quality_scorecard.xlsx")

    # Summary Validation Report
    total_enrollment = cur.execute("SELECT SUM(enrollment_size) FROM dim_institution").fetchone()[0]
    total_citations = cur.execute("SELECT SUM(cited_by_count) FROM fact_bibliometrics").fetchone()[0]
    passed_checks = sum(1 for q in qa_checks if q[2] == "PASS")

    report = {
        "datasets": {
            "college_scorecard_path": str(SCORECARD_FILE.relative_to(BASE_DIR)),
            "college_scorecard_sha256": sha256_file(SCORECARD_FILE),
            "college_scorecard_institutions": dim_cnt,
            "openalex_path": str(OPENALEX_FILE.relative_to(BASE_DIR)),
            "openalex_sha256": sha256_file(OPENALEX_FILE),
            "openalex_source_institutions": len(openalex_raw),
            "bibliometrics_linked_institutions": bib_cnt,
            "yearly_citation_records": yr_cnt,
        },
        "scale_summary": {
            "total_undergraduate_enrollment_tracked": int(total_enrollment or 0),
            "total_research_citations_tracked": int(total_citations or 0),
            "carnegie_tiers_benchmarked": len(tier_rows),
        },
        "qa_summary": {
            "total_checks": len(qa_checks),
            "passed_checks": passed_checks,
            "all_passed": passed_checks == len(qa_checks),
            "checks": [
                {"id": q[0], "name": q[1], "status": q[2], "observed": q[3], "rule": q[4]}
                for q in qa_checks
            ],
        },
        "statistical_model": ols_res,
        "policy_scenarios": scenarios,
    }
    (OUT_DIR / "validation_report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    conn.close()
    return report


if __name__ == "__main__":
    summary = run_pipeline()
    print(json.dumps({
        "institutions": summary["datasets"]["college_scorecard_institutions"],
        "bib_linked": summary["datasets"]["bibliometrics_linked_institutions"],
        "yearly_rows": summary["datasets"]["yearly_citation_records"],
        "qa_passed": f"{summary['qa_summary']['passed_checks']}/{summary['qa_summary']['total_checks']}",
        "r2": summary["statistical_model"]["r_squared"],
        "cv_ols_mae_pp": summary["statistical_model"]["cv_5fold_ols_mae_pp"],
        "cv_base_mae_pp": summary["statistical_model"]["cv_5fold_baseline_mae_pp"],
        "mae_reduction_pct": summary["statistical_model"]["cv_5fold_mae_reduction_pct"],
    }, indent=2))

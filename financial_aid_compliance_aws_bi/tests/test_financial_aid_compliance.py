"""Unit tests for Financial Aid Compliance, AWS BI, Kafka QA & Terraform IaC Suite."""
from __future__ import annotations

import csv
import json
import re
import unittest
from pathlib import Path

import duckdb
from openpyxl import load_workbook

from financial_aid_compliance_aws_bi.run_pipeline import (
    DUCKDB_PATH,
    EXCEL_REPORT_PATH,
    FALLBACK_SCORECARD_SHA256,
    OFFICIAL_CSV_EXPECTED_SHA256,
    OUT_DIR,
    POWERBI_DOC_PATH,
    SQL_DIR,
    SUBMODULE_DIR,
    TERRAFORM_DIR,
    VALIDATION_SUMMARY_PATH,
    run_pipeline,
)


def _strip_hcl_comments_and_heredocs(text: str) -> str:
    """Remove HCL heredocs and line comments for structural brace/quote validation."""
    cleaned_lines: list[str] = []
    heredoc_delim: str | None = None
    for line in text.splitlines():
        if heredoc_delim is not None:
            if line.strip() == heredoc_delim:
                heredoc_delim = None
            continue
        hd_match = re.search(r"<<-?([A-Z0-9_]+)\s*$", line)
        if hd_match:
            heredoc_delim = hd_match.group(1)
            cleaned_lines.append(line[: hd_match.start()])
            continue
        # Strip # and // comments outside quotes
        in_str = False
        escaped = False
        out_chars: list[str] = []
        i = 0
        while i < len(line):
            ch = line[i]
            if escaped:
                out_chars.append(ch)
                escaped = False
            elif ch == "\\" and in_str:
                out_chars.append(ch)
                escaped = True
            elif ch == '"':
                in_str = not in_str
                out_chars.append(ch)
            elif not in_str and ch == "#":
                break
            elif not in_str and ch == "/" and i + 1 < len(line) and line[i + 1] == "/":
                break
            else:
                out_chars.append(ch)
            i += 1
        cleaned_lines.append("".join(out_chars))
    return "\n".join(cleaned_lines)


def _check_balanced_delimiters(text: str) -> bool:
    """Verify balanced {}, [], () outside quoted string literals."""
    pairs = {"}": "{", "]": "[", ")": "("}
    stack: list[str] = []
    in_str = False
    escaped = False
    for ch in text:
        if escaped:
            escaped = False
            continue
        if ch == "\\" and in_str:
            escaped = True
            continue
        if ch == '"':
            in_str = not in_str
            continue
        if in_str:
            continue
        if ch in "{[(":
            stack.append(ch)
        elif ch in "}])":
            if not stack or stack[-1] != pairs[ch]:
                return False
            stack.pop()
    return (not in_str) and (len(stack) == 0)


class TestFinancialAidComplianceAWSBI(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.report = run_pipeline(force_offline_fallback=False)

    def test_dataset_sha256_integrity_and_scale(self) -> None:
        ds = self.report["dataset"]
        self.assertEqual(ds["mode"], "primary_official_csv")
        self.assertEqual(ds["sha256"], OFFICIAL_CSV_EXPECTED_SHA256)
        self.assertEqual(ds["rows"], 6272)

        scale = self.report["scale_and_compliance_summary"]
        self.assertEqual(scale["total_institutions"], 6272)
        self.assertEqual(scale["states_and_territories_covered"], 59)
        self.assertGreater(scale["total_ugds_enrollment"], 14_000_000)
        self.assertGreater(scale["total_est_pell_recipients"], 5_000_000)
        self.assertGreater(scale["total_est_loan_recipients"], 4_000_000)
        self.assertGreater(scale["total_est_debt_volume_usd"], 190_000_000_000.0)

    def test_all_16_pre_and_post_qa_checks_pass_with_zero_variance(self) -> None:
        qa = self.report["qa_reconciliation_summary"]
        self.assertTrue(qa["all_passed"])
        self.assertEqual(qa["total_checks"], 16)
        self.assertEqual(qa["pre_implementation_checks"], 6)
        self.assertEqual(qa["post_implementation_checks"], 10)
        self.assertEqual(qa["passed_checks"], 16)
        self.assertEqual(qa["pass_rate_pct"], 100.0)
        self.assertEqual(qa["max_reconciliation_variance"], 0.0)
        for chk in qa["checks"]:
            self.assertEqual(chk["status"], "PASS", f"QA failed: {chk['check_id']}")
            self.assertEqual(chk["variance_value"], 0.0, f"Non-zero variance: {chk['check_id']}")

    def test_kafka_stream_topology_and_replay_idempotency(self) -> None:
        kafka = self.report["kafka_stream_summary"]
        self.assertEqual(len(kafka["topics_configured"]), 4)
        self.assertEqual(kafka["partitions_per_topic"], 6)
        self.assertEqual(kafka["unique_events_emitted"], 25088)
        self.assertEqual(kafka["simulated_replay_duplicates_injected"], 500)
        self.assertEqual(kafka["duplicates_suppressed_by_idempotency_guard"], 500)
        self.assertEqual(kafka["deduplicated_ledger_events"], 25088)
        self.assertEqual(kafka["residual_duplicate_event_ids"], 0)

    def test_duckdb_warehouse_parity_and_compliance_views(self) -> None:
        self.assertTrue(DUCKDB_PATH.is_file())
        conn = duckdb.connect(str(DUCKDB_PATH), read_only=True)
        try:
            dim_cnt = conn.execute("SELECT COUNT(*) FROM dim_title4_institution").fetchall()[0][0]
            fact_cnt = conn.execute(
                "SELECT COUNT(*) FROM fact_title4_disbursement_compliance"
            ).fetchall()[0][0]
            kafka_cnt = conn.execute(
                "SELECT COUNT(*) FROM kafka_disbursement_event_ledger"
            ).fetchall()[0][0]
            missed_hcm2 = conn.execute(
                """
                SELECT COUNT(*) FROM vw_title4_institution_compliance_scorecard
                WHERE hcm2_flag = 1 AND compliance_risk_tier != 'Critical Oversight'
                """
            ).fetchall()[0][0]
            qa_rows = conn.execute(
                "SELECT COUNT(*) FROM qa_reconciliation_audit_log WHERE status = 'PASS'"
            ).fetchall()[0][0]
        finally:
            conn.close()

        self.assertEqual(dim_cnt, 6272)
        self.assertEqual(fact_cnt, 6272)
        self.assertEqual(kafka_cnt, 25088)
        self.assertEqual(missed_hcm2, 0)
        self.assertEqual(qa_rows, 16)

    def test_ml_risk_classifiers_and_isolation_forest_anomaly_metrics(self) -> None:
        ml = self.report["ml_risk_and_anomaly_scoring"]
        dflt = ml["borrower_default_risk_model"]
        earn = ml["earnings_threshold_risk_model"]
        anom = ml["multivariate_anomaly_detection"]

        self.assertGreater(dflt["hist_gradient_boosting"]["roc_auc"], 0.94)
        self.assertGreater(
            dflt["hist_gradient_boosting"]["roc_auc"],
            dflt["logistic_baseline"]["roc_auc"],
        )
        self.assertGreater(dflt["hist_gradient_boosting"]["top_decile_lift_x"], 2.3)

        self.assertGreater(earn["hist_gradient_boosting"]["roc_auc"], 0.94)
        self.assertGreater(
            earn["hist_gradient_boosting"]["roc_auc"],
            earn["logistic_baseline"]["roc_auc"],
        )
        self.assertGreater(earn["hist_gradient_boosting"]["top_decile_lift_x"], 3.4)

        self.assertGreater(anom["active_institutions_scored"], 5000)
        self.assertGreater(anom["anomalies_flagged"], 250)
        self.assertGreater(anom["hcm2_enrichment_lift_x"], 2.0)

    def test_offline_fallback_pipeline_reconciles_cleanly(self) -> None:
        fb_report = run_pipeline(force_offline_fallback=True)
        self.assertEqual(fb_report["dataset"]["mode"], "offline_fallback_json")
        self.assertEqual(fb_report["dataset"]["sha256"], FALLBACK_SCORECARD_SHA256)
        self.assertEqual(fb_report["dataset"]["rows"], 898)
        self.assertTrue(fb_report["qa_reconciliation_summary"]["all_passed"])
        self.assertEqual(fb_report["qa_reconciliation_summary"]["max_reconciliation_variance"], 0.0)
        # Restore primary DuckDB warehouse after fallback run
        run_pipeline(force_offline_fallback=False)

    def test_terraform_hcl_syntax_structure_and_aws_resources(self) -> None:
        main_tf = TERRAFORM_DIR / "main.tf"
        vars_tf = TERRAFORM_DIR / "variables.tf"
        outs_tf = TERRAFORM_DIR / "outputs.tf"

        for tf_path in (main_tf, vars_tf, outs_tf):
            self.assertTrue(tf_path.is_file(), f"Missing Terraform file: {tf_path.name}")
            raw = tf_path.read_text(encoding="utf-8")
            stripped = _strip_hcl_comments_and_heredocs(raw)
            self.assertTrue(
                _check_balanced_delimiters(stripped),
                f"Unbalanced HCL delimiters or quotes in {tf_path.name}",
            )
            # Ensure no hardcoded AWS access keys or plain-text master passwords
            self.assertNotRegex(raw, r"AKIA[0-9A-Z]{16}")
            self.assertNotRegex(raw, r'admin_user_password\s*=\s*"[^"]+"')

        main_text = main_tf.read_text(encoding="utf-8")
        required_resources = [
            'resource "aws_kms_key"',
            'resource "aws_s3_bucket" "compliance_lake"',
            'resource "aws_s3_bucket_public_access_block" "compliance_lake"',
            'resource "aws_msk_configuration"',
            'resource "aws_msk_cluster"',
            'resource "aws_glue_catalog_database"',
            'resource "aws_glue_catalog_table" "bronze_kafka_events"',
            'resource "aws_glue_catalog_table" "gold_title4_compliance"',
            'resource "aws_glue_job"',
            'resource "aws_redshiftserverless_namespace"',
            'resource "aws_redshiftserverless_workgroup"',
            'resource "aws_athena_workgroup"',
            'resource "aws_athena_named_query"',
        ]
        for res in required_resources:
            self.assertIn(res, main_text, f"Missing Terraform resource declaration: {res}")

        vars_text = vars_tf.read_text(encoding="utf-8")
        var_blocks = re.findall(r'variable\s+"([^"]+)"\s*\{', vars_text)
        self.assertGreaterEqual(len(var_blocks), 10)
        self.assertEqual(len(var_blocks), len(re.findall(r"\bdescription\s*=", vars_text)))

        outs_text = outs_tf.read_text(encoding="utf-8")
        out_blocks = re.findall(r'output\s+"([^"]+)"\s*\{', outs_text)
        self.assertGreaterEqual(len(out_blocks), 10)
        self.assertEqual(len(out_blocks), len(re.findall(r"\bvalue\s*=", outs_text)))

    def test_outputs_sql_docs_and_excel_workbook_exist(self) -> None:
        self.assertTrue(VALIDATION_SUMMARY_PATH.is_file())
        parsed = json.loads(VALIDATION_SUMMARY_PATH.read_text(encoding="utf-8"))
        self.assertEqual(parsed["qa_reconciliation_summary"]["passed_checks"], 16)

        for fname in (
            "powerbi_sector_compliance_summary.csv",
            "powerbi_state_title4_scorecard.csv",
            "powerbi_kafka_topic_audit.csv",
            "qa_reconciliation_audit_log.csv",
        ):
            fpath = OUT_DIR / fname
            self.assertTrue(fpath.is_file(), f"Missing output CSV: {fname}")
            with fpath.open(encoding="utf-8") as fh:
                rows = list(csv.DictReader(fh))
            self.assertGreater(len(rows), 0)

        self.assertTrue(EXCEL_REPORT_PATH.is_file())
        wb = load_workbook(EXCEL_REPORT_PATH, read_only=True)
        self.assertEqual(
            wb.sheetnames,
            [
                "Sector_Compliance",
                "State_Title4_Scorecard",
                "Kafka_Topic_Audit",
                "QA_Reconciliation_Log",
            ],
        )
        wb.close()

        for path in (
            POWERBI_DOC_PATH,
            SUBMODULE_DIR / "README.md",
            SQL_DIR / "redshift_athena_ddl.sql",
            SQL_DIR / "warehouse_schema.sql",
            SQL_DIR / "compliance_views_tsql_plsql.sql",
            SQL_DIR / "qa_reconciliation_queries.sql",
        ):
            self.assertTrue(path.is_file(), f"Missing file: {path}")
            self.assertGreater(path.stat().st_size, 500)


if __name__ == "__main__":
    unittest.main()

"""Automated data-integrity, reconciliation, and statistical model tests."""
import json
import sqlite3
import unittest
from pathlib import Path

from src.etl_and_benchmarking import DB_FILE, OUT_DIR, run_pipeline


class TestInstitutionalQualityBenchmarking(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.report = run_pipeline()

    def test_all_qa_checks_pass(self) -> None:
        self.assertTrue(self.report["qa_summary"]["all_passed"])
        self.assertEqual(self.report["qa_summary"]["passed_checks"], 12)

    def test_database_integrity_and_counts(self) -> None:
        conn = sqlite3.connect(DB_FILE)
        dim_cnt = conn.execute("SELECT COUNT(*) FROM dim_institution").fetchone()[0]
        fact_cnt = conn.execute("SELECT COUNT(*) FROM fact_student_success_aid").fetchone()[0]
        bib_cnt = conn.execute("SELECT COUNT(*) FROM fact_bibliometrics").fetchone()[0]
        conn.close()
        self.assertGreaterEqual(dim_cnt, 800)
        self.assertEqual(dim_cnt, fact_cnt)
        self.assertGreaterEqual(bib_cnt, 200)

    def test_ols_outperforms_baseline_in_cv(self) -> None:
        sm = self.report["statistical_model"]
        self.assertGreater(sm["r_squared"], 0.60)
        self.assertLess(sm["cv_5fold_ols_mae_pp"], sm["cv_5fold_baseline_mae_pp"])
        self.assertGreater(sm["cv_5fold_mae_reduction_pct"], 40.0)

    def test_outputs_exist_and_nonempty(self) -> None:
        for fname in (
            "tableau_ready_peer_benchmarks.csv",
            "peer_tier_summary.csv",
            "policy_sensitivity_scenarios.csv",
            "institutional_quality_scorecard.xlsx",
            "validation_report.json",
        ):
            p = OUT_DIR / fname
            self.assertTrue(p.is_file(), f"Missing output: {fname}")
            self.assertGreater(p.stat().st_size, 100)


if __name__ == "__main__":
    unittest.main()

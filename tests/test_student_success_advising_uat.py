"""Unit tests for Student Success Advising, CRM Case Routing & Automated UAT Suite."""
from __future__ import annotations

import csv
import sqlite3
import unittest

from student_success_advising_uat.run_advising_uat import (
    DB_PATH,
    OUT_DIR,
    SCORECARD_EXPECTED_SHA256,
    SUBMODULE_DIR,
    UCI_EXPECTED_CSV_SHA256,
    check_rbac_access,
    load_student_records_with_fallback,
    run_advising_uat_pipeline,
)


class TestStudentSuccessAdvisingUAT(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.report = run_advising_uat_pipeline()

    def test_all_28_uat_assertions_pass(self) -> None:
        gov = self.report["rbac_and_uat_governance"]
        self.assertTrue(gov["all_uat_passed"])
        self.assertEqual(gov["uat_total_assertions"], 28)
        self.assertEqual(gov["uat_passed_assertions"], 28)
        self.assertEqual(gov["uat_pass_rate_pct"], 100.0)

    def test_dataset_sha256_provenance_and_scale(self) -> None:
        ds = self.report["datasets"]
        self.assertEqual(
            ds["primary_student_cohort"]["sha256"], UCI_EXPECTED_CSV_SHA256
        )
        self.assertEqual(ds["primary_student_cohort"]["rows"], 4424)
        self.assertEqual(
            ds["national_institutional_context"]["sha256"], SCORECARD_EXPECTED_SHA256
        )
        self.assertEqual(ds["national_institutional_context"]["rows"], 898)
        self.assertEqual(
            ds["national_institutional_context"]["carnegie_tiers_aggregated"], 10
        )
        self.assertGreater(
            ds["national_institutional_context"]["undergraduate_enrollment_represented"],
            7_900_000,
        )

    def test_early_alert_risk_discrimination_and_lift(self) -> None:
        ret = self.report["retention_and_early_alert_metrics"]
        self.assertEqual(ret["student_cohort_size"], 4424)
        self.assertEqual(ret["academic_programs_mapped"], 17)
        self.assertEqual(ret["advising_units_covered"], 5)
        self.assertGreater(ret["rule_engine_roc_auc"], 0.90)
        self.assertGreater(ret["cv_5fold_logistic_roc_auc"], 0.90)
        self.assertGreater(ret["top_decile_attrition_lift_x"], 2.90)
        self.assertGreater(ret["top_decile_dropout_rate_pct"], 95.0)

        tiers = self.report["cohort_risk_tiers"]
        rates = [t["observed_dropout_rate_pct"] for t in tiers]
        self.assertEqual([t["risk_tier"] for t in tiers], ["Critical", "High", "Moderate", "Low"])
        self.assertTrue(rates[0] > rates[1] > rates[2] > rates[3])

    def test_crm_case_queue_precedence_and_sla_invariants(self) -> None:
        cm = self.report["case_management_and_outreach_summary"]
        self.assertEqual(cm["total_active_cases"], 2490)
        self.assertEqual(cm["distinct_routing_queues"], 6)
        self.assertEqual(cm["distinct_kb_articles_triggered"], 6)
        self.assertEqual(
            cm["p1_critical_24h_cases"]
            + cm["p2_high_48h_cases"]
            + cm["p3_standard_120h_cases"],
            cm["total_active_cases"],
        )

        conn = sqlite3.connect(DB_PATH)
        bad_sla = conn.execute(
            """
            SELECT COUNT(*) FROM advising_cases
            WHERE (priority_tier = 'P1_CRITICAL' AND sla_response_hours != 24)
               OR (priority_tier = 'P2_HIGH' AND sla_response_hours != 48)
               OR (priority_tier = 'P3_STANDARD' AND sla_response_hours != 120)
            """
        ).fetchone()[0]
        fk_violations = len(conn.execute("PRAGMA foreign_key_check").fetchall())
        conn.close()
        self.assertEqual(bad_sla, 0)
        self.assertEqual(fk_violations, 0)

    def test_tcpa_sms_opt_in_and_ferpa_redaction_compliance(self) -> None:
        cm = self.report["case_management_and_outreach_summary"]
        self.assertEqual(cm["unconsented_sms_dispatched"], 0)
        self.assertEqual(cm["ferpa_sms_cleartext_leaks"], 0)
        self.assertGreater(cm["sms_touchpoints_queued"], 3000)
        self.assertGreater(cm["email_and_portal_touchpoints_queued"], 2500)

    def test_rbac_security_matrix_and_adversarial_probes(self) -> None:
        gov = self.report["rbac_and_uat_governance"]
        self.assertEqual(gov["rbac_policy_rules_enforced"], 36)
        self.assertEqual(gov["rbac_security_probes_executed"], 18)
        self.assertEqual(gov["rbac_unauthorized_role_leaks"], 0)

        # Direct unit boundary checks on RBAC evaluator
        self.assertEqual(
            check_rbac_access("Advisor", "UNIT_HEALTH_NURSING", "UNIT_BUSINESS_MGMT", "VIEW_ASSIGNED_UNIT_CASES", 0)[0],
            "DENY",
        )
        self.assertEqual(
            check_rbac_access("Read_Only_Analyst", "ALL_UNITS", "ALL_UNITS", "EXPORT_ANONYMIZED_COHORT_ANALYTICS", 1)[0],
            "DENY",
        )
        self.assertEqual(
            check_rbac_access("Read_Only_Analyst", "ALL_UNITS", "ALL_UNITS", "EXPORT_ANONYMIZED_COHORT_ANALYTICS", 0)[0],
            "ALLOW",
        )
        self.assertEqual(
            check_rbac_access("System_Admin", "ALL_UNITS", "UNIT_ENG_AGRI_SCI", "VIEW_CROSS_UNIT_CASES", 1)[0],
            "ALLOW",
        )

    def test_scorecard_offline_fallback_loader(self) -> None:
        fallback = load_student_records_with_fallback(force_scorecard_fallback=True)
        self.assertEqual(fallback["source_key"], "ipeds_scorecard_cohort_fallback")
        self.assertEqual(fallback["sha256"], SCORECARD_EXPECTED_SHA256)
        self.assertEqual(len(fallback["records"]), 898)

    def test_outputs_and_functional_docs_exist(self) -> None:
        expected_outputs = (
            "uat_validation_report.json",
            "cohort_risk_tier_summary.csv",
            "case_queue_workload_summary.csv",
            "academic_unit_advising_summary.csv",
            "rbac_permission_matrix_audit.csv",
            "national_carnegie_retention_context.csv",
        )
        for fname in expected_outputs:
            fpath = OUT_DIR / fname
            self.assertTrue(fpath.is_file(), f"Missing output file: {fname}")
            self.assertGreater(fpath.stat().st_size, 150)

        # Verify queue summary CSV case counts reconcile with active cases
        with (OUT_DIR / "case_queue_workload_summary.csv").open(encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        self.assertEqual(sum(int(r["active_cases"]) for r in rows), 2490)
        for r in rows:
            self.assertLessEqual(
                int(r["historical_dropouts_captured"]), int(r["active_cases"])
            )

        for doc_rel in (
            "README.md",
            "docs/functional_requirements_and_process_flows.md",
            "sql/advising_uat_schema.sql",
            "sql/advising_analytical_queries.sql",
        ):
            dpath = SUBMODULE_DIR / doc_rel
            self.assertTrue(dpath.is_file(), f"Missing documentation/SQL file: {doc_rel}")
            self.assertGreater(dpath.stat().st_size, 500)


if __name__ == "__main__":
    unittest.main()

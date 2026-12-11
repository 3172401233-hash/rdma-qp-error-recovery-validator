import json
import tempfile
import unittest
from pathlib import Path

from rdma_qp_recovery_validator.cli import main
from rdma_qp_recovery_validator.performance import evaluate_slo, run_guard_benchmark


class PerformanceTests(unittest.TestCase):
    def test_deterministic_slo_model_meets_task_gates(self) -> None:
        slo = evaluate_slo(seed=81724, recovery_elapsed_s=1.27)
        self.assertTrue(slo["passed"], msg=repr(slo["checks"]))
        self.assertGreaterEqual(slo["throughput_ratio"], 0.80)
        self.assertLessEqual(slo["p99_ratio"], 1.15)
        self.assertLessEqual(slo["recovery_elapsed_s"], 2.0)

    def test_real_threaded_guard_probe_is_consistent(self) -> None:
        result = run_guard_benchmark(operations=256, workers=8, seed=81724)
        self.assertTrue(result["passed"], msg=repr(result))
        self.assertEqual(result["failure_count"], 0)
        self.assertTrue(result["invariant_ok"])
        self.assertTrue(result["memory_within_budget"])
        self.assertGreater(result["throughput_ops_s"], 0.0)


class CliTests(unittest.TestCase):
    def test_acceptance_cli_writes_passing_report(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            report_path = Path(directory) / "acceptance.json"
            exit_code = main(
                ["acceptance", "--quick", "--seed", "81724", "--json", str(report_path)]
            )
            self.assertEqual(exit_code, 0)
            report = json.loads(report_path.read_text(encoding="utf-8"))
            self.assertTrue(report["success"])
            self.assertEqual(report["summary"]["failed_check_count"], 0)

    def test_benchmark_cli_writes_report(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            report_path = Path(directory) / "benchmark.json"
            exit_code = main(
                ["benchmark", "--operations", "32", "--workers", "4", "--json", str(report_path)]
            )
            self.assertEqual(exit_code, 0)
            report = json.loads(report_path.read_text(encoding="utf-8"))
            self.assertTrue(report["passed"])
            self.assertEqual(report["operations"], 32)


if __name__ == "__main__":
    unittest.main()

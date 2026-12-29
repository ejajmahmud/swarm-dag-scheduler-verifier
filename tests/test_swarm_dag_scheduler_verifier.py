import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from swarm_dag_scheduler_verifier import DagValidationError, verify_swarm_dag
from swarm_dag_scheduler_verifier.cli import main


class TestSwarmDagSchedulerVerifier(unittest.TestCase):
    def _clean_dag(self):
        return {
            "worker_pools": {"coder": 2, "tester": 1},
            "tasks": [
                {"id": "plan", "role": "coder", "duration_ms": 100, "deps": [], "write_paths": ["PLAN.md"]},
                {"id": "mod_a", "role": "coder", "duration_ms": 400, "deps": ["plan"], "write_paths": ["src/a/"]},
                {"id": "mod_b", "role": "coder", "duration_ms": 150, "deps": ["plan"], "write_paths": ["src/b/"]},
                {"id": "test", "role": "tester", "duration_ms": 200, "deps": ["mod_a", "mod_b"], "read_paths": ["src/"]},
            ],
        }

    def test_valid_dag_cpm_and_critical_path(self):
        report = verify_swarm_dag(self._clean_dag())
        self.assertTrue(report.valid)
        self.assertTrue(report.acyclic)
        self.assertEqual(report.unconstrained_makespan_ms, 700)
        self.assertEqual(report.constrained_makespan_ms, 700)
        self.assertEqual(report.critical_path, ("plan", "mod_a", "test"))
        self.assertEqual(report.shard_conflicts, ())

    def test_detects_dependency_cycle_and_missing_dep(self):
        cyclic = {
            "tasks": [
                {"id": "t1", "role": "coder", "duration_ms": 50, "deps": ["t2"]},
                {"id": "t2", "role": "coder", "duration_ms": 50, "deps": ["t1"]},
            ]
        }
        rep = verify_swarm_dag(cyclic)
        self.assertFalse(rep.valid)
        self.assertFalse(rep.acyclic)
        self.assertGreaterEqual(len(rep.cycle_path), 3)

        missing = {"tasks": [{"id": "t1", "role": "coder", "duration_ms": 10, "deps": ["ghost"]}]}
        rep2 = verify_swarm_dag(missing)
        self.assertFalse(rep2.valid)
        self.assertEqual(rep2.missing_dependencies, ("t1->ghost",))

    def test_detects_role_saturation_and_constrained_delay(self):
        spec = {
            "worker_pools": {"coder": 1},
            "tasks": [
                {"id": "a", "role": "coder", "duration_ms": 100, "deps": [], "write_paths": ["a.py"]},
                {"id": "b", "role": "coder", "duration_ms": 100, "deps": [], "write_paths": ["b.py"]},
            ],
        }
        rep = verify_swarm_dag(spec, fail_on_saturation=True)
        self.assertFalse(rep.valid)
        self.assertEqual(rep.unconstrained_makespan_ms, 100)
        self.assertEqual(rep.constrained_makespan_ms, 200)
        self.assertTrue(rep.role_saturation[0].saturated)
        self.assertEqual(rep.role_saturation[0].unconstrained_peak, 2)

    def test_detects_concurrent_write_and_write_read_shard_conflicts(self):
        spec = {
            "worker_pools": {"coder": 3},
            "tasks": [
                {"id": "w1", "role": "coder", "duration_ms": 50, "deps": [], "write_paths": ["src/core/"]},
                {"id": "w2", "role": "coder", "duration_ms": 50, "deps": [], "write_paths": ["src/core/auth.py"]},
                {"id": "r1", "role": "coder", "duration_ms": 50, "deps": [], "read_paths": ["src/core/auth.py"]},
            ],
        }
        rep = verify_swarm_dag(spec)
        self.assertFalse(rep.valid)
        kinds = {c.kind for c in rep.shard_conflicts}
        self.assertIn("write_write", kinds)
        self.assertIn("write_read", kinds)

    def test_invalid_spec_raises_error(self):
        with self.assertRaises(DagValidationError):
            verify_swarm_dag({"tasks": []})
        with self.assertRaises(DagValidationError):
            verify_swarm_dag({"worker_pools": {"coder": 0}, "tasks": [{"id": "a", "duration_ms": 10}]})

    def test_cli_demo_and_input_modes(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = main(["--demo", "--json"])
        self.assertEqual(rc, 0)
        demo_out = json.loads(buf.getvalue())
        self.assertFalse(demo_out["valid"])
        self.assertGreaterEqual(len(demo_out["shard_conflicts"]), 1)

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "dag.json"
            p.write_text(json.dumps(self._clean_dag()), encoding="utf-8")
            out = io.StringIO()
            with redirect_stdout(out):
                rc2 = main(["--input", str(p), "--json"])
            self.assertEqual(rc2, 0)
            self.assertTrue(json.loads(out.getvalue())["valid"])


if __name__ == "__main__":
    unittest.main()

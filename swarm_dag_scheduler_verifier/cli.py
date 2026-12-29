"""CLI entrypoint for swarm-dag-scheduler-verifier."""
import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

from .core import DagValidationError, verify_swarm_dag


def _demo_spec() -> Dict[str, Any]:
    return {
        "worker_pools": {"architect": 1, "coder": 2, "tester": 1},
        "tasks": [
            {"id": "spec", "role": "architect", "duration_ms": 120, "deps": [], "write_paths": ["docs/spec.md"]},
            {"id": "auth", "role": "coder", "duration_ms": 300, "deps": ["spec"], "write_paths": ["src/auth/"]},
            {"id": "billing", "role": "coder", "duration_ms": 220, "deps": ["spec"], "write_paths": ["src/billing/"]},
            {"id": "docs_api", "role": "coder", "duration_ms": 180, "deps": ["spec"], "write_paths": ["src/auth/readme.md"]},
            {"id": "e2e", "role": "tester", "duration_ms": 200, "deps": ["auth", "billing", "docs_api"], "read_paths": ["src/"]},
        ],
    }


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="swarm-dag-scheduler-verifier",
        description="Verify multi-agent task DAGs for cycles, critical-path latency, role saturation, and shard conflicts.",
    )
    parser.add_argument("--demo", action="store_true", help="Run built-in swarm DAG verification demo")
    parser.add_argument("--input", type=str, help="Path to DAG spec JSON file")
    parser.add_argument("--fail-on-saturation", action="store_true", help="Fail when any worker role is oversubscribed")
    parser.add_argument("--json", action="store_true", help="Emit JSON output")
    args = parser.parse_args(argv)

    if args.demo:
        report = verify_swarm_dag(_demo_spec(), fail_on_saturation=args.fail_on_saturation).to_dict()
        if args.json:
            print(json.dumps({"demo": True, **report}, indent=2))
        else:
            print(f"demo valid={report['valid']} makespan_ms={report['constrained_makespan_ms']} conflicts={len(report['shard_conflicts'])}")
        return 0

    if not args.input:
        parser.error("Provide --input <path> or --demo")

    try:
        spec = json.loads(Path(args.input).read_text(encoding="utf-8"))
        report_obj = verify_swarm_dag(spec, fail_on_saturation=args.fail_on_saturation)
    except (OSError, json.JSONDecodeError, DagValidationError) as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 2

    out = report_obj.to_dict()
    if args.json:
        print(json.dumps(out, indent=2))
    else:
        print(
            f"valid={out['valid']} acyclic={out['acyclic']} "
            f"unconstrained_ms={out['unconstrained_makespan_ms']} "
            f"constrained_ms={out['constrained_makespan_ms']} "
            f"shard_conflicts={len(out['shard_conflicts'])}"
        )
    return 0 if report_obj.valid else 1


if __name__ == "__main__":
    raise SystemExit(main())

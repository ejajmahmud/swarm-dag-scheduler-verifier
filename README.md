# Swarm DAG Scheduler Verifier ⚡

<p align="center">
  <img src="assets/architecture.svg" alt="Swarm DAG Scheduler Verifier Architecture" width="100%">
</p>

<p align="center">
  <a href="https://github.com/ejajmahmud/swarm-dag-scheduler-verifier/releases"><img src="https://img.shields.io/github/v/release/ejajmahmud/swarm-dag-scheduler-verifier?color=blue&label=version" alt="GitHub release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License: MIT"></a>
  <a href="https://www.python.org/"><img src="https://img.shields.io/badge/python-3.9+-3776AB.svg?style=flat&logo=python&logoColor=white" alt="Python 3.9+"></a>
  <a href="https://github.com/ejajmahmud/swarm-dag-scheduler-verifier/actions"><img src="https://img.shields.io/badge/tests-passing-brightgreen.svg" alt="Tests"></a>
</p>

**Swarm DAG Scheduler Verifier** is a production-ready developer tool and connector: Verifies multi-agent task DAGs for dependency cycles, critical-path latency, worker-role saturation, and lock-free workspace shard partitioning.

---

## 🚀 Problem Statement

Multi-agent swarm plans frequently introduce hidden dependency cycles, oversubscribe scarce specialist worker pools, or schedule concurrent tasks that write to overlapping repository paths without lock-free shard boundaries.

---

## ⚡ Architecture Flow

```mermaid
flowchart LR
    DAG["Swarm Task DAG & Role Pools"] --> Graph["Cycle & Dependency Checker"]
    Graph --> CPM["Critical Path Latency Engine"]
    Graph --> Sim["Role Capacity Simulator"]
    Graph --> Shard["Concurrent Workspace Shard Verifier"]
    CPM --> Report["SwarmDagReport"]
    Sim --> Report
    Shard --> Report
```

---

## 📊 Performance Benchmarks

| Metric | Ad-Hoc Task List | Basic Topo Sort | Swarm DAG Scheduler Verifier | Improvement |
|---|---|---|---|---|
| Concurrent Write Races | Runtime merge conflict | Not checked | Static happens-before shard check | **Zero workspace races** |
| Critical-Path Bottlenecks | Trial-and-error | Missing timing | Exact CPM slack & constrained makespan | **Predictable swarm SLA** |
| Role Oversubscription | Hidden queue stalls | Ignored | Peak-concurrency & pool simulation | **Right-sized worker pools** |

---

## 🛠️ Installation & Quickstart

```bash
pip install swarm_dag_scheduler_verifier
```

### Python API

```python
from swarm_dag_scheduler_verifier import verify_swarm_dag

spec = {
    "worker_pools": {"coder": 2, "reviewer": 1},
    "tasks": [
        {"id": "plan", "role": "coder", "duration_ms": 100, "deps": [], "write_paths": ["docs/plan.md"]},
        {"id": "api", "role": "coder", "duration_ms": 300, "deps": ["plan"], "write_paths": ["src/api/"]},
        {"id": "ui", "role": "coder", "duration_ms": 250, "deps": ["plan"], "write_paths": ["src/ui/"]},
        {"id": "audit", "role": "reviewer", "duration_ms": 150, "deps": ["api", "ui"], "read_paths": ["src/"]},
    ],
}
report = verify_swarm_dag(spec)
print(report.valid, report.critical_path, report.constrained_makespan_ms)
```

### CLI Usage

```bash
swarm-dag-scheduler-verifier --help
```

---

## 📄 License

MIT License © 2026 Ejaj Mahmud

"""Core graph verifier for multi-agent swarm task DAGs."""
from collections import deque
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Set, Tuple


class DagValidationError(ValueError):
    """Raised when the swarm DAG specification is structurally invalid."""


@dataclass(frozen=True)
class TaskNode:
    """Single task in a swarm execution DAG."""

    task_id: str
    role: str
    duration_ms: int
    deps: Tuple[str, ...]
    write_paths: Tuple[str, ...]
    read_paths: Tuple[str, ...]
    priority: int = 0


@dataclass(frozen=True)
class TaskScheduleInfo:
    """CPM and capacity-constrained timing metrics for a task."""

    task_id: str
    role: str
    duration_ms: int
    earliest_start: int
    earliest_finish: int
    latest_start: int
    latest_finish: int
    slack_ms: int
    is_critical: bool
    scheduled_start: int
    scheduled_finish: int

    def to_dict(self) -> Dict[str, Any]:
        return {
            "task_id": self.task_id,
            "role": self.role,
            "duration_ms": self.duration_ms,
            "earliest_start": self.earliest_start,
            "earliest_finish": self.earliest_finish,
            "latest_start": self.latest_start,
            "latest_finish": self.latest_finish,
            "slack_ms": self.slack_ms,
            "is_critical": self.is_critical,
            "scheduled_start": self.scheduled_start,
            "scheduled_finish": self.scheduled_finish,
        }


@dataclass(frozen=True)
class RoleSaturationFinding:
    """Worker-role concurrency vs pool capacity analysis."""

    role: str
    pool_capacity: int
    unconstrained_peak: int
    total_work_ms: int
    saturated: bool
    utilization: float

    def to_dict(self) -> Dict[str, Any]:
        return {
            "role": self.role,
            "pool_capacity": self.pool_capacity,
            "unconstrained_peak": self.unconstrained_peak,
            "total_work_ms": self.total_work_ms,
            "saturated": self.saturated,
            "utilization": self.utilization,
        }


@dataclass(frozen=True)
class ShardConflict:
    """Concurrent workspace path collision between two independent tasks."""

    task_a: str
    task_b: str
    kind: str  # write_write | write_read
    path_a: str
    path_b: str
    detail: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "task_a": self.task_a,
            "task_b": self.task_b,
            "kind": self.kind,
            "path_a": self.path_a,
            "path_b": self.path_b,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class SwarmDagReport:
    """Full verification report for a swarm DAG."""

    valid: bool
    acyclic: bool
    cycle_path: Tuple[str, ...]
    missing_dependencies: Tuple[str, ...]
    unconstrained_makespan_ms: int
    constrained_makespan_ms: int
    critical_path: Tuple[str, ...]
    topological_order: Tuple[str, ...]
    task_schedules: Tuple[TaskScheduleInfo, ...]
    role_saturation: Tuple[RoleSaturationFinding, ...]
    shard_conflicts: Tuple[ShardConflict, ...]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "valid": self.valid,
            "acyclic": self.acyclic,
            "cycle_path": list(self.cycle_path),
            "missing_dependencies": list(self.missing_dependencies),
            "unconstrained_makespan_ms": self.unconstrained_makespan_ms,
            "constrained_makespan_ms": self.constrained_makespan_ms,
            "critical_path": list(self.critical_path),
            "topological_order": list(self.topological_order),
            "task_schedules": [t.to_dict() for t in self.task_schedules],
            "role_saturation": [r.to_dict() for r in self.role_saturation],
            "shard_conflicts": [s.to_dict() for s in self.shard_conflicts],
        }


def _normalize_path(raw: str) -> str:
    p = raw.strip().replace("\\", "/")
    while p.startswith("./"):
        p = p[2:]
    p = p.rstrip("/")
    return p or "."


def _paths_overlap(pa: str, pb: str) -> bool:
    a = _normalize_path(pa)
    b = _normalize_path(pb)
    if a == "." or b == ".":
        return True
    if a == b:
        return True
    return a.startswith(b + "/") or b.startswith(a + "/")


def _parse_spec(spec: Dict[str, Any]) -> Tuple[Dict[str, TaskNode], Dict[str, int]]:
    if not isinstance(spec, dict):
        raise DagValidationError("DAG spec must be a dictionary")
    raw_tasks = spec.get("tasks")
    if not isinstance(raw_tasks, list) or not raw_tasks:
        raise DagValidationError("DAG spec 'tasks' must be a non-empty list")

    raw_pools = spec.get("worker_pools", {})
    if not isinstance(raw_pools, dict):
        raise DagValidationError("'worker_pools' must be a dictionary")
    pools: Dict[str, int] = {}
    for role, cap in raw_pools.items():
        if not isinstance(cap, int) or isinstance(cap, bool) or cap < 1:
            raise DagValidationError(f"Pool capacity for role {role!r} must be an integer >= 1")
        pools[str(role)] = cap

    nodes: Dict[str, TaskNode] = {}
    for idx, item in enumerate(raw_tasks):
        if not isinstance(item, dict):
            raise DagValidationError(f"Task at index {idx} must be a dictionary")
        tid = str(item.get("id") or item.get("task_id") or "").strip()
        if not tid:
            raise DagValidationError(f"Task at index {idx} requires a non-empty 'id'")
        if tid in nodes:
            raise DagValidationError(f"Duplicate task id: {tid!r}")
        role = str(item.get("role") or "default").strip()
        dur = item.get("duration_ms", 0)
        if not isinstance(dur, int) or isinstance(dur, bool) or dur < 0:
            raise DagValidationError(f"Task {tid!r} duration_ms must be an integer >= 0")
        deps = tuple(str(d) for d in item.get("deps", item.get("dependencies", [])) or [])
        writes = tuple(_normalize_path(str(p)) for p in item.get("write_paths", []) or [])
        reads = tuple(_normalize_path(str(p)) for p in item.get("read_paths", []) or [])
        prio = int(item.get("priority", 0))
        nodes[tid] = TaskNode(
            task_id=tid,
            role=role,
            duration_ms=dur,
            deps=deps,
            write_paths=writes,
            read_paths=reads,
            priority=prio,
        )
    return nodes, pools


def _find_cycle(nodes: Dict[str, TaskNode]) -> Tuple[str, ...]:
    # 0=unvisited, 1=visiting, 2=done
    state: Dict[str, int] = {tid: 0 for tid in nodes}
    stack: List[str] = []

    def dfs(curr: str) -> Optional[Tuple[str, ...]]:
        state[curr] = 1
        stack.append(curr)
        for dep in nodes[curr].deps:
            if dep not in nodes:
                continue
            if state[dep] == 1:
                idx = stack.index(dep)
                return tuple(stack[idx:] + [dep])
            if state[dep] == 0:
                found = dfs(dep)
                if found:
                    return found
        stack.pop()
        state[curr] = 2
        return None

    for tid in sorted(nodes):
        if state[tid] == 0:
            cycle = dfs(tid)
            if cycle:
                return cycle
    return ()


def _compute_ancestors(nodes: Dict[str, TaskNode], topo: Tuple[str, ...]) -> Dict[str, Set[str]]:
    anc: Dict[str, Set[str]] = {tid: set() for tid in topo}
    for tid in topo:
        for dep in nodes[tid].deps:
            anc[tid].add(dep)
            anc[tid].update(anc[dep])
    return anc


def _simulate_constrained(
    nodes: Dict[str, TaskNode],
    pools: Dict[str, int],
    latest_start: Dict[str, int],
) -> Tuple[Dict[str, Tuple[int, int]], int]:
    """Capacity-constrained list scheduler prioritized by smallest latest_start then priority."""
    children: Dict[str, List[str]] = {tid: [] for tid in nodes}
    remaining_deps: Dict[str, int] = {}
    for tid, node in nodes.items():
        remaining_deps[tid] = len(node.deps)
        for dep in node.deps:
            children[dep].append(tid)

    ready: Set[str] = {tid for tid, cnt in remaining_deps.items() if cnt == 0}
    running: List[Tuple[int, str]] = []  # (finish_time, tid)
    active_by_role: Dict[str, int] = {}
    scheduled: Dict[str, Tuple[int, int]] = {}
    now = 0

    while ready or running:
        started_any = True
        while started_any:
            started_any = False
            candidates = sorted(
                ready,
                key=lambda t: (latest_start[t], -nodes[t].priority, t),
            )
            for tid in candidates:
                role = nodes[tid].role
                cap = pools.get(role, 1)
                if active_by_role.get(role, 0) < cap:
                    ready.remove(tid)
                    finish = now + nodes[tid].duration_ms
                    scheduled[tid] = (now, finish)
                    if nodes[tid].duration_ms == 0:
                        for ch in children[tid]:
                            remaining_deps[ch] -= 1
                            if remaining_deps[ch] == 0:
                                ready.add(ch)
                    else:
                        active_by_role[role] = active_by_role.get(role, 0) + 1
                        running.append((finish, tid))
                    started_any = True
                    break

        if running:
            next_time = min(f for f, _ in running)
            now = next_time
            still_running: List[Tuple[int, str]] = []
            for finish, tid in running:
                if finish == now:
                    role = nodes[tid].role
                    active_by_role[role] -= 1
                    for ch in children[tid]:
                        remaining_deps[ch] -= 1
                        if remaining_deps[ch] == 0:
                            ready.add(ch)
                else:
                    still_running.append((finish, tid))
            running = still_running

    makespan = max((f for _, f in scheduled.values()), default=0)
    return scheduled, makespan


def verify_swarm_dag(spec: Dict[str, Any], fail_on_saturation: bool = False) -> SwarmDagReport:
    """Verify a swarm task DAG for cycles, CPM latency, role saturation, and shard races."""
    nodes, pools = _parse_spec(spec)

    missing_deps: List[str] = []
    for tid, node in nodes.items():
        for dep in node.deps:
            if dep == tid:
                missing_deps.append(f"{tid}->self")
            elif dep not in nodes:
                missing_deps.append(f"{tid}->{dep}")

    if missing_deps:
        return SwarmDagReport(
            valid=False,
            acyclic=False,
            cycle_path=(),
            missing_dependencies=tuple(sorted(missing_deps)),
            unconstrained_makespan_ms=0,
            constrained_makespan_ms=0,
            critical_path=(),
            topological_order=(),
            task_schedules=(),
            role_saturation=(),
            shard_conflicts=(),
        )

    cycle = _find_cycle(nodes)
    if cycle:
        return SwarmDagReport(
            valid=False,
            acyclic=False,
            cycle_path=cycle,
            missing_dependencies=(),
            unconstrained_makespan_ms=0,
            constrained_makespan_ms=0,
            critical_path=(),
            topological_order=(),
            task_schedules=(),
            role_saturation=(),
            shard_conflicts=(),
        )

    # Topological sort (Kahn)
    children: Dict[str, List[str]] = {tid: [] for tid in nodes}
    indegree: Dict[str, int] = {tid: len(node.deps) for tid, node in nodes.items()}
    for tid, node in nodes.items():
        for dep in node.deps:
            children[dep].append(tid)

    q = deque(sorted(tid for tid, deg in indegree.items() if deg == 0))
    topo: List[str] = []
    while q:
        curr = q.popleft()
        topo.append(curr)
        for ch in sorted(children[curr]):
            indegree[ch] -= 1
            if indegree[ch] == 0:
                q.append(ch)
    topo_tuple = tuple(topo)

    # Forward pass (CPM)
    es: Dict[str, int] = {}
    ef: Dict[str, int] = {}
    for tid in topo_tuple:
        start = max((ef[d] for d in nodes[tid].deps), default=0)
        es[tid] = start
        ef[tid] = start + nodes[tid].duration_ms

    unconstrained_makespan = max(ef.values(), default=0)

    # Backward pass (CPM)
    ls: Dict[str, int] = {}
    lf: Dict[str, int] = {}
    for tid in reversed(topo_tuple):
        finish = min((ls[ch] for ch in children[tid]), default=unconstrained_makespan)
        lf[tid] = finish
        ls[tid] = finish - nodes[tid].duration_ms

    slack: Dict[str, int] = {tid: ls[tid] - es[tid] for tid in topo_tuple}
    # Reconstruct one deterministic critical path from 0-slack tasks
    critical_nodes = [tid for tid in topo_tuple if slack[tid] == 0]
    crit_chain: List[str] = []
    if critical_nodes:
        curr = next((t for t in critical_nodes if es[t] == 0), critical_nodes[0])
        crit_chain.append(curr)
        while True:
            next_cands = [
                ch for ch in sorted(children[curr])
                if slack[ch] == 0 and es[ch] == ef[curr]
            ]
            if not next_cands:
                break
            curr = next_cands[0]
            crit_chain.append(curr)

    # Capacity-constrained simulation
    constrained_sched, constrained_makespan = _simulate_constrained(nodes, pools, ls)

    # Role saturation sweep across unconstrained CPM intervals
    roles_seen = sorted({n.role for n in nodes.values()} | set(pools.keys()))
    role_findings: List[RoleSaturationFinding] = []
    for role in roles_seen:
        cap = pools.get(role, 1)
        role_tasks = [n for n in nodes.values() if n.role == role]
        total_work = sum(t.duration_ms for t in role_tasks)
        events: List[Tuple[int, int]] = []
        for t in role_tasks:
            if t.duration_ms > 0:
                events.append((es[t.task_id], 1))
                events.append((ef[t.task_id], -1))
        events.sort(key=lambda e: (e[0], e[1]))  # -1 exits before +1 enters at same timestamp
        curr_active = 0
        peak = 0
        for _, delta in events:
            curr_active += delta
            if curr_active > peak:
                peak = curr_active
        util = round(total_work / (cap * constrained_makespan), 4) if constrained_makespan > 0 else 0.0
        role_findings.append(
            RoleSaturationFinding(
                role=role,
                pool_capacity=cap,
                unconstrained_peak=peak,
                total_work_ms=total_work,
                saturated=peak > cap,
                utilization=min(1.0, util),
            )
        )

    # Lock-free workspace shard check on concurrent task pairs (no happens-before path)
    ancestors = _compute_ancestors(nodes, topo_tuple)
    shard_conflicts: List[ShardConflict] = []
    sorted_ids = sorted(nodes.keys())
    for i in range(len(sorted_ids)):
        ta = nodes[sorted_ids[i]]
        for j in range(i + 1, len(sorted_ids)):
            tb = nodes[sorted_ids[j]]
            if ta.task_id in ancestors[tb.task_id] or tb.task_id in ancestors[ta.task_id]:
                continue
            found_pair = False
            for wa in ta.write_paths:
                for wb in tb.write_paths:
                    if _paths_overlap(wa, wb):
                        shard_conflicts.append(
                            ShardConflict(
                                ta.task_id, tb.task_id, "write_write", wa, wb,
                                f"Concurrent tasks '{ta.task_id}' and '{tb.task_id}' both write overlapping path '{wa}' / '{wb}'",
                            )
                        )
                        found_pair = True
                        break
                if found_pair:
                    break
            if found_pair:
                continue
            for wa in ta.write_paths:
                for rb in tb.read_paths:
                    if _paths_overlap(wa, rb):
                        shard_conflicts.append(
                            ShardConflict(
                                ta.task_id, tb.task_id, "write_read", wa, rb,
                                f"Concurrent write '{ta.task_id}' ({wa}) races with read '{tb.task_id}' ({rb})",
                            )
                        )
                        found_pair = True
                        break
                if found_pair:
                    break
            if found_pair:
                continue
            for wb in tb.write_paths:
                for ra in ta.read_paths:
                    if _paths_overlap(wb, ra):
                        shard_conflicts.append(
                            ShardConflict(
                                tb.task_id, ta.task_id, "write_read", wb, ra,
                                f"Concurrent write '{tb.task_id}' ({wb}) races with read '{ta.task_id}' ({ra})",
                            )
                        )
                        found_pair = True
                        break
                if found_pair:
                    break

    schedules = tuple(
        TaskScheduleInfo(
            task_id=tid,
            role=nodes[tid].role,
            duration_ms=nodes[tid].duration_ms,
            earliest_start=es[tid],
            earliest_finish=ef[tid],
            latest_start=ls[tid],
            latest_finish=lf[tid],
            slack_ms=slack[tid],
            is_critical=(slack[tid] == 0),
            scheduled_start=constrained_sched[tid][0],
            scheduled_finish=constrained_sched[tid][1],
        )
        for tid in topo_tuple
    )

    saturated_any = any(r.saturated for r in role_findings)
    valid = not shard_conflicts and (not fail_on_saturation or not saturated_any)

    return SwarmDagReport(
        valid=valid,
        acyclic=True,
        cycle_path=(),
        missing_dependencies=(),
        unconstrained_makespan_ms=unconstrained_makespan,
        constrained_makespan_ms=constrained_makespan,
        critical_path=tuple(crit_chain),
        topological_order=topo_tuple,
        task_schedules=schedules,
        role_saturation=tuple(role_findings),
        shard_conflicts=tuple(shard_conflicts),
    )

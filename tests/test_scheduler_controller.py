from __future__ import annotations

from types import SimpleNamespace
from typing import List

import pytest

from scheduler.controller import SlurmScheduler
from scheduler.planner import PlanResult


def _pod(
    name: str,
    *,
    namespace: str = "default",
    scheduler_name: str = "slurm-sched",
    node_name: str | None = None,
) -> SimpleNamespace:
    metadata = SimpleNamespace(name=name, namespace=namespace)
    spec = SimpleNamespace(scheduler_name=scheduler_name, node_name=node_name)
    return SimpleNamespace(metadata=metadata, spec=spec)


def _node(name: str) -> SimpleNamespace:
    metadata = SimpleNamespace(name=name)
    status = SimpleNamespace(conditions=[SimpleNamespace(type="Ready", status="True")])
    spec = SimpleNamespace(unschedulable=False)
    return SimpleNamespace(metadata=metadata, spec=spec, status=status)


def test_reconcile_tracks_evicted_victims(monkeypatch: pytest.MonkeyPatch) -> None:
    scheduler = SlurmScheduler(SimpleNamespace())
    pending = _pod("incoming")
    victim = _pod("victim", node_name="node-a")
    nodes = [_node("node-a")]

    monkeypatch.setattr(SlurmScheduler, "_list_scheduler_pods", lambda self: [pending, victim])
    monkeypatch.setattr(SlurmScheduler, "_list_nodes", lambda self: nodes)
    monkeypatch.setattr(SlurmScheduler, "_should_retry", lambda self, plan, pending, attempt: False)
    monkeypatch.setattr(SlurmScheduler, "_evict", lambda self, pod: None)
    monkeypatch.setattr(SlurmScheduler, "_bind", lambda self, pod, node_name: None)

    plan = PlanResult(bindings=[], preemptions=[victim])
    monkeypatch.setattr("scheduler.controller.plan_assignments", lambda state: plan)

    scheduler._reconcile()

    assert ("default", "victim") in scheduler.eviction_watchlist


def test_process_event_retries_after_victim_deletion(monkeypatch: pytest.MonkeyPatch) -> None:
    scheduler = SlurmScheduler(SimpleNamespace())
    scheduler.eviction_watchlist.add(("default", "victim"))
    called: List[int] = []
    monkeypatch.setattr(scheduler, "_reconcile", lambda retry_attempt=0: called.append(retry_attempt))

    scheduler._process_event(
        {"type": "DELETED", "object": _pod("victim")},
    )

    assert ("default", "victim") not in scheduler.eviction_watchlist
    assert called == [0]


def test_process_event_handles_pending_pod(monkeypatch: pytest.MonkeyPatch) -> None:
    scheduler = SlurmScheduler(SimpleNamespace())
    called: List[int] = []
    monkeypatch.setattr(scheduler, "_reconcile", lambda retry_attempt=0: called.append(retry_attempt))

    scheduler._process_event(
        {"type": "ADDED", "object": _pod("pending")},
    )

    assert called == [0]


def test_process_event_ignores_non_slurm_pod(monkeypatch: pytest.MonkeyPatch) -> None:
    scheduler = SlurmScheduler(SimpleNamespace())
    called: List[int] = []
    monkeypatch.setattr(scheduler, "_reconcile", lambda retry_attempt=0: called.append(retry_attempt))

    scheduler._process_event(
        {
            "type": "ADDED",
            "object": _pod("other", scheduler_name="default-scheduler"),
        },
    )

    assert called == []

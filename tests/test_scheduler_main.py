from __future__ import annotations

from types import SimpleNamespace
from typing import List

import pytest

import scheduler.main as scheduler_main
from scheduler.planner import PlanResult


def _pod(
    name: str,
    *,
    namespace: str = "default",
    scheduler_name: str = scheduler_main.SCHEDULER_NAME,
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


@pytest.fixture(autouse=True)
def clear_watchlist() -> None:
    scheduler_main.EVICTION_WATCHLIST.clear()


def test_reconcile_tracks_evicted_victims(monkeypatch: pytest.MonkeyPatch) -> None:
    pending = _pod("incoming")
    victim = _pod("victim", node_name="node-a")
    nodes = [_node("node-a")]

    monkeypatch.setattr(scheduler_main, "_list_scheduler_pods", lambda api: [pending, victim])
    monkeypatch.setattr(scheduler_main, "_list_nodes", lambda api: nodes)
    monkeypatch.setattr(scheduler_main, "_should_retry", lambda plan, pending, attempt: False)
    monkeypatch.setattr(scheduler_main, "_evict", lambda api, pod: None)
    monkeypatch.setattr(scheduler_main, "_bind", lambda api, pod, node: None)

    plan = PlanResult(bindings=[], preemptions=[victim])
    monkeypatch.setattr(scheduler_main, "plan_assignments", lambda state: plan)

    scheduler_main._reconcile(core_api=SimpleNamespace())

    assert ("default", "victim") in scheduler_main.EVICTION_WATCHLIST


def test_process_event_retries_after_victim_deletion(monkeypatch: pytest.MonkeyPatch) -> None:
    scheduler_main.EVICTION_WATCHLIST.add(("default", "victim"))
    called: List[int] = []

    def fake_reconcile(api, retry_attempt: int = 0) -> None:
        called.append(retry_attempt)

    monkeypatch.setattr(scheduler_main, "_reconcile", fake_reconcile)

    scheduler_main._process_event(
        SimpleNamespace(),
        {"type": "DELETED", "object": _pod("victim")},
    )

    assert ("default", "victim") not in scheduler_main.EVICTION_WATCHLIST
    assert called == [0]


def test_process_event_handles_pending_pod(monkeypatch: pytest.MonkeyPatch) -> None:
    called: List[int] = []
    monkeypatch.setattr(
        scheduler_main,
        "_reconcile",
        lambda api, retry_attempt=0: called.append(retry_attempt),
    )

    scheduler_main._process_event(
        SimpleNamespace(),
        {"type": "ADDED", "object": _pod("pending")},
    )

    assert called == [0]


def test_process_event_ignores_non_slurm_pod(monkeypatch: pytest.MonkeyPatch) -> None:
    called: List[int] = []
    monkeypatch.setattr(
        scheduler_main,
        "_reconcile",
        lambda api, retry_attempt=0: called.append(retry_attempt),
    )

    scheduler_main._process_event(
        SimpleNamespace(),
        {
            "type": "ADDED",
            "object": _pod("other", scheduler_name="default-scheduler"),
        },
    )

    assert called == []

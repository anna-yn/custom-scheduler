from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import List
import sys

sys.path.append(str(Path(__file__).resolve().parents[1]))

import pytest
from kubernetes.client.rest import ApiException

import scheduler.controller as controller_module
from scheduler.controller import SlurmScheduler
from scheduler.planner import PlanResult


def _pod(
    name: str,
    *,
    namespace: str = "default",
    scheduler_name: str = "slurm-sched",
    node_name: str | None = None,
    annotations: dict | None = None,
) -> SimpleNamespace:
    metadata = SimpleNamespace(name=name, namespace=namespace, annotations=annotations or {})
    spec = SimpleNamespace(scheduler_name=scheduler_name, node_name=node_name)
    return SimpleNamespace(metadata=metadata, spec=spec)


def _node(name: str) -> SimpleNamespace:
    metadata = SimpleNamespace(name=name)
    status = SimpleNamespace(conditions=[SimpleNamespace(type="Ready", status="True")])
    spec = SimpleNamespace(unschedulable=False)
    return SimpleNamespace(metadata=metadata, spec=spec, status=status)


class _StubCoreApi:
    def __init__(self, *, eviction_error: ApiException | None = None) -> None:
        self.evictions: List[tuple[str, str]] = []
        self.deletes: List[tuple[str, str]] = []
        self.events: List[tuple[str, object]] = []
        self._eviction_error = eviction_error

    def create_namespaced_pod_eviction(self, name: str, namespace: str, body: object) -> None:
        if self._eviction_error:
            raise self._eviction_error
        self.evictions.append((namespace, name))

    def delete_namespaced_pod(self, name: str, namespace: str, body: object) -> None:
        self.deletes.append((namespace, name))

    def create_namespaced_event(self, namespace: str, body: object) -> None:
        self.events.append((namespace, body))


def test_evict_requests_eviction() -> None:
    api = _StubCoreApi()
    scheduler = SlurmScheduler(api)
    pod = _pod("victim")

    scheduler._evict(pod)

    assert api.evictions == [("default", "victim")]
    assert api.deletes == []
    assert api.events == []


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


def test_evict_requests_eviction_before_delete_fallback() -> None:
    api = _StubCoreApi(eviction_error=ApiException(status=500, reason="boom"))
    scheduler = SlurmScheduler(api)
    pod = _pod("victim")

    scheduler._evict(pod)

    assert api.evictions == []
    assert api.deletes == [("default", "victim")]
    assert api.events == []


@pytest.mark.skipif(
    controller_module.V1Event is None, reason="Events client not available in Kubernetes SDK"
)
def test_emit_preemption_event_emits_custom_event() -> None:
    api = _StubCoreApi()
    scheduler = SlurmScheduler(api)
    preemptor = _pod(
        "priority-100",
        annotations={"sched.example.com/priority": "100"},
    )
    victim = _pod("victim", annotations={"sched.example.com/priority": "5"})

    scheduler._emit_preemption_event(victim, preemptor)

    assert len(api.events) == 1
    namespace, event = api.events[0]
    assert namespace == "default"
    assert getattr(event, "reason", "") == "Preempted"
    assert "priority-100" in getattr(event, "message", "")
    assert "100" in getattr(event, "message", "")
    assert "5" in getattr(event, "message", "")
    assert getattr(event, "type", "") == "Normal"


@pytest.mark.skipif(
    controller_module.V1Event is None, reason="Events client not available in Kubernetes SDK"
)
def test_emit_scheduled_event_reports_assignment() -> None:
    api = _StubCoreApi()
    scheduler = SlurmScheduler(api)
    pod = _pod("work", annotations={"sched.example.com/priority": "42"})

    scheduler._emit_scheduled_event(pod, "node-a")

    assert len(api.events) == 1
    namespace, event = api.events[0]
    assert namespace == "default"
    assert getattr(event, "reason", "") == "Scheduled"
    assert "work" in getattr(event, "message", "")
    assert "node-a" in getattr(event, "message", "")
    assert "42" in getattr(event, "message", "")
    assert getattr(event, "type", "") == "Normal"


@pytest.mark.skipif(
    controller_module.V1Event is None, reason="Events client not available in Kubernetes SDK"
)
def test_emit_gang_pending_events_reports_waiting_state() -> None:
    api = _StubCoreApi()
    scheduler = SlurmScheduler(api)

    unscheduled = [
        _pod(
            "gang-a",
            annotations={
                "sched.example.com/pod-group": "demo",
                "sched.example.com/pod-group-size": "3",
            },
        ),
        _pod(
            "gang-b",
            annotations={
                "sched.example.com/pod-group": "demo",
                "sched.example.com/pod-group-size": "3",
            },
        ),
    ]
    assigned = [
        _pod(
            "gang-running",
            node_name="node-1",
            annotations={
                "sched.example.com/pod-group": "demo",
                "sched.example.com/pod-group-size": "3",
            },
        )
    ]

    scheduler._emit_gang_pending_events(unscheduled, assigned, set())

    assert len(api.events) == 2
    reasons = {getattr(event, "reason", "") for _, event in api.events}
    assert reasons == {"GangPending"}
    for _, event in api.events:
        assert getattr(event, "type", "") == "Warning"
        message = getattr(event, "message", "")
        assert "Gang 'demo'" in message
        assert "1/3 pods ready" in message
        assert "need 2 nodes" in message

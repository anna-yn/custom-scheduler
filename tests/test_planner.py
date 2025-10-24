from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
import sys

sys.path.append(str(Path(__file__).resolve().parents[1]))

from scheduler.planner import plan_assignments


def _pod(name: str, offset: int = 0, annotations: dict | None = None):
    creation = datetime.now(tz=timezone.utc) + timedelta(seconds=offset)
    metadata = SimpleNamespace(
        name=name,
        namespace="default",
        creation_timestamp=creation,
        annotations=annotations or {},
    )
    spec = SimpleNamespace(node_name=None, scheduler_name="slurm-sched")
    return SimpleNamespace(metadata=metadata, spec=spec)


def _node(name: str, ready: bool = True, unschedulable: bool = False):
    condition = SimpleNamespace(type="Ready", status="True" if ready else "False")
    status = SimpleNamespace(conditions=[condition])
    spec = SimpleNamespace(unschedulable=unschedulable)
    metadata = SimpleNamespace(name=name)
    return SimpleNamespace(metadata=metadata, status=status, spec=spec)


def test_assigns_first_ready_node():
    pod = _pod("pod-a")
    nodes = [_node("node-a"), _node("node-b")]

    decisions = plan_assignments(
        {"pending_pods": [pod], "nodes": nodes, "occupied_nodes": []}
    )

    assert decisions and decisions[0][1].metadata.name == "node-a"


def test_respects_one_pod_per_node():
    pods = [_pod("pod-a"), _pod("pod-b", offset=1)]
    nodes = [_node("node-a"), _node("node-b")]

    decisions = plan_assignments(
        {"pending_pods": pods, "nodes": nodes, "occupied_nodes": {"node-a"}}
    )

    assert len(decisions) == 1
    assert decisions[0][0].metadata.name == "pod-a"
    assert decisions[0][1].metadata.name == "node-b"


def test_skips_unschedulable_or_not_ready_nodes():
    pod = _pod("pod-a")
    nodes = [
        _node("node-unsched", unschedulable=True),
        _node("node-not-ready", ready=False),
        _node("node-ready"),
    ]

    decisions = plan_assignments(
        {"pending_pods": [pod], "nodes": nodes, "occupied_nodes": []}
    )

    assert decisions and decisions[0][1].metadata.name == "node-ready"


def test_prioritizes_higher_priority_annotation():
    pods = [
        _pod("low", annotations={"sched.example.com/priority": "10"}),
        _pod("high", offset=1, annotations={"sched.example.com/priority": "100"}),
    ]
    nodes = [_node("node-a")]

    decisions = plan_assignments(
        {"pending_pods": pods, "nodes": nodes, "occupied_nodes": []}
    )

    assert len(decisions) == 1
    assert decisions[0][0].metadata.name == "high"


def test_priority_defaults_to_zero_on_missing_or_invalid():
    pods = [
        _pod("invalid", annotations={"sched.example.com/priority": "not-a-number"}),
        _pod("missing"),
        _pod("explicit", annotations={"sched.example.com/priority": "5"}),
    ]
    nodes = [_node("node-a"), _node("node-b"), _node("node-c")]

    decisions = plan_assignments(
        {"pending_pods": pods, "nodes": nodes, "occupied_nodes": []}
    )

    assert len(decisions) == 3
    names_in_order = [pod.metadata.name for pod, _ in decisions]
    assert names_in_order[0] == "explicit"
    assert set(names_in_order[1:]) == {"invalid", "missing"}


def test_gang_pods_skip_when_insufficient_nodes():
    pods = [
        _pod("gang-hold-a", annotations={"sched.example.com/pod-group": "hold"}),
        _pod("gang-hold-b", offset=1, annotations={"sched.example.com/pod-group": "hold"}),
    ]
    nodes = [_node("node-a")]

    decisions = plan_assignments(
        {"pending_pods": pods, "nodes": nodes, "occupied_nodes": []}
    )

    assert decisions == []


def test_gang_pods_schedule_together():
    pods = [
        _pod("gang-run-a", annotations={"sched.example.com/pod-group": "run"}),
        _pod("gang-run-b", offset=1, annotations={"sched.example.com/pod-group": "run"}),
    ]
    nodes = [_node("node-a"), _node("node-b")]

    decisions = plan_assignments(
        {"pending_pods": pods, "nodes": nodes, "occupied_nodes": []}
    )

    assert len(decisions) == 2
    assigned_nodes = {assignment[1].metadata.name for assignment in decisions}
    assert assigned_nodes == {"node-a", "node-b"}


def test_high_priority_gang_preempts_lower_priority_singles():
    pods = [
        _pod(
            "gang-top-a",
            annotations={
                "sched.example.com/pod-group": "top",
                "sched.example.com/priority": "90",
            },
        ),
        _pod(
            "gang-top-b",
            offset=1,
            annotations={
                "sched.example.com/pod-group": "top",
                "sched.example.com/priority": "80",
            },
        ),
        _pod("solo-mid", offset=2, annotations={"sched.example.com/priority": "50"}),
        _pod("solo-low", offset=3),
    ]
    nodes = [_node("node-a"), _node("node-b"), _node("node-c"), _node("node-d")]

    decisions = plan_assignments(
        {"pending_pods": pods, "nodes": nodes, "occupied_nodes": []}
    )

    assert len(decisions) == 4
    names_in_order = [pod.metadata.name for pod, _ in decisions]
    assert names_in_order[:2] == ["gang-top-a", "gang-top-b"]
    assert set(names_in_order[2:]) == {"solo-mid", "solo-low"}

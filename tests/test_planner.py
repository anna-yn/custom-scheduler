from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
import sys

sys.path.append(str(Path(__file__).resolve().parents[1]))

from scheduler.planner import plan_assignments


def _pod(
    name: str,
    offset: int = 0,
    annotations: dict | None = None,
    node_name: str | None = None,
):
    creation = datetime.now(tz=timezone.utc) + timedelta(seconds=offset)
    metadata = SimpleNamespace(
        name=name,
        namespace="default",
        creation_timestamp=creation,
        annotations=annotations or {},
    )
    spec = SimpleNamespace(node_name=node_name, scheduler_name="slurm-sched")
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

    plan = plan_assignments({"pending_pods": [pod], "nodes": nodes, "assigned_pods": []})

    assert plan.bindings and plan.bindings[0][1].metadata.name == "node-a"
    assert not plan.preemptions


def test_respects_one_pod_per_node():
    pods = [_pod("pod-a"), _pod("pod-b", offset=1)]
    nodes = [_node("node-a"), _node("node-b")]
    assigned = [_pod("occupied", annotations={"sched.example.com/priority": "5"}, node_name="node-a")]

    plan = plan_assignments(
        {"pending_pods": pods, "nodes": nodes, "assigned_pods": assigned}
    )

    assert len(plan.bindings) == 1
    assert plan.bindings[0][0].metadata.name == "pod-a"
    assert plan.bindings[0][1].metadata.name == "node-b"
    assert not plan.preemptions


def test_skips_unschedulable_or_not_ready_nodes():
    pod = _pod("pod-a")
    nodes = [
        _node("node-unsched", unschedulable=True),
        _node("node-not-ready", ready=False),
        _node("node-ready"),
    ]

    plan = plan_assignments({"pending_pods": [pod], "nodes": nodes, "assigned_pods": []})

    assert plan.bindings and plan.bindings[0][1].metadata.name == "node-ready"


def test_prioritizes_higher_priority_annotation():
    pods = [
        _pod("low", annotations={"sched.example.com/priority": "10"}),
        _pod("high", offset=1, annotations={"sched.example.com/priority": "100"}),
    ]
    nodes = [_node("node-a")]

    plan = plan_assignments({"pending_pods": pods, "nodes": nodes, "assigned_pods": []})

    assert len(plan.bindings) == 1
    assert plan.bindings[0][0].metadata.name == "high"


def test_priority_defaults_to_zero_on_missing_or_invalid():
    pods = [
        _pod("invalid", annotations={"sched.example.com/priority": "not-a-number"}),
        _pod("missing"),
        _pod("explicit", annotations={"sched.example.com/priority": "5"}),
    ]
    nodes = [_node("node-a"), _node("node-b"), _node("node-c")]

    plan = plan_assignments({"pending_pods": pods, "nodes": nodes, "assigned_pods": []})

    assert len(plan.bindings) == 3
    names_in_order = [pod.metadata.name for pod, _ in plan.bindings]
    assert names_in_order[0] == "explicit"
    assert set(names_in_order[1:]) == {"invalid", "missing"}


def test_gang_pods_skip_when_insufficient_nodes():
    pods = [
        _pod("gang-hold-a", annotations={"sched.example.com/pod-group": "hold"}),
        _pod("gang-hold-b", offset=1, annotations={"sched.example.com/pod-group": "hold"}),
    ]
    nodes = [_node("node-a")]

    plan = plan_assignments({"pending_pods": pods, "nodes": nodes, "assigned_pods": []})

    assert plan.bindings == []
    assert plan.preemptions == []


def test_gang_pods_schedule_together():
    pods = [
        _pod("gang-run-a", annotations={"sched.example.com/pod-group": "run"}),
        _pod("gang-run-b", offset=1, annotations={"sched.example.com/pod-group": "run"}),
    ]
    nodes = [_node("node-a"), _node("node-b")]

    plan = plan_assignments({"pending_pods": pods, "nodes": nodes, "assigned_pods": []})

    assert len(plan.bindings) == 2
    assigned_nodes = {assignment[1].metadata.name for assignment in plan.bindings}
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

    plan = plan_assignments({"pending_pods": pods, "nodes": nodes, "assigned_pods": []})

    assert len(plan.bindings) == 4
    names_in_order = [pod.metadata.name for pod, _ in plan.bindings]
    assert names_in_order[:2] == ["gang-top-a", "gang-top-b"]
    assert set(names_in_order[2:]) == {"solo-mid", "solo-low"}


def test_preempts_lower_priority_pod_when_no_capacity():
    nodes = [_node("node-a")]
    assigned = [
        _pod(
            "running-low",
            annotations={"sched.example.com/priority": "10"},
            node_name="node-a",
        )
    ]
    pending = [
        _pod(
            "incoming-high",
            annotations={"sched.example.com/priority": "100"},
        )
    ]

    plan = plan_assignments(
        {"pending_pods": pending, "nodes": nodes, "assigned_pods": assigned}
    )

    assert [pod.metadata.name for pod in plan.preemptions] == ["running-low"]
    assert len(plan.bindings) == 1
    assert plan.bindings[0][0].metadata.name == "incoming-high"
    assert plan.bindings[0][1].metadata.name == "node-a"


def test_does_not_preempt_equal_priority():
    nodes = [_node("node-a")]
    assigned = [
        _pod(
            "running-100",
            annotations={"sched.example.com/priority": "100"},
            node_name="node-a",
        )
    ]
    pending = [
        _pod(
            "incoming-100",
            annotations={"sched.example.com/priority": "100"},
        )
    ]

    plan = plan_assignments(
        {"pending_pods": pending, "nodes": nodes, "assigned_pods": assigned}
    )

    assert plan.bindings == []
    assert plan.preemptions == []


def test_gang_preempts_multiple_lower_priority_pods():
    nodes = [_node("node-a"), _node("node-b"), _node("node-c")]
    assigned = [
        _pod(
            "running-a",
            annotations={"sched.example.com/priority": "10"},
            node_name="node-a",
        ),
        _pod(
            "running-b",
            annotations={"sched.example.com/priority": "20"},
            node_name="node-b",
        ),
    ]
    pending = [
        _pod(
            "gang-high-a",
            annotations={
                "sched.example.com/pod-group": "gang-high",
                "sched.example.com/priority": "80",
            },
        ),
        _pod(
            "gang-high-b",
            annotations={
                "sched.example.com/pod-group": "gang-high",
                "sched.example.com/priority": "70",
            },
        ),
    ]

    plan = plan_assignments(
        {"pending_pods": pending, "nodes": nodes, "assigned_pods": assigned}
    )

    assert {pod.metadata.name for pod in plan.preemptions} == {"running-a", "running-b"}
    binding_nodes = {node.metadata.name for _, node in plan.bindings}
    assert binding_nodes == {"node-a", "node-b"}


def test_pending_gang_member_inherits_group_priority_from_running_peers():
    nodes = [_node("node-a"), _node("node-b"), _node("node-c")]
    assigned = [
        _pod(
            "gang-high-a",
            annotations={
                "sched.example.com/pod-group": "gang-high",
                "sched.example.com/priority": "100",
            },
            node_name="node-a",
        ),
        _pod(
            "running-low-b",
            annotations={"sched.example.com/priority": "10"},
            node_name="node-b",
        ),
        _pod(
            "running-low-c",
            annotations={"sched.example.com/priority": "10"},
            node_name="node-c",
        ),
    ]
    pending = [
        _pod(
            "gang-high-b",
            annotations={
                "sched.example.com/pod-group": "gang-high",
                "sched.example.com/priority": "5",
            },
        )
    ]

    plan = plan_assignments(
        {"pending_pods": pending, "nodes": nodes, "assigned_pods": assigned}
    )

    assert {pod.metadata.name for pod in plan.preemptions} == {"running-low-b"}
    assert plan.bindings and plan.bindings[0][0].metadata.name == "gang-high-b"
    assert plan.bindings[0][1].metadata.name == "node-b"

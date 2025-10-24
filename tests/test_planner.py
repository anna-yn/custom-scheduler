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


def _priority_pod(
    name: str,
    priority: int | str,
    *,
    offset: int = 0,
    node_name: str | None = None,
):
    annotations = {"sched.example.com/priority": str(priority)}
    return _pod(name, offset=offset, annotations=annotations, node_name=node_name)


def _gang_pod(
    name: str,
    group: str,
    *,
    priority: int | str | None = None,
    group_size: int | str | None = None,
    offset: int = 0,
    node_name: str | None = None,
):
    annotations = {"sched.example.com/pod-group": group}
    if priority is not None:
        annotations["sched.example.com/priority"] = str(priority)
    if group_size is not None:
        annotations["sched.example.com/pod-group-size"] = str(group_size)
    return _pod(name, offset=offset, annotations=annotations, node_name=node_name)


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
    assigned = [_priority_pod("occupied", 5, node_name="node-a")]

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
        _priority_pod("low", 10),
        _priority_pod("high", 100, offset=1),
    ]
    nodes = [_node("node-a")]

    plan = plan_assignments({"pending_pods": pods, "nodes": nodes, "assigned_pods": []})

    assert len(plan.bindings) == 1
    assert plan.bindings[0][0].metadata.name == "high"


def test_priority_defaults_to_zero_on_missing_or_invalid():
    pods = [
        _priority_pod("invalid", "not-a-number"),
        _pod("missing"),
        _priority_pod("explicit", 5),
    ]
    nodes = [_node("node-a"), _node("node-b"), _node("node-c")]

    plan = plan_assignments({"pending_pods": pods, "nodes": nodes, "assigned_pods": []})

    assert len(plan.bindings) == 3
    names_in_order = [pod.metadata.name for pod, _ in plan.bindings]
    assert names_in_order[0] == "explicit"
    assert set(names_in_order[1:]) == {"invalid", "missing"}


def test_gang_pods_skip_when_insufficient_nodes():
    pods = [
        _gang_pod("gang-hold-a", "hold"),
        _gang_pod("gang-hold-b", "hold", offset=1),
    ]
    nodes = [_node("node-a")]

    plan = plan_assignments({"pending_pods": pods, "nodes": nodes, "assigned_pods": []})

    assert plan.bindings == []
    assert plan.preemptions == []


def test_gang_pods_schedule_together():
    pods = [
        _gang_pod("gang-run-a", "run", group_size=2),
        _gang_pod("gang-run-b", "run", group_size=2, offset=1),
    ]
    nodes = [_node("node-a"), _node("node-b")]

    plan = plan_assignments({"pending_pods": pods, "nodes": nodes, "assigned_pods": []})

    assert len(plan.bindings) == 2
    assigned_nodes = {assignment[1].metadata.name for assignment in plan.bindings}
    assert assigned_nodes == {"node-a", "node-b"}


def test_gang_with_declared_size_waits_for_missing_members():
    pods = [
        _gang_pod("gang-wait-a", "wait", group_size=3),
        _gang_pod("gang-wait-b", "wait", group_size=3, offset=1),
    ]
    nodes = [_node("node-a"), _node("node-b"), _node("node-c")]

    plan = plan_assignments({"pending_pods": pods, "nodes": nodes, "assigned_pods": []})

    assert plan.bindings == []
    assert plan.preemptions == []


def test_gang_with_declared_size_schedules_when_complete():
    pods = [
        _gang_pod("gang-full-a", "full", group_size=3),
        _gang_pod("gang-full-b", "full", group_size=3, offset=1),
        _gang_pod("gang-full-c", "full", group_size=3, offset=2),
    ]
    nodes = [_node("node-a"), _node("node-b"), _node("node-c")]

    plan = plan_assignments({"pending_pods": pods, "nodes": nodes, "assigned_pods": []})

    assert len(plan.bindings) == 3
    assert {pod.metadata.name for pod, _ in plan.bindings} == {
        "gang-full-a",
        "gang-full-b",
        "gang-full-c",
    }


def test_gang_with_declared_size_waits_when_running_members_present():
    assigned = [
        _gang_pod("gang-run-a", "mix", group_size=4, node_name="node-a"),
        _gang_pod("gang-run-b", "mix", group_size=4, node_name="node-b"),
    ]
    pending = [
        _gang_pod("gang-pending-c", "mix", group_size=4),
    ]
    nodes = [_node("node-a"), _node("node-b"), _node("node-c"), _node("node-d")]

    plan = plan_assignments(
        {"pending_pods": pending, "nodes": nodes, "assigned_pods": assigned}
    )

    assert plan.bindings == []
    assert plan.preemptions == []


def test_gang_with_declared_size_schedules_only_remaining_members():
    assigned = [
        _gang_pod("gang-run-a", "mix", group_size=4, priority=80, node_name="node-a"),
        _gang_pod("gang-run-b", "mix", group_size=4, priority=80, node_name="node-b"),
        _priority_pod("low-occupant", 10, node_name="node-c"),
    ]
    pending = [
        _gang_pod("gang-pending-c", "mix", group_size=4, priority=80),
        _gang_pod("gang-pending-d", "mix", group_size=4, priority=80, offset=1),
    ]
    nodes = [_node("node-a"), _node("node-b"), _node("node-c"), _node("node-d")]

    plan = plan_assignments(
        {"pending_pods": pending, "nodes": nodes, "assigned_pods": assigned}
    )

    assert {pod.metadata.name for pod, _ in plan.bindings} == {
        "gang-pending-c",
        "gang-pending-d",
    }
    assert {node.metadata.name for _, node in plan.bindings} == {"node-c", "node-d"}
    assert {pod.metadata.name for pod in plan.preemptions} == {"low-occupant"}


def test_invalid_group_size_annotation_is_ignored():
    pods = [
        _gang_pod("gang-bad-a", "bad", group_size="not-an-int"),
        _gang_pod("gang-bad-b", "bad", group_size="not-an-int", offset=1),
    ]
    nodes = [_node("node-a"), _node("node-b")]

    plan = plan_assignments({"pending_pods": pods, "nodes": nodes, "assigned_pods": []})

    assert len(plan.bindings) == 2
    assert {pod.metadata.name for pod, _ in plan.bindings} == {"gang-bad-a", "gang-bad-b"}


def test_high_priority_gang_preempts_lower_priority_singles():
    pods = [
        _gang_pod("gang-top-a", "top", priority=90),
        _gang_pod("gang-top-b", "top", priority=80, offset=1),
        _priority_pod("solo-mid", 50, offset=2),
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
        _priority_pod("running-low", 10, node_name="node-a")
    ]
    pending = [
        _priority_pod("incoming-high", 100)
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
        _priority_pod("running-100", 100, node_name="node-a")
    ]
    pending = [
        _priority_pod("incoming-100", 100)
    ]

    plan = plan_assignments(
        {"pending_pods": pending, "nodes": nodes, "assigned_pods": assigned}
    )

    assert plan.bindings == []
    assert plan.preemptions == []


def test_gang_preempts_multiple_lower_priority_pods():
    nodes = [_node("node-a"), _node("node-b"), _node("node-c")]
    assigned = [
        _priority_pod("running-a", 10, node_name="node-a"),
        _priority_pod("running-b", 20, node_name="node-b"),
    ]
    pending = [
        _gang_pod("gang-high-a", "gang-high", priority=80),
        _gang_pod("gang-high-b", "gang-high", priority=70),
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
        _gang_pod("gang-high-a", "gang-high", priority=100, node_name="node-a"),
        _priority_pod("running-low-b", 10, node_name="node-b"),
        _priority_pod("running-low-c", 10, node_name="node-c"),
    ]
    pending = [
        _gang_pod("gang-high-b", "gang-high", priority=5)
    ]

    plan = plan_assignments(
        {"pending_pods": pending, "nodes": nodes, "assigned_pods": assigned}
    )

    assert {pod.metadata.name for pod in plan.preemptions} == {"running-low-b"}
    assert plan.bindings and plan.bindings[0][0].metadata.name == "gang-high-b"
    assert plan.bindings[0][1].metadata.name == "node-b"

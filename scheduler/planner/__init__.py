"""Planning logic for slurm-sched."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence, Tuple

try:  # Kubernetes types are optional during tests.
    from kubernetes.client import V1Node, V1Pod
except Exception:  # pragma: no cover - keeps scaffolding import-safe without deps.
    V1Node = Any  # type: ignore
    V1Pod = Any  # type: ignore

from scheduler.planner.allocation import allocate_nodes, select_nodes, finalize_selection
from scheduler.planner.models import (
    GroupState,
    NodeInfo,
    PodInfo,
    build_group_states,
    node_info_from_node,
    podinfo_sort_key,
)


Assignment = Tuple[V1Pod, V1Node]


@dataclass
class PlanResult:
    """Planner output containing preemptions and bindings."""

    bindings: List[Assignment]
    preemptions: List[V1Pod]


def plan_assignments(cluster_state: Dict[str, Any]) -> PlanResult:
    """Return pod-to-node assignments and any preemptions for pending work."""

    pending_pods: Sequence[V1Pod] = tuple(cluster_state.get("pending_pods", ()))
    nodes: Sequence[V1Node] = tuple(cluster_state.get("nodes", ()))
    assigned_pods: Sequence[V1Pod] = tuple(cluster_state.get("assigned_pods", ()))

    if not pending_pods or not nodes:
        return PlanResult(bindings=[], preemptions=[])

    pending_infos = [PodInfo.from_pod(pod) for pod in pending_pods]
    assigned_infos = [
        PodInfo.from_pod(pod)
        for pod in assigned_pods
        if getattr(getattr(pod, "spec", None), "node_name", None)
    ]

    occupant_lookup: Dict[str, PodInfo] = {}
    for info in assigned_infos:
        node_name = getattr(getattr(info.pod, "spec", None), "node_name", None)
        if node_name:
            occupant_lookup[node_name] = info

    node_infos: List[NodeInfo] = []
    for node in nodes:
        node_name = getattr(getattr(node, "metadata", None), "name", None)
        occupant = occupant_lookup.get(node_name or "")
        node_info = node_info_from_node(node, occupant)
        if node_info:
            node_infos.append(node_info)
    node_infos.sort(key=lambda info: info.name)

    group_states = build_group_states(pending_infos, assigned_infos)
    assignments: List[Assignment] = []
    preemptions: Dict[str, PodInfo] = {}

    for info in sorted(pending_infos, key=podinfo_sort_key):
        if info.group:
            state = group_states.get(info.group)
            if state is None or state.scheduled:
                continue
            assignments.extend(_schedule_gang(state, node_infos, preemptions))
            state.scheduled = True
        else:
            assignment = _schedule_single(info, node_infos, preemptions)
            if assignment is None:
                break
            assignments.append(assignment)

    preemption_list = [pod_info.pod for pod_info in preemptions.values()]
    return PlanResult(bindings=assignments, preemptions=preemption_list)


def _schedule_gang(
    state: GroupState,
    node_infos: Sequence[NodeInfo],
    preemptions: Dict[str, PodInfo],
) -> List[Assignment]:
    """Attempt to schedule all pending members of a gang."""

    if not state.pending:
        return []

    group_infos = sorted(state.pending, key=podinfo_sort_key)
    if not group_infos:
        return []

    group_candidates: List[PodInfo] = list(state.pending)
    group_candidates.extend(state.running)
    if not group_candidates:
        return []

    expected_size = state.expected_size
    total_members = len(state.pending) + len(state.running)
    if expected_size is not None:
        if total_members < expected_size:
            return []
        remaining = expected_size - len(state.running)
    else:
        remaining = len(group_infos)

    needed = min(len(group_infos), remaining)
    if needed <= 0:
        return []
    target_infos = group_infos[:needed]

    group_priority = max(member.priority for member in group_candidates)
    selection = select_nodes(
        node_infos,
        request_count=needed,
        request_priority=group_priority,
        preemptions=preemptions,
    )
    if not selection.has_capacity(needed):
        return []

    finalize_selection(selection, preemptions)
    return [(info.pod, node.node) for info, node in zip(target_infos, selection.nodes)]


def _schedule_single(
    info: PodInfo,
    node_infos: Sequence[NodeInfo],
    preemptions: Dict[str, PodInfo],
) -> Optional[Assignment]:
    """Schedule a non-gang pod if capacity is available."""

    nodes_for_pod = allocate_nodes(
        node_infos,
        request_count=1,
        request_priority=info.priority,
        preemptions=preemptions,
    )
    if len(nodes_for_pod) != 1:
        return None
    return (info.pod, nodes_for_pod[0].node)


__all__ = ["PlanResult", "plan_assignments"]

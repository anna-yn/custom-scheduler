"""Helpers for choosing nodes and recording preemptions."""

from __future__ import annotations

from typing import Dict, List, Sequence

from scheduler.planner.models import NodeInfo, NodeSelection, PodInfo, pod_key


def allocate_nodes(
    nodes: Sequence[NodeInfo],
    request_count: int,
    request_priority: int,
    preemptions: Dict[str, PodInfo],
) -> List[NodeInfo]:
    """Return node slots that can host the request, scheduling preemptions as needed."""
    selection = select_nodes(nodes, request_count, request_priority, preemptions)
    if not selection.has_capacity(request_count):
        return []

    finalize_selection(selection, preemptions)

    return list(selection.nodes)


def select_nodes(
    nodes: Sequence[NodeInfo],
    request_count: int,
    request_priority: int,
    preemptions: Dict[str, PodInfo],
) -> NodeSelection:
    """Identify candidate nodes and potential victims for a scheduling request."""
    selected: List[NodeInfo] = []
    victims = []

    for node_info in nodes:
        if node_info.reserved:
            continue
        occupant = node_info.occupant
        if occupant is None or pod_key(occupant) in preemptions:
            selected.append(node_info)
        elif occupant.priority < request_priority:
            selected.append(node_info)
            victims.append((node_info, occupant))
        if len(selected) >= request_count:
            break

    return NodeSelection(nodes=tuple(selected), victims=tuple(victims))


def finalize_selection(
    selection: NodeSelection, preemptions: Dict[str, PodInfo]
) -> None:
    """Apply a node selection by recording preemptions and reserving nodes."""
    for node_info, victim in selection.victims:
        victim_key = pod_key(victim)
        if victim_key not in preemptions:
            preemptions[victim_key] = victim
        node_info.occupant = None

    for node_info in selection.nodes:
        node_info.reserved = True

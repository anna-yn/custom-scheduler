"""Helpers for choosing nodes and recording preemptions."""

from __future__ import annotations

from typing import Dict, List, Sequence, Tuple, Optional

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
    """Identify candidate nodes and lowest-priority victims for a request.

    Strategy:
    - Prefer free nodes (or nodes already freed by planned preemptions) first.
    - If additional capacity is needed, choose victims with the lowest priority
      across all nodes to satisfy the remaining count.
    """
    # Build ordered candidate list by scanning nodes left-to-right
    candidates: List[Tuple[NodeInfo, Optional[PodInfo]]] = []
    for node_info in nodes:
        if node_info.reserved:
            continue
        occupant = node_info.occupant
        if occupant is None or (occupant and pod_key(occupant) in preemptions):
            candidates.append((node_info, None))
        elif occupant.priority < request_priority:
            # For multi-slot (gang) requests, avoid preempting running gang members
            if request_count > 1 and getattr(occupant, "group", None):
                continue
            candidates.append((node_info, occupant))

    if request_count <= 1:
        # Single pod: prefer any free slot; else choose the lowest-priority victim globally
        for node_info, victim in candidates:
            if victim is None:
                return NodeSelection(nodes=(node_info,), victims=())
        if not candidates:
            return NodeSelection(nodes=(), victims=())
        victim_candidates = [(ni, v) for ni, v in candidates if v is not None]
        if not victim_candidates:
            return NodeSelection(nodes=(), victims=())
        node_info, victim = min(victim_candidates, key=lambda pair: (pair[1].priority, pair[0].name))
        return NodeSelection(nodes=(node_info,), victims=((node_info, victim),))

    # Gang or multi-slot request: take the first N candidates in order
    selected_pairs = candidates[:request_count]
    selected_nodes: List[NodeInfo] = [ni for ni, _ in selected_pairs]
    victim_pairs: List[Tuple[NodeInfo, PodInfo]] = [
        (ni, v) for ni, v in selected_pairs if v is not None
    ]
    return NodeSelection(nodes=tuple(selected_nodes), victims=tuple(victim_pairs))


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

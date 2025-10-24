"""Planning logic for slurm-sched."""

from __future__ import annotations

from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

try:  # Kubernetes types are optional during tests.
    from kubernetes.client import V1Node, V1Pod
except Exception:  # pragma: no cover - keeps scaffolding import-safe without deps.
    V1Node = Any  # type: ignore
    V1Pod = Any  # type: ignore


Assignment = Tuple[V1Pod, V1Node]


def plan_assignments(cluster_state: Dict[str, Any]) -> List[Assignment]:
    """Return pod-to-node assignments for pending work.

    The planner is intentionally minimal: it mimics the default scheduler by
    picking the first schedulable node that currently runs no slurm-sched pods.

    Args:
        cluster_state: Mapping with keys:
            - pending_pods: iterable of V1Pod objects waiting for assignment.
            - nodes: iterable of V1Node objects to consider.
            - occupied_nodes: iterable of node names already hosting a pod
              scheduled by slurm-sched (enforces one-pod-per-node constraint).

    Returns:
        List of (pod, node) tuples representing desired bindings.
    """

    pending_pods: Sequence[V1Pod] = tuple(cluster_state.get("pending_pods", ()))
    nodes: Sequence[V1Node] = tuple(cluster_state.get("nodes", ()))
    occupied_nodes = {name for name in cluster_state.get("occupied_nodes", ())}

    if not pending_pods or not nodes:
        return []

    available_nodes = [
        node
        for node in nodes
        if _node_is_schedulable(node) and node.metadata.name not in occupied_nodes
    ]

    assignments: List[Assignment] = []
    for pod in sorted(pending_pods, key=_pod_sort_key):
        next_node = _next_available_node(available_nodes, occupied_nodes)
        if not next_node:
            break
        assignments.append((pod, next_node))
        occupied_nodes.add(next_node.metadata.name)

    return assignments


def _pod_sort_key(pod: V1Pod) -> Tuple:
    """Sort pods by creation timestamp then name."""
    metadata = getattr(pod, "metadata", None)
    creation = getattr(metadata, "creation_timestamp", None)
    if creation is None:
        creation_value = 0.0
    elif hasattr(creation, "timestamp"):
        creation_value = creation.timestamp()
    else:
        creation_value = creation
    name = getattr(metadata, "name", "")
    return (creation_value, name)


def _next_available_node(
    nodes: Sequence[V1Node], occupied_nodes: Iterable[str]
) -> Optional[V1Node]:
    """Return the first node not seen in occupied_nodes."""
    occupied = set(occupied_nodes)
    for node in nodes:
        node_name = getattr(getattr(node, "metadata", None), "name", None)
        if node_name and node_name not in occupied and _node_is_schedulable(node):
            return node
    return None


def _node_is_schedulable(node: V1Node) -> bool:
    """Check basic readiness bits to mimic default scheduler gating."""
    spec = getattr(node, "spec", None)
    if getattr(spec, "unschedulable", False):
        return False

    conditions = getattr(getattr(node, "status", None), "conditions", None) or []
    for condition in conditions:
        if getattr(condition, "type", None) == "Ready":
            return getattr(condition, "status", None) == "True"

    return True

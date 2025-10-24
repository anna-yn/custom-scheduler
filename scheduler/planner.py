"""Planning logic for slurm-sched."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

try:  # Kubernetes types are optional during tests.
    from kubernetes.client import V1Node, V1Pod
except Exception:  # pragma: no cover - keeps scaffolding import-safe without deps.
    V1Node = Any  # type: ignore
    V1Pod = Any  # type: ignore


Assignment = Tuple[V1Pod, V1Node]


@dataclass(frozen=True)
class PodInfo:
    """Normalized view of a pod for planning decisions."""

    pod: V1Pod
    name: str
    namespace: str
    priority: int
    creation_sort_key: float
    group: Optional[str]

    @classmethod
    def from_pod(cls, pod: V1Pod) -> PodInfo:
        metadata = getattr(pod, "metadata", None)
        name = getattr(metadata, "name", "") or ""
        namespace = getattr(metadata, "namespace", "") or ""
        creation_value = _creation_sort_value(pod)
        priority = _pod_priority(pod)
        group = _pod_group(pod)
        return cls(
            pod=pod,
            name=name,
            namespace=namespace,
            priority=priority,
            creation_sort_key=creation_value,
            group=group,
        )


def plan_assignments(cluster_state: Dict[str, Any]) -> List[Assignment]:
    """Return pod-to-node assignments for pending work.

    The planner mimics the default scheduler with extra behaviour:
    higher-priority pods win first, one slurm-sched pod per node, and pods
    sharing a `sched.example.com/pod-group` only schedule when every member can
    claim a node simultaneously.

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

    pending_infos = [PodInfo.from_pod(pod) for pod in pending_pods]
    available_nodes = sorted(
        [
            node
            for node in nodes
            if _node_is_schedulable(node) and node.metadata.name not in occupied_nodes
        ],
        key=_node_sort_key,
    )

    pending_by_group = _group_pending_infos(pending_infos)
    processed_groups: set[str] = set()
    assignments: List[Assignment] = []

    for info in sorted(pending_infos, key=_podinfo_sort_key):
        if info.group:
            if info.group in processed_groups:
                continue
            group_infos = sorted(
                pending_by_group.get(info.group, []), key=_podinfo_sort_key
            )
            needed = len(group_infos)
            if needed == 0:
                processed_groups.add(info.group)
                continue
            candidate_nodes = _collect_available_nodes(
                available_nodes, occupied_nodes, needed
            )
            if len(candidate_nodes) < needed:
                processed_groups.add(info.group)
                continue
            for group_info, node in zip(group_infos, candidate_nodes):
                assignments.append((group_info.pod, node))
                occupied_nodes.add(node.metadata.name)
            processed_groups.add(info.group)
        else:
            next_node = _next_available_node(available_nodes, occupied_nodes)
            if not next_node:
                break
            assignments.append((info.pod, next_node))
            occupied_nodes.add(next_node.metadata.name)

    return assignments


def _podinfo_sort_key(info: PodInfo) -> Tuple:
    """Sort pods by priority (desc), creation timestamp, then name."""
    return (-info.priority, info.creation_sort_key, info.name)


def _creation_sort_value(pod: V1Pod) -> float:
    metadata = getattr(pod, "metadata", None)
    creation = getattr(metadata, "creation_timestamp", None)
    if creation is None:
        return 0.0
    if hasattr(creation, "timestamp"):
        try:
            return float(creation.timestamp())
        except (TypeError, ValueError):
            return 0.0
    if isinstance(creation, (int, float)):
        return float(creation)
    try:
        return float(creation)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return 0.0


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


def _collect_available_nodes(
    nodes: Sequence[V1Node],
    occupied_nodes: Iterable[str],
    count: int,
) -> List[V1Node]:
    """Return up to `count` schedulable nodes that are not yet occupied."""
    occupied = set(occupied_nodes)
    selected: List[V1Node] = []
    for node in nodes:
        if len(selected) >= count:
            break
        node_name = getattr(getattr(node, "metadata", None), "name", None)
        if node_name and node_name not in occupied and _node_is_schedulable(node):
            selected.append(node)
            occupied.add(node_name)
    return selected


def _group_pending_infos(pending_infos: Sequence[PodInfo]) -> Dict[str, List[PodInfo]]:
    groups: Dict[str, List[PodInfo]] = defaultdict(list)
    for info in pending_infos:
        if info.group:
            groups[info.group].append(info)
    return groups


def _pod_group(pod: V1Pod) -> Optional[str]:
    metadata = getattr(pod, "metadata", None)
    if metadata is None:
        return None
    annotations = getattr(metadata, "annotations", {}) or {}
    group_name = annotations.get("sched.example.com/pod-group")
    if group_name:
        return str(group_name)
    return None


def _pod_priority(pod: V1Pod) -> int:
    metadata = getattr(pod, "metadata", None)
    if metadata is None:
        return 0
    annotations = getattr(metadata, "annotations", {}) or {}
    raw = annotations.get("sched.example.com/priority")
    if raw is None:
        return 0
    try:
        return int(raw)
    except (TypeError, ValueError):
        return 0


def _node_sort_key(node: V1Node) -> Tuple[str]:
    name = getattr(getattr(node, "metadata", None), "name", "") or ""
    return (name,)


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

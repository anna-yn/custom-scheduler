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


@dataclass
class NodeInfo:
    """Mutable view of a node's occupancy state."""

    node: V1Node
    name: str
    occupant: Optional[PodInfo]
    reserved: bool = False


@dataclass
class PlanResult:
    """Planner output containing preemptions and bindings."""

    bindings: List[Assignment]
    preemptions: List[V1Pod]


def plan_assignments(cluster_state: Dict[str, Any]) -> PlanResult:
    """Return pod-to-node assignments and any preemptions for pending work.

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
        PlanResult with lists of bindings and preemptions.
    """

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

    node_infos = [
        NodeInfo(
            node=node,
            name=getattr(getattr(node, "metadata", None), "name", "") or "",
            occupant=occupant_lookup.get(
                getattr(getattr(node, "metadata", None), "name", None)
            ),
        )
        for node in nodes
        if getattr(getattr(node, "metadata", None), "name", None) and _node_is_schedulable(node)
    ]
    node_infos.sort(key=lambda info: info.name)

    pending_by_group = _group_pending_infos(pending_infos)
    assigned_by_group: Dict[str, List[PodInfo]] = defaultdict(list)
    for info in assigned_infos:
        if info.group:
            assigned_by_group[info.group].append(info)
    processed_groups: set[str] = set()
    assignments: List[Assignment] = []
    preemptions: Dict[str, PodInfo] = {}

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
            group_priority_candidates = list(group_infos)
            if info.group and info.group in assigned_by_group:
                group_priority_candidates.extend(assigned_by_group[info.group])
            if not group_priority_candidates:
                processed_groups.add(info.group)
                continue
            group_priority = max(member.priority for member in group_priority_candidates)
            candidate_nodes = _allocate_nodes(
                node_infos, request_count=needed, request_priority=group_priority, preemptions=preemptions
            )
            if len(candidate_nodes) < needed:
                processed_groups.add(info.group)
                continue
            for group_info, node in zip(group_infos, candidate_nodes):
                assignments.append((group_info.pod, node.node))
            processed_groups.add(info.group)
        else:
            nodes_for_pod = _allocate_nodes(
                node_infos, request_count=1, request_priority=info.priority, preemptions=preemptions
            )
            if len(nodes_for_pod) != 1:
                break
            assignments.append((info.pod, nodes_for_pod[0].node))

    preemption_list = [pod_info.pod for pod_info in preemptions.values()]
    return PlanResult(bindings=assignments, preemptions=preemption_list)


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


def _allocate_nodes(
    nodes: Sequence[NodeInfo],
    request_count: int,
    request_priority: int,
    preemptions: Dict[str, PodInfo],
) -> List[NodeInfo]:
    """Return node slots that can host the request, scheduling preemptions as needed."""
    selected: List[NodeInfo] = []
    new_preemptions: List[Tuple[NodeInfo, PodInfo]] = []

    for node_info in nodes:
        if node_info.reserved:
            continue
        occupant = node_info.occupant
        if occupant is None or _pod_key(occupant) in preemptions:
            selected.append(node_info)
        elif occupant.priority < request_priority:
            selected.append(node_info)
            new_preemptions.append((node_info, occupant))
        if len(selected) >= request_count:
            break

    if len(selected) < request_count:
        return []

    for node_info, victim in new_preemptions:
        victim_key = _pod_key(victim)
        if victim_key not in preemptions:
            preemptions[victim_key] = victim
        node_info.occupant = None

    for node_info in selected:
        node_info.reserved = True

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


def _pod_key(info: PodInfo) -> str:
    return f"{info.namespace}/{info.name}"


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

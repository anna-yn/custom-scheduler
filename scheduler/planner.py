"""Planning logic for slurm-sched."""

from __future__ import annotations

from dataclasses import dataclass, field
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


@dataclass(frozen=True)
class NodeSelection:
    """Result of evaluating nodes for a scheduling request."""

    nodes: Tuple[NodeInfo, ...]
    victims: Tuple[Tuple[NodeInfo, PodInfo], ...]

    def has_capacity(self, request_count: int) -> bool:
        return len(self.nodes) >= request_count


@dataclass
class GroupState:
    """Aggregated view of pods sharing a gang group."""

    name: str
    pending: List[PodInfo] = field(default_factory=list)
    running: List[PodInfo] = field(default_factory=list)
    scheduled: bool = False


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

    group_states = _build_group_states(pending_infos, assigned_infos)
    assignments: List[Assignment] = []
    preemptions: Dict[str, PodInfo] = {}

    for info in sorted(pending_infos, key=_podinfo_sort_key):
        if info.group:
            state = group_states.get(info.group)
            if state is None or state.scheduled:
                continue
            group_assignments = _schedule_gang(state, node_infos, preemptions)
            assignments.extend(group_assignments)
            state.scheduled = True
        else:
            assignment = _schedule_single(info, node_infos, preemptions)
            if assignment is None:
                break
            assignments.append(assignment)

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
    selection = _select_nodes(nodes, request_count, request_priority, preemptions)
    if not selection.has_capacity(request_count):
        return []

    _finalize_selection(selection, preemptions)

    return list(selection.nodes)


def _select_nodes(
    nodes: Sequence[NodeInfo],
    request_count: int,
    request_priority: int,
    preemptions: Dict[str, PodInfo],
) -> NodeSelection:
    """Identify candidate nodes and potential victims for a scheduling request."""
    selected: List[NodeInfo] = []
    victims: List[Tuple[NodeInfo, PodInfo]] = []

    for node_info in nodes:
        if node_info.reserved:
            continue
        occupant = node_info.occupant
        if occupant is None or _pod_key(occupant) in preemptions:
            selected.append(node_info)
        elif occupant.priority < request_priority:
            selected.append(node_info)
            victims.append((node_info, occupant))
        if len(selected) >= request_count:
            break

    return NodeSelection(nodes=tuple(selected), victims=tuple(victims))


def _finalize_selection(
    selection: NodeSelection, preemptions: Dict[str, PodInfo]
) -> None:
    """Apply a node selection by recording preemptions and reserving nodes."""
    for node_info, victim in selection.victims:
        victim_key = _pod_key(victim)
        if victim_key not in preemptions:
            preemptions[victim_key] = victim
        node_info.occupant = None

    for node_info in selection.nodes:
        node_info.reserved = True


def _build_group_states(
    pending_infos: Sequence[PodInfo], assigned_infos: Sequence[PodInfo]
) -> Dict[str, GroupState]:
    states: Dict[str, GroupState] = {}

    for info in pending_infos:
        if info.group:
            state = states.setdefault(info.group, GroupState(name=info.group))
            state.pending.append(info)

    for info in assigned_infos:
        if info.group:
            state = states.setdefault(info.group, GroupState(name=info.group))
            state.running.append(info)

    return states


def _schedule_gang(
    state: GroupState,
    node_infos: Sequence[NodeInfo],
    preemptions: Dict[str, PodInfo],
) -> List[Assignment]:
    """Attempt to schedule all pending members of a gang."""
    if not state.pending:
        return []

    group_infos = sorted(state.pending, key=_podinfo_sort_key)
    needed = len(group_infos)
    if needed == 0:
        return []

    group_candidates: List[PodInfo] = list(state.pending)
    group_candidates.extend(state.running)
    if not group_candidates:
        return []

    group_priority = max(member.priority for member in group_candidates)
    candidate_nodes = _allocate_nodes(
        node_infos,
        request_count=needed,
        request_priority=group_priority,
        preemptions=preemptions,
    )
    if len(candidate_nodes) < needed:
        return []

    return [(info.pod, node.node) for info, node in zip(group_infos, candidate_nodes)]


def _schedule_single(
    info: PodInfo,
    node_infos: Sequence[NodeInfo],
    preemptions: Dict[str, PodInfo],
) -> Optional[Assignment]:
    """Schedule a non-gang pod if capacity is available."""
    nodes_for_pod = _allocate_nodes(
        node_infos,
        request_count=1,
        request_priority=info.priority,
        preemptions=preemptions,
    )
    if len(nodes_for_pod) != 1:
        return None
    return (info.pod, nodes_for_pod[0].node)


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

"""Shared planner data structures and helpers."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Tuple

try:  # Kubernetes types are optional during tests.
    from kubernetes.client import V1Node, V1Pod
except Exception:  # pragma: no cover - keeps scaffolding import-safe without deps.
    V1Node = Any  # type: ignore
    V1Pod = Any  # type: ignore


@dataclass(frozen=True)
class PodInfo:
    """Normalized view of a pod for planning decisions."""

    pod: V1Pod
    name: str
    namespace: str
    priority: int
    creation_sort_key: float
    group: Optional[str]
    group_size: Optional[int]

    @classmethod
    def from_pod(cls, pod: V1Pod) -> PodInfo:
        metadata = getattr(pod, "metadata", None)
        name = getattr(metadata, "name", "") or ""
        namespace = getattr(metadata, "namespace", "") or ""
        creation_value = creation_sort_value(pod)
        priority = pod_priority(pod)
        group = pod_group(pod)
        group_size = pod_group_size(pod)
        return cls(
            pod=pod,
            name=name,
            namespace=namespace,
            priority=priority,
            creation_sort_key=creation_value,
            group=group,
            group_size=group_size,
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
    expected_size: Optional[int] = None


def build_group_states(
    pending_infos: Sequence[PodInfo], assigned_infos: Sequence[PodInfo]
) -> Dict[str, GroupState]:
    states: Dict[str, GroupState] = {}

    for info in pending_infos:
        if info.group:
            state = states.setdefault(info.group, GroupState(name=info.group))
            state.pending.append(info)
            _update_expected_size(state, info.group_size)

    for info in assigned_infos:
        if info.group:
            state = states.setdefault(info.group, GroupState(name=info.group))
            state.running.append(info)
            _update_expected_size(state, info.group_size)

    return states


def _update_expected_size(state: GroupState, size: Optional[int]) -> None:
    if size is None:
        return
    if size <= 0:
        return
    if state.expected_size is None or size > state.expected_size:
        state.expected_size = size


def node_info_from_node(node: V1Node, occupant: Optional[PodInfo]) -> Optional[NodeInfo]:
    name = getattr(getattr(node, "metadata", None), "name", None)
    if not name or not node_is_schedulable(node):
        return None
    return NodeInfo(node=node, name=name, occupant=occupant)


def podinfo_sort_key(info: PodInfo) -> Tuple:
    """Sort pods by priority (desc), creation timestamp, then name."""
    return (-info.priority, info.creation_sort_key, info.name)


def creation_sort_value(pod: V1Pod) -> float:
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


def pod_group(pod: V1Pod) -> Optional[str]:
    metadata = getattr(pod, "metadata", None)
    if metadata is None:
        return None
    annotations = getattr(metadata, "annotations", {}) or {}
    group_name = annotations.get("sched.example.com/pod-group")
    if group_name:
        return str(group_name)
    return None


def pod_group_size(pod: V1Pod) -> Optional[int]:
    metadata = getattr(pod, "metadata", None)
    if metadata is None:
        return None
    annotations = getattr(metadata, "annotations", {}) or {}
    raw = annotations.get("sched.example.com/pod-group-size")
    if raw is None:
        return None
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return None
    return value if value > 0 else None


def pod_priority(pod: V1Pod) -> int:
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


def pod_key(info: PodInfo) -> str:
    return f"{info.namespace}/{info.name}"


def node_is_schedulable(node: V1Node) -> bool:
    """Check basic readiness bits to mimic default scheduler gating."""
    spec = getattr(node, "spec", None)
    if getattr(spec, "unschedulable", False):
        return False

    conditions = getattr(getattr(node, "status", None), "conditions", None) or []
    for condition in conditions:
        if getattr(condition, "type", None) == "Ready":
            return getattr(condition, "status", None) == "True"

    return True

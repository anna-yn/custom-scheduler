"""Core scheduling controller for slurm-sched."""

from __future__ import annotations

from datetime import datetime
import logging
import time
import uuid
from typing import Dict, List, Optional, Sequence, Set, Tuple

from kubernetes import watch
from kubernetes.client import CoreV1Api, V1Binding, V1DeleteOptions, V1Eviction, V1Node, V1ObjectMeta, V1ObjectReference, V1Pod
try:  # Events APIs are optional depending on client version.
    from kubernetes.client import V1Event, V1EventSource
except ImportError:  # pragma: no cover - compatible with older client versions.
    V1Event = None  # type: ignore
    V1EventSource = None  # type: ignore
from kubernetes.client.rest import ApiException

from scheduler.planner import PlanResult, plan_assignments
from scheduler.planner.models import (
    PodInfo,
    build_group_states,
    pod_group,
    pod_group_size,
    pod_priority,
)

SCHEDULER_NAME = "slurm-sched"
DEFAULT_WATCH_TIMEOUT_SECONDS = 30
DEFAULT_RETRY_DELAY_SECONDS = 2
DEFAULT_RETRY_BACKOFF: Tuple[float, ...] = (1.0, 3.0, 6.0, 12.0, 24.0, 30.0)


def create_scheduler_event(
    core_v1_api: CoreV1Api,
    pod: V1Pod,
    reason: str,
    message: str,
    event_type: str = "Normal",
) -> None:
    """Emit a scheduler-specific Kubernetes event for the given pod."""

    if V1Event is None or V1EventSource is None:
        return
    if not hasattr(core_v1_api, "create_namespaced_event"):
        return

    metadata = getattr(pod, "metadata", None)
    if metadata is None:
        return

    namespace = getattr(metadata, "namespace", None)
    name = getattr(metadata, "name", None)
    uid = getattr(metadata, "uid", None)

    if not namespace or not name:
        return

    now = datetime.utcnow()
    suffix = uuid.uuid4().hex[:8]
    max_prefix = max(1, 63 - len(suffix) - 1)
    prefix = name[:max_prefix]
    event_name = f"{prefix}.{suffix}"

    event = V1Event(
        api_version="v1",
        kind="Event",
        metadata=V1ObjectMeta(name=event_name, namespace=namespace),
        involved_object=V1ObjectReference(
            api_version="v1",
            kind="Pod",
            name=name,
            namespace=namespace,
            uid=uid,
        ),
        reason=reason,
        message=message,
        type=event_type,
        source=V1EventSource(component=SCHEDULER_NAME),
        reporting_component=SCHEDULER_NAME,
        reporting_instance=SCHEDULER_NAME,
        action=reason,
        first_timestamp=now,
        last_timestamp=now,
        count=1,
    )

    try:
        core_v1_api.create_namespaced_event(namespace=namespace, body=event)
    except Exception:
        logging.debug(
            "Failed to emit scheduler event %s for %s/%s",
            reason,
            namespace,
            name,
            exc_info=True,
        )


class SlurmScheduler:
    """Encapsulates the watch loop, reconcile logic, and retry handling."""

    def __init__(
        self,
        core_api: CoreV1Api,
        *,
        watch_timeout: int = DEFAULT_WATCH_TIMEOUT_SECONDS,
        retry_delay: int = DEFAULT_RETRY_DELAY_SECONDS,
        retry_backoff: Tuple[float, ...] = DEFAULT_RETRY_BACKOFF,
    ) -> None:
        self.core_api = core_api
        self.watch_timeout = watch_timeout
        self.retry_delay = retry_delay
        self.retry_backoff = retry_backoff
        self._eviction_watchlist: Set[Tuple[str, str]] = set()

    @property
    def eviction_watchlist(self) -> Set[Tuple[str, str]]:
        return self._eviction_watchlist

    def run(self) -> None:
        """Start the watch loop and process scheduling events."""
        watcher = watch.Watch()
        logging.info("slurm-sched started")

        self._reconcile()

        while True:
            try:
                stream = watcher.stream(
                    self.core_api.list_pod_for_all_namespaces,
                    field_selector=f"spec.schedulerName={SCHEDULER_NAME}",
                    timeout_seconds=self.watch_timeout,
                )
                for event in stream:
                    self._process_event(event)
            except ApiException as exc:
                logging.warning("API error while watching pods: %s", exc)
                time.sleep(self.retry_delay)
            except KeyboardInterrupt:
                logging.info("slurm-sched shutting down")
                break
            except Exception:  # pragma: no cover - defensive safety net.
                logging.exception("Unexpected error in watch loop")
                time.sleep(self.retry_delay)

    def _reconcile(self, retry_attempt: int = 0) -> None:
        """Observe cluster state, apply binding plan, and emit events."""
        pods = self._list_scheduler_pods()
        pending = [pod for pod in pods if self._pod_needs_scheduling(pod)]

        if not pending:
            logging.debug("No pending pods detected during reconcile")
            return

        nodes = self._list_nodes()
        assigned = [pod for pod in pods if getattr(getattr(pod, "spec", None), "node_name", None)]

        assigned_by_node: Dict[str, V1Pod] = {}
        for existing in assigned:
            node_name = getattr(getattr(existing, "spec", None), "node_name", None)
            if node_name:
                assigned_by_node[node_name] = existing

        plan = plan_assignments(
            {
                "pending_pods": pending,
                "nodes": nodes,
                "assigned_pods": assigned,
            }
        )

        scheduled_names: Set[str] = set()
        scheduled_keys: Set[str] = set()
        gang_assignments: Dict[str, List[V1Pod]] = {}
        victim_preemptor: Dict[str, V1Pod] = {}

        for pod, node in plan.bindings:
            metadata = getattr(pod, "metadata", None)
            if metadata is not None and getattr(metadata, "name", None):
                scheduled_names.add(metadata.name)
            lookup_key = self._event_lookup_key(pod)
            if lookup_key:
                scheduled_keys.add(lookup_key)

            node_name = getattr(getattr(node, "metadata", None), "name", None)
            if node_name:
                previous = assigned_by_node.get(node_name)
                if previous:
                    victim_key = self._event_lookup_key(previous)
                    if victim_key:
                        victim_preemptor[victim_key] = pod

            gang_name = pod_group(pod)
            if gang_name:
                gang_assignments.setdefault(gang_name, []).append(pod)

        for victim in plan.preemptions:
            try:
                key = self._pod_identity(victim)
                if key:
                    self._eviction_watchlist.add(key)

                preemptor = None
                lookup_key = self._event_lookup_key(victim)
                if lookup_key:
                    preemptor = victim_preemptor.get(lookup_key)

                self._emit_preemption_event(victim, preemptor)
                self._evict(victim)
                logging.info(
                    "Evicting %s/%s for higher-priority workload",
                    victim.metadata.namespace,
                    victim.metadata.name,
                )
            except ApiException as exc:
                logging.warning(
                    "Failed to evict %s/%s: %s",
                    victim.metadata.namespace,
                    victim.metadata.name,
                    exc,
                )

        for pod, node in plan.bindings:
            try:
                node_name = getattr(getattr(node, "metadata", None), "name", None)
                if not node_name:
                    logging.debug(
                        "Skipping bind for %s/%s due to missing node name",
                        pod.metadata.namespace,
                        pod.metadata.name,
                    )
                    continue
                self._bind(pod, node_name)
                logging.info(
                    "Bound %s/%s to node %s",
                    pod.metadata.namespace,
                    pod.metadata.name,
                    node_name,
                )
                self._emit_scheduled_event(pod, node_name)

                gang_name = pod_group(pod)
                if gang_name:
                    gang_size = pod_group_size(pod) or len(gang_assignments.get(gang_name, []))
                    self._emit_gang_scheduled_event(pod, gang_name, gang_size)
            except ApiException as exc:
                logging.warning(
                    "Failed to bind %s/%s to %s: %s",
                    pod.metadata.namespace,
                    pod.metadata.name,
                    node_name,
                    exc,
                )

        unscheduled_pending = [
            pod
            for pod in pending
            if getattr(getattr(pod, "metadata", None), "name", None) not in scheduled_names
        ]

        if unscheduled_pending:
            self._emit_gang_pending_events(unscheduled_pending, assigned, scheduled_keys)

        if self._should_retry(plan, unscheduled_pending, retry_attempt):
            delay = self.retry_backoff[min(retry_attempt, len(self.retry_backoff) - 1)]
            logging.debug(
                "Retrying reconcile in %.1fs (attempt %d, %d pods still pending)",
                delay,
                retry_attempt + 1,
                len(unscheduled_pending),
            )
            time.sleep(delay)
            self._reconcile(retry_attempt + 1)

    def _process_event(self, event: Dict[str, object]) -> None:
        pod_obj = event.get("object")
        if pod_obj is None:
            return
        pod = pod_obj  # type: ignore[assignment]
        event_type = event.get("type")
        key = self._pod_identity(pod)

        if event_type == "DELETED" and key and key in self._eviction_watchlist:
            self._eviction_watchlist.discard(key)
            logging.debug("Reconciling after victim %s/%s deletion", key[0], key[1])
            self._reconcile()
            return

        if not self._pod_needs_scheduling(pod):
            return

        logging.debug(
            "Reconciling after %s event for %s/%s",
            event_type,
            getattr(getattr(pod, "metadata", None), "namespace", None),
            getattr(getattr(pod, "metadata", None), "name", None),
        )
        self._reconcile()

    def _list_scheduler_pods(self) -> List[V1Pod]:
        response = self.core_api.list_pod_for_all_namespaces(
            field_selector=f"spec.schedulerName={SCHEDULER_NAME}"
        )
        return response.items or []

    def _list_nodes(self) -> List[V1Node]:
        response = self.core_api.list_node()
        return response.items or []

    def _bind(self, pod: V1Pod, node_name: str) -> None:
        binding = V1Binding(
            metadata=V1ObjectMeta(name=pod.metadata.name, namespace=pod.metadata.namespace),
            target=V1ObjectReference(api_version="v1", kind="Node", name=node_name),
        )
        self.core_api.create_namespaced_binding(
            namespace=pod.metadata.namespace,
            body=binding,
            _preload_content=False,
        )

    def _evict(self, pod: V1Pod) -> None:
        eviction = V1Eviction(
            metadata=V1ObjectMeta(name=pod.metadata.name, namespace=pod.metadata.namespace),
            delete_options=V1DeleteOptions(),
        )
        try:
            self.core_api.create_namespaced_pod_eviction(
                name=pod.metadata.name,
                namespace=pod.metadata.namespace,
                body=eviction,
            )
        except ApiException as exc:
            if exc.status == 404:
                logging.info(
                    "Pod %s/%s disappeared before eviction",
                    pod.metadata.namespace,
                    pod.metadata.name,
                )
                return
            logging.debug(
                "Eviction via policy API failed (%s), attempting delete", exc.status
            )
            self.core_api.delete_namespaced_pod(
                name=pod.metadata.name,
                namespace=pod.metadata.namespace,
                body=V1DeleteOptions(grace_period_seconds=0),
            )

    def _emit_preemption_event(self, victim: V1Pod, preemptor: Optional[V1Pod]) -> None:
        old_priority = pod_priority(victim)
        preemptor_meta = getattr(preemptor, "metadata", None) if preemptor else None
        preemptor_name = getattr(preemptor_meta, "name", None) or "unknown"
        preemptor_priority: str | int
        if preemptor is not None:
            preemptor_priority = pod_priority(preemptor)
        else:
            preemptor_priority = "?"

        message = (
            f"Preempted by higher priority pod {preemptor_name} "
            f"(priority {preemptor_priority} > {old_priority})"
        )
        create_scheduler_event(self.core_api, victim, "Preempted", message, event_type="Normal")

    def _emit_scheduled_event(self, pod: V1Pod, node_name: str) -> None:
        metadata = getattr(pod, "metadata", None)
        pod_name = getattr(metadata, "name", None) or "unknown"
        priority = pod_priority(pod)
        message = (
            f"Successfully assigned {pod_name} to {node_name} by {SCHEDULER_NAME} "
            f"(priority: {priority})"
        )
        create_scheduler_event(self.core_api, pod, "Scheduled", message, event_type="Normal")

    def _emit_gang_scheduled_event(self, pod: V1Pod, gang_name: str, gang_size: int) -> None:
        message = f"Scheduled as part of gang '{gang_name}' with {gang_size} pods"
        create_scheduler_event(
            self.core_api,
            pod,
            "GangScheduled",
            message,
            event_type="Normal",
        )

    def _emit_gang_pending_events(
        self,
        unscheduled: Sequence[V1Pod],
        assigned: Sequence[V1Pod],
        scheduled_keys: Set[str],
    ) -> None:
        pending_infos = [PodInfo.from_pod(pod) for pod in unscheduled if pod_group(pod)]
        if not pending_infos:
            return

        assigned_infos = [
            PodInfo.from_pod(pod)
            for pod in assigned
            if pod_group(pod) and getattr(getattr(pod, "spec", None), "node_name", None)
        ]

        group_states = build_group_states(pending_infos, assigned_infos)

        for group_name, state in group_states.items():
            remaining_pending = [
                info
                for info in state.pending
                if self._event_lookup_key(info.pod) not in scheduled_keys
            ]
            if not remaining_pending:
                continue

            current_size = len(state.running)
            required_nodes = len(remaining_pending)
            expected_size = state.expected_size or (current_size + required_nodes)
            expected_size = max(expected_size, current_size + required_nodes)

            message = (
                f"Gang '{group_name}' waiting for capacity: {current_size}/{expected_size} pods ready, "
                f"need {required_nodes} nodes"
            )

            for info in remaining_pending:
                create_scheduler_event(
                    self.core_api,
                    info.pod,
                    "GangPending",
                    message,
                    event_type="Warning",
                )

    def _should_retry(
        self,
        plan: PlanResult,
        pending: Sequence[V1Pod],
        retry_attempt: int,
    ) -> bool:
        if retry_attempt >= len(self.retry_backoff):
            return False
        if plan.preemptions:
            return True
        return bool(pending)

    @staticmethod
    def _pod_needs_scheduling(pod: V1Pod) -> bool:
        spec = getattr(pod, "spec", None)
        if spec is None:
            return False
        if getattr(spec, "scheduler_name", None) not in (SCHEDULER_NAME,):
            return False
        if getattr(spec, "node_name", None):
            return False
        return True

    @staticmethod
    def _pod_identity(pod: V1Pod) -> Optional[Tuple[str, str]]:
        metadata = getattr(pod, "metadata", None)
        if metadata is None:
            return None
        namespace = getattr(metadata, "namespace", None)
        name = getattr(metadata, "name", None)
        if not namespace or not name:
            return None
        return namespace, name

    @staticmethod
    def _event_lookup_key(pod: V1Pod) -> Optional[str]:
        metadata = getattr(pod, "metadata", None)
        if metadata is None:
            return None
        uid = getattr(metadata, "uid", None)
        if uid:
            return f"uid:{uid}"
        namespace = getattr(metadata, "namespace", None)
        name = getattr(metadata, "name", None)
        if namespace and name:
            return f"ns:{namespace}/{name}"
        return None

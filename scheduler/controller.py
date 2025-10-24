"""Core scheduling controller for slurm-sched."""

from __future__ import annotations

import logging
import time
from typing import Dict, List, Optional, Sequence, Set, Tuple

from kubernetes import watch
from kubernetes.client import (
    CoreV1Api,
    V1Binding,
    V1DeleteOptions,
    V1Eviction,
    V1Node,
    V1ObjectMeta,
    V1ObjectReference,
    V1Pod,
)
from kubernetes.client.rest import ApiException

from scheduler.planner import PlanResult, plan_assignments

SCHEDULER_NAME = "slurm-sched"
DEFAULT_WATCH_TIMEOUT_SECONDS = 30
DEFAULT_RETRY_DELAY_SECONDS = 2
DEFAULT_RETRY_BACKOFF: Tuple[float, ...] = (1.0, 3.0, 6.0, 12.0, 24.0, 30.0)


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
        """Observe cluster state and bind pending pods."""
        pods = self._list_scheduler_pods()
        pending = [pod for pod in pods if self._pod_needs_scheduling(pod)]

        if not pending:
            logging.debug("No pending pods detected during reconcile")
            return

        nodes = self._list_nodes()
        assigned = [pod for pod in pods if getattr(getattr(pod, "spec", None), "node_name", None)]

        plan = plan_assignments(
            {
                "pending_pods": pending,
                "nodes": nodes,
                "assigned_pods": assigned,
            }
        )

        for victim in plan.preemptions:
            try:
                key = self._pod_identity(victim)
                if key:
                    self._eviction_watchlist.add(key)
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
                    logging.debug("Skipping bind for %s/%s due to missing node name", pod.metadata.namespace, pod.metadata.name)
                    continue
                self._bind(pod, node_name)
                logging.info(
                    "Bound %s/%s to node %s",
                    pod.metadata.namespace,
                    pod.metadata.name,
                    node_name,
                )
            except ApiException as exc:
                logging.warning(
                    "Failed to bind %s/%s to %s: %s",
                    pod.metadata.namespace,
                    pod.metadata.name,
                    node_name,
                    exc,
                )

        scheduled_names = {
            getattr(getattr(pod, "metadata", None), "name", None)
            for pod, _ in plan.bindings
        }
        unscheduled_pending = [
            pod
            for pod in pending
            if getattr(getattr(pod, "metadata", None), "name", None) not in scheduled_names
        ]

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
                "Eviction via policy API failed (%s), attempting delete",
                exc.status,
            )
            try:
                self.core_api.delete_namespaced_pod(
                    name=pod.metadata.name,
                    namespace=pod.metadata.namespace,
                    body=V1DeleteOptions(grace_period_seconds=0),
                )
            except ApiException as delete_exc:
                logging.warning(
                    "Failed to delete %s/%s after eviction failure: %s",
                    pod.metadata.namespace,
                    pod.metadata.name,
                    delete_exc,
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

"""Entry point for the slurm-sched scheduler."""

from __future__ import annotations

import logging
import time
from typing import List, Tuple

from kubernetes import client, config, watch
from kubernetes.client import (
    CoreV1Api,
    V1Binding,
    V1DeleteOptions,
    V1Eviction,
    V1ObjectMeta,
    V1ObjectReference,
    V1Pod,
)
from kubernetes.client.rest import ApiException

from scheduler.planner import plan_assignments

SCHEDULER_NAME = "slurm-sched"
WATCH_TIMEOUT_SECONDS = 30
RETRY_DELAY_SECONDS = 2
RETRY_BACKOFF_SECONDS: Tuple[float, ...] = (
    1.0,
    3.0,
    6.0,
    12.0,
    24.0,
    30.0,
)  # Allows retries across common 30s pod termination grace periods


def main() -> None:
    """Run the scheduler event loop."""
    _configure_logging()
    core_api = _build_core_v1_api()
    watcher = watch.Watch()
    logging.info("slurm-sched started")

    _reconcile(core_api)

    while True:
        try:
            stream = watcher.stream(
                core_api.list_pod_for_all_namespaces,
                field_selector=f"spec.schedulerName={SCHEDULER_NAME}",
                timeout_seconds=WATCH_TIMEOUT_SECONDS,
            )
            for event in stream:
                pod: V1Pod = event["object"]  # type: ignore[assignment]
                if not _pod_needs_scheduling(pod):
                    continue
                logging.debug(
                    "Reconciling after %s event for %s/%s",
                    event.get("type"),
                    pod.metadata.namespace,
                    pod.metadata.name,
                )
                _reconcile(core_api)
        except ApiException as exc:
            logging.warning("API error while watching pods: %s", exc)
            time.sleep(RETRY_DELAY_SECONDS)
        except KeyboardInterrupt:
            logging.info("slurm-sched shutting down")
            break
        except Exception:  # pragma: no cover - safety net for unexpected errors.
            logging.exception("Unexpected error in watch loop")
            time.sleep(RETRY_DELAY_SECONDS)


def _reconcile(core_api: CoreV1Api, retry_attempt: int = 0) -> None:
    """Observe cluster state and bind pending pods."""
    pods = _list_scheduler_pods(core_api)
    pending = [pod for pod in pods if _pod_needs_scheduling(pod)]

    if not pending:
        logging.debug("No pending pods detected during reconcile")
        return

    nodes = _list_nodes(core_api)
    assigned = [
        pod
        for pod in pods
        if getattr(getattr(pod, "spec", None), "node_name", None)
    ]

    plan = plan_assignments(
        {
            "pending_pods": pending,
            "nodes": nodes,
            "assigned_pods": assigned,
        }
    )

    for victim in plan.preemptions:
        try:
            _evict(core_api, victim)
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
            _bind(core_api, pod, node.metadata.name)
            logging.info(
                "Bound %s/%s to node %s",
                pod.metadata.namespace,
                pod.metadata.name,
                node.metadata.name,
            )
        except ApiException as exc:
            logging.warning(
                "Failed to bind %s/%s to %s: %s",
                pod.metadata.namespace,
                pod.metadata.name,
                node.metadata.name,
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

    if _should_retry(plan, unscheduled_pending, retry_attempt):
        delay = RETRY_BACKOFF_SECONDS[min(retry_attempt, len(RETRY_BACKOFF_SECONDS) - 1)]
        logging.debug(
            "Retrying reconcile in %.1fs (attempt %d, %d pods still pending)",
            delay,
            retry_attempt + 1,
            len(unscheduled_pending),
        )
        time.sleep(delay)
        _reconcile(core_api, retry_attempt + 1)


def _configure_logging() -> None:
    logging.basicConfig(
        level=logging.DEBUG,
        format="%(asctime)s %(levelname)s [slurm-sched] %(message)s",
    )


def _build_core_v1_api() -> CoreV1Api:
    """Load configuration and construct a CoreV1 API client."""
    try:
        config.load_incluster_config()
        logging.info("Loaded in-cluster Kubernetes configuration")
    except config.ConfigException:
        config.load_kube_config()
        logging.info("Loaded kubeconfig for Kubernetes configuration")
    return client.CoreV1Api()


def _list_scheduler_pods(core_api: CoreV1Api) -> List[V1Pod]:
    response = core_api.list_pod_for_all_namespaces(
        field_selector=f"spec.schedulerName={SCHEDULER_NAME}"
    )
    return response.items or []


def _list_nodes(core_api: CoreV1Api):
    response = core_api.list_node()
    return response.items or []


def _pod_needs_scheduling(pod: V1Pod) -> bool:
    spec = getattr(pod, "spec", None)
    if spec is None:
        return False
    if getattr(spec, "scheduler_name", None) not in (SCHEDULER_NAME,):
        return False
    if getattr(spec, "node_name", None):
        return False
    return True


def _bind(core_api: CoreV1Api, pod: V1Pod, node_name: str) -> None:
    binding = V1Binding(
        metadata=V1ObjectMeta(name=pod.metadata.name, namespace=pod.metadata.namespace),
        target=V1ObjectReference(api_version="v1", kind="Node", name=node_name),
    )
    core_api.create_namespaced_binding(
        namespace=pod.metadata.namespace,
        body=binding,
        _preload_content=False,
    )


def _evict(core_api: CoreV1Api, pod: V1Pod) -> None:
    eviction = V1Eviction(
        metadata=V1ObjectMeta(name=pod.metadata.name, namespace=pod.metadata.namespace),
        delete_options=V1DeleteOptions(),
    )
    try:
        core_api.create_namespaced_pod_eviction(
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
        core_api.delete_namespaced_pod(
            name=pod.metadata.name,
            namespace=pod.metadata.namespace,
            body=V1DeleteOptions(grace_period_seconds=0),
        )


def _should_retry(
    plan: "PlanResult", pending: List[V1Pod], retry_attempt: int
) -> bool:
    if retry_attempt >= len(RETRY_BACKOFF_SECONDS):
        return False
    if plan.preemptions:
        return True
    return bool(pending)


if __name__ == "__main__":
    main()

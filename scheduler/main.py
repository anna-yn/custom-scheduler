"""Entry point for the slurm-sched scheduler."""

from __future__ import annotations

import logging

from kubernetes import client, config

from scheduler.controller import SlurmScheduler


def main() -> None:
    """Configure dependencies and start the scheduler loop."""
    _configure_logging()
    core_api = _build_core_v1_api()
    scheduler = SlurmScheduler(core_api)
    scheduler.run()


def _configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [slurm-sched] %(message)s",
    )


def _build_core_v1_api() -> client.CoreV1Api:
    """Load configuration and construct a CoreV1 API client."""
    try:
        config.load_incluster_config()
        logging.info("Loaded in-cluster Kubernetes configuration")
    except config.ConfigException:
        config.load_kube_config()
        logging.info("Loaded kubeconfig for Kubernetes configuration")
    return client.CoreV1Api()


if __name__ == "__main__":
    main()

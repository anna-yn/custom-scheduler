#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV_DIR="${VENV_DIR:-${SCRIPT_DIR}/.venv}"
NAMESPACE="${SCHEDULER_NAMESPACE:-kube-system}"

echo "[slurm-sched] creating virtualenv at ${VENV_DIR}"
python3 -m venv "${VENV_DIR}"
# shellcheck disable=SC1090
. "${VENV_DIR}/bin/activate"

pip install --upgrade pip >/dev/null
pip install kubernetes >/dev/null

echo "[slurm-sched] applying RBAC manifests in namespace ${NAMESPACE}"
kubectl apply -f "${SCRIPT_DIR}/rbac.yaml"

echo "[slurm-sched] starting scheduler"
PYTHONPATH="${SCRIPT_DIR}" python -m scheduler.main

# slurm-sched

`slurm-sched` is a lightweight secondary scheduler that mimics the default Kubernetes scheduler with a strict one-pod-per-node policy. It watches for pods that request `spec.schedulerName: slurm-sched`, selects the first ready node not already occupied by another slurm-scheduled pod, and binds the pod.

## Requirements

- Python 3.10+
- `kubectl` pointed at a cluster where you can create RBAC objects
- Access to a kubeconfig or in-cluster credentials

## Quick start

```bash
./setup.sh
```

The script creates a local virtualenv, installs the Kubernetes Python client, applies `rbac.yaml`, and starts the scheduler (`python -m scheduler.main`). Press `Ctrl+C` to stop the scheduler.

## Sample workload

`samples/pods.yaml` contains simple BusyBox pods that demonstrate:

- explicit `spec.schedulerName: slurm-sched`
- priority annotations at `sched.example.com/priority` (higher wins, missing/invalid treated as 0)
- a two-pod gang via `sched.example.com/pod-group`

Apply them with `kubectl apply -f samples/pods.yaml` and watch the scheduler logs as pods bind to nodes.

## Testing

Unit tests cover the minimal planner behaviour. Run them with:

```bash
python -m venv .venv && . .venv/bin/activate
pip install --upgrade pip pytest
pytest
```

## Design notes

- `scheduler/main.py` handles client setup, watches pods with `spec.schedulerName: slurm-sched`, and binds decisions returned from the planner.
- `scheduler/planner.py` is pure logic: it ranks pods by `sched.example.com/priority` (descending, defaults to 0), breaks ties with creation time, and enforces one-pod-per-node. Pods sharing a `sched.example.com/pod-group` only bind when enough nodes are free for the entire gang.
- `rbac.yaml` ships a service account plus namespaced RBAC for pod operations and a cluster role for node listings. Adjust namespaces as needed for your cluster.

Future iterations can layer in slurm-aware preemption and richer gang semantics while keeping the same entry points. The entire repository is kept well under the 5,000 line limit to stay take-home friendly.

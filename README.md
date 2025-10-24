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
- a two-pod gang via `sched.example.com/pod-group` and `sched.example.com/pod-group-size`
- a holding gang that never schedules because it requires two simultaneous free nodes

Apply them with `kubectl apply -f samples/pods.yaml` and watch the scheduler logs as pods bind to nodes.

### Extra scenarios

Additional manifests under `samples/` help exercise specific behaviours:

- `test-priority-basic.yaml` – 4 pods targeting a 3-node cluster; the lowest priority remains pending.
- `test-preemption.yaml` / `test-preemption-attacker.yaml` – saturate the cluster with low-priority pods, then introduce a higher-priority preemptor.
- `test-gang-success.yaml` and `test-gang-failure.yaml` – gang of two (succeeds) versus gang of four (fails) on a 3-node cluster. Both use `sched.example.com/pod-group-size` so the scheduler waits until it has seen the entire gang before binding any member.
- `test-gang-preemption.yaml` / `test-gang-preemption-attacker.yaml` – a high-priority gang arriving to evict low-priority singles.
- `test-mixed-priority.yaml` – mixture of singles and a medium-priority gang competing for three nodes.

### Gang scheduling annotations

The scheduler relies on two annotations to coordinate gang workloads:

- `sched.example.com/pod-group` groups pods into the same gang.
- `sched.example.com/pod-group-size` declares how many pods belong to the gang so the scheduler waits until it has observed them all before binding or preempting.

This lightweight annotation approach keeps the project dependency-free and avoids introducing a CRD such as the full scheduler-plugins `PodGroup`. It is easy to migrate to richer primitives later if needed.

## Testing

Unit tests cover the minimal planner behaviour. Run them with:

```bash
python -m venv .venv && . .venv/bin/activate
pip install --upgrade pip pytest
pytest
```

## Design notes

- `scheduler/main.py` handles client setup, watches pods with `spec.schedulerName: slurm-sched`, and binds decisions returned from the planner. Each reconcile pass uses a bounded backoff (1s → 30s) to retry scheduling whenever we evict victims or leave pods pending, giving 30s grace-period terminations time to clear without hammering the API. Evicted pods land on a watchlist so their subsequent `DELETED` events trigger an immediate reconcile instead of polling the entire cluster.
- `scheduler/planner.py` is pure logic: it ranks pods by `sched.example.com/priority` (descending, defaults to 0), breaks ties with creation time, and enforces one-pod-per-node. Pods sharing a `sched.example.com/pod-group` only bind when enough nodes are free for the entire gang. If they declare `sched.example.com/pod-group-size`, the scheduler waits until it has observed the full gang before binding or preempting. Pending gang members borrow the highest priority from any already-running peer in the same group so that a partially scheduled gang can still evict the victims that enabled it. We intentionally rely on annotations instead of a PodGroup CRD to keep the scheduler simple to install and reason about.
- `rbac.yaml` ships a service account plus namespaced RBAC for pod operations and a cluster role for node listings. Adjust namespaces as needed for your cluster.
- Preemption logic only ever targets pods originally bound by `slurm-sched`, never workloads owned by other schedulers. Evictions are attempted via the Kubernetes eviction API, with a delete fallback if necessary.
- Every successful eviction records a Kubernetes Event (`reason=PreemptedForHigherPriority`) so you can audit preemption activity via `kubectl get events`.

Future iterations can layer in leader election, richer preemption heuristics (e.g., cost-based victim selection), or performance optimisations for large clusters while keeping the same entry points. The entire repository is kept well under the 5,000 line limit to stay take-home friendly.

## Known limitations

- **Kubernetes Events**: The scheduler is intended to emit Events (e.g., `Scheduled`, `Preempted`, `GangScheduled`, `GangPending`). In practice, reliably supporting both `core/v1` and `events.k8s.io/v1` across different client/cluster versions proved tricky and we did not make this fully robust in time. As a result, you may not see Events show up consistently via `kubectl get events`.
  - Workaround: rely on the scheduler logs as the source of truth for scheduling and preemption activity.
  - If you want to experiment, ensure the scheduler's service account can create Events and that your cluster/client versions align on either `core/v1` or `events.k8s.io/v1`.

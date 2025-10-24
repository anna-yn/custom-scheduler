# slurm-sched

`slurm-sched` is a lightweight secondary scheduler for Kubernetes. It complements the default scheduler by handling only pods that opt in via `spec.schedulerName: slurm-sched`, using a simple one-pod-per-node policy and predictable tie-breaking.

Headline capabilities:

- Priority: higher `sched.example.com/priority` wins (defaults to 0); ties break by creation time.
- Gang scheduling: group pods with `sched.example.com/pod-group` and `sched.example.com/pod-group-size`; schedule only when the full gang can fit.
- Preemption (self-only): to make room for higher-priority singles or gangs, evicts only pods previously scheduled by `slurm-sched`.
- Backoff and signals: bounded retry/backoff to avoid thrashing; plus Kubernetes Events-based retries.

## Features

### Priority
- Annotation: `sched.example.com/priority` (integer, default 0).
- Higher values win; ties break by creation time.

### Gang scheduling
- Annotations: `sched.example.com/pod-group`, `sched.example.com/pod-group-size`.
- Binds only when the full gang is observed and enough nodes are free.

### Preemption
- Evicts only pods previously scheduled by `slurm-sched` (self-only).
- Makes room for higher-priority singles or gangs when needed.

### Backoff and signals
- Bounded reconcile backoff to avoid API thrashing.
- Retries triggered by relevant Pod/Node events; emits logs and (where supported) Kubernetes Events.

## Requirements

- Python 3.10+
- `kubectl` pointed at a cluster where you can create RBAC objects
- Access to a kubeconfig or in-cluster credentials

## Quick start

```bash
./setup.sh
```

The script creates a local virtualenv, installs the Kubernetes Python client, applies `rbac.yaml`, and starts the scheduler (`python -m scheduler.main`). Press `Ctrl+C` to stop the scheduler.

## 5-minute reviewer checklist

1. Start scheduler and watch logs:

   ```bash
   ./setup.sh
   ```

   Expect to see a log line similar to: `slurm-sched started`.

2. Run the interactive end-to-end checks (covers priority, gang, preemption):

   ```bash
   ./samples/run_tests.sh
   ```

   The script runs four scenarios and prints expected outcomes:
   - Priority Scheduling: top three priorities Running; lowest priority Pending.
   - Gang Success: both gang pods Running together.
   - Gang Failure: all four gang pods Pending (insufficient simultaneous capacity).
   - Preemption: high-priority preemptor Running, one low-priority victim Pending.

   Note: the script deletes all pods in the current namespace at each step.

3. Events and/or logs:
   - If Events are supported in your cluster/client, look for reasons: `Scheduled`, `Preempted`, `GangScheduled`, `GangPending`.
   - Otherwise, rely on the logs printed by the scheduler process.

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

Unit tests cover the minimal planner behaviour.

If you used `./setup.sh`, reuse the same virtualenv:

```bash
. .venv/bin/activate
pytest -q
```

Otherwise:

```bash
./setup.sh   # creates .venv and installs deps
pytest -q
```

Optional end-to-end helpers:

```bash
./samples/run_tests.sh
```

## Verification

Quick checks to build confidence after starting the scheduler:

- Check pods and node placement:

```bash
kubectl get pods -o wide
kubectl describe pod <pod-name>
```

- Run a preemption scenario and observe results:

```bash
kubectl apply -f samples/test-preemption.yaml
kubectl apply -f samples/test-preemption-attacker.yaml
```

Expect the higher-priority attacker to bind and lower-priority victims (scheduled by `slurm-sched`) to be evicted and restart/pending.


## Design notes

- `scheduler/main.py` handles client setup, watches pods with `spec.schedulerName: slurm-sched`, and binds decisions returned from the planner. Each reconcile pass uses a bounded backoff (1s → 30s) to retry scheduling whenever we evict victims or leave pods pending, giving 30s grace-period terminations time to clear without hammering the API. Evicted pods land on a watchlist so their subsequent `DELETED` events trigger an immediate reconcile instead of polling the entire cluster.
- `scheduler/planner/allocation.py` contains the planning logic: it ranks pods by `sched.example.com/priority` (descending, default 0), breaks ties by creation time, enforces one-pod-per-node, and computes bindings and preemptions. Pods sharing a `sched.example.com/pod-group` only bind when enough nodes are free for the entire gang. If they declare `sched.example.com/pod-group-size`, the scheduler waits until it has observed the full gang before binding or preempting. Pending gang members inherit the highest priority from any already-running peer in the same group so that a partially scheduled gang can still evict the victims that enabled it.
- `scheduler/planner/models.py` provides shared data structures and helpers (priority parsing, group parsing, node readiness, sorting).
- `rbac.yaml` ships a service account plus namespaced RBAC for pod operations and a cluster role for node listings. Adjust namespaces as needed for your cluster.
- Preemption logic only ever targets pods originally bound by `slurm-sched`, never workloads owned by other schedulers. Evictions are attempted via the Kubernetes eviction API, with a delete fallback if necessary.
- Every successful eviction records a Kubernetes Event (`reason=PreemptedForHigherPriority`) so you can audit preemption activity via `kubectl get events`.

Future iterations can layer in leader election, richer preemption heuristics (e.g., cost-based victim selection), or performance optimisations for large clusters while keeping the same entry points. The entire repository is kept well under the 5,000 line limit to stay take-home friendly.

## Known limitations

- **Kubernetes Events**: The scheduler is intended to emit Events (e.g., `Scheduled`, `Preempted`, `GangScheduled`, `GangPending`). In practice, reliably supporting both `core/v1` and `events.k8s.io/v1` across different client/cluster versions proved tricky, I wasted some time here but did not make this fully robust in time. As a result, you would not see Events show up via `kubectl get events`.
  - Workaround: rely on the scheduler logs as the source of truth for scheduling and preemption activity.
  - If you want to experiment, ensure the scheduler's service account can create Events and that your cluster/client versions align on either `core/v1` or `events.k8s.io/v1`.
- I realized in the last hour that I should've indexed more on unit tests. I was banking on the thought that my original basic logic was simple/sound enough that I didn't need to spend more time with unit tests and can continue with refactoring/adding features with the minimum set of tests. This ended up biting me and now I'm risking shipping an at least bug-free scheduler
- One feature that I intented to add but then didn't quite figure out is that the evicted nodes should go into pending, not deleted. The way I tried to achieve it is that we reschedule the pod when it gets evicted, and therefore it'll stay in pending by our scheduler logic. But I ran into some issues with the spec (specifically the termination grace period) somehow getting reset to default every time a pod gets evicted. This now works in the ./samples/run_tests.sh set of tests, but I don't have time to test it more thoroughly
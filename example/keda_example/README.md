# Autoscaling with KEDA

This example scales a Deployment of agilePool pods from the pool's own
concurrency demand.

KEDA's built-in `metrics-api` scaler reads `/metrics` from every ready
endpoint of a Service and sums the values. No Prometheus server and no
metrics adapter are involved: the scaler resolves the Service through its
EndpointSlice, fetches each pod endpoint directly and parses the Prometheus
text format.

The replica count follows the pool's raw Little's law demand instead of a CPU
proxy:

```
replicas = ceil( sum over pods of agilepool_workers_demand_littlelaw / budget )
```

`budget` is the concurrency one pod should carry before another pod is
added.

## The case this is built for: short IO-bound tasks

The demo task sleeps for `TASK_MS` (5 ms by default). While it waits, the
pod burns almost no CPU. Measured on a single-node kind cluster with an
offered load of 4000 requests/s against two pods:

| autoscaler | replicas | pod CPU | peak queue |
| --- | --- | --- | --- |
| none | 2 | 131m of 2000m | 17309 |
| CPU utilization 50% | 2 | 131m of 2000m | 17309 |
| this example | 2 → 6 | — | 9319, drained to 12 |

A CPU-based HPA never leaves two replicas: the pods are waiting on IO, not
burning CPU, so the utilization target is never reached and the backlog
grows without bound. The pool knows how many concurrent workers it wants,
and that number does not depend on the task being CPU-bound.

### The harder case: the downstream gets slow

The same holds when the arrival rate does not change but the service time
does. Injecting a 500 ms downstream call into the same workload:

| | per-tick service time | per-task service time |
| --- | --- | --- |
| legacy `workers_demand` during the storm | 0 | 237 → 442 |
| replicas | 2 → 2, never scales | 2 → 4 → 6 |
| peak queue | 3554 and still growing | 426, drained to 0 |
| pod CPU | 80m → 60m, it *drops* | 66m → 137m |

The CPU row is the interesting one. While the downstream is slow the pods
are waiting, so the CPU utilisation falls and a CPU-based HPA sees nothing
at all. It does not scale out, and with a scale-down policy it can even
scale *in* while the backlog grows.

This is also why the per-task service time measurement matters. The older
per-tick measurement only samples the service time when a task completes
inside one scaler tick, so a task slower than `10 × scalerPeriod` (100 ms
by default) is never measured at all. The demand then reads 0, the
external autoscaler sees nothing, and the pool never reports that it wants
more workers.

This is the one workload shape where the CPU proxy fails and the pool's own
signal works. For CPU-bound tasks a CPU-based HPA is the simpler choice.

## Requirements

- Kubernetes 1.23 or newer
- KEDA 2.19.0 or newer. `aggregationType` and
  `aggregateFromKubeServiceEndpoints` do not exist before 2.19.
- `agilepool_workers_demand_littlelaw`, which requires an agilePool release with
  this metric. With an older release, use
  `scaledobject-workers-target.yaml` instead.

## Quick start

Build the image from the repository root so that the module replace
directive resolves the library from the working tree:

```bash
docker build -f example/keda_example/Dockerfile -t agilepool-keda-example:1 .
```

On kind, load it into the node so the cluster does not pull it:

```bash
kind load docker-image --name <cluster> agilepool-keda-example:1
```

Deploy the workload and the autoscaler:

```bash
kubectl apply -f example/keda_example/deployment.yaml
kubectl apply -f example/keda_example/scaledobject-workers-demand.yaml
```

Watch the replica count react:

```bash
kubectl -n default get scaledobject keda-example -w
kubectl -n default get pods -l app=keda-example
```

Drive some load and watch the numbers move:

```bash
kubectl -n default run load --rm -it --image=curlimages/curl --restart=Never -- \
  sh -c 'while true; do curl -s -o /dev/null http://keda-example.default.svc.cluster.local:8080/work; done'
```

Stop the load and the deployment scales back down after the cooldown and the
scale-down stabilisation window.

## Which metric to scale on

| metric | unit | use it when |
| --- | --- | --- |
| `agilepool_workers_demand_littlelaw` | concurrency (float) | recommended for pods with a high request rate. Raw `arrivalRate × serviceTime / targetUtilization`, not rounded, and with no running, saturation, queue/backlog or capacity floors |
| `agilepool_workers_demand_instant` | concurrency (float) | recommended for pods with a low request rate. `runningTasks / targetUtilization + queuedTasks × serviceTime / demandHorizon`, built from live counters, so it does not inherit the arrival-rate quantization of the sampling window |
| `agilepool_workers_target` | concurrency | works with any agilePool v2 release. Clamped to the capacity, so the scale-out step is quantised to `capacity / budget` |
| `agilepool_workers_demand` | concurrency | legacy internal target. It includes the pool's own saturation, running-worker and queue-pressure floors, so use it for compatibility/debugging rather than a per-pod external budget |
| `agilepool_tasks_queued` | tasks | coarse fallback. The unit is a task count, so the same budget means something different for 1 ms and for 100 ms tasks |

The Little's law gauge derives its arrival rate from task counts sampled once
per `statsSamplePeriod` (100 ms by default) and reduced to the median of the
last `statsWindowSize` windows, so the rate is quantised to ten requests per
second: a pod serving twelve requests per second reports ten, and a pod
serving four reports zero — no demand at all, so an autoscaler never scales it
out. The instant gauge does not estimate an arrival rate; it reads the live
running-task count and the live queue depth, so its resolution is one
concurrent task and a burst shows up as soon as the submissions are queued.
`scaledobject-workers-instant.yaml` wires it up.

The instant value is instantaneous, so keep the scale-down stabilisation
window: it is what keeps a burst from turning into a flapping loop.

`workers_demand_littlelaw` is the external-scaling signal. It is computed
directly from the measured arrival rate and service time and deliberately
contains none of the internal worker-sizing floors. Its integer sibling
`workers_target` stays clamped to `POOL_WORKERS`; the legacy `workers_demand`
is published before the capacity clamp but still includes the running,
saturation and queue-pressure floors and integer rounding. Those floors are
useful for sizing workers inside one pool, but when summed across pods they can
make KEDA divide the backlog by the per-pod budget. The raw gauge is published
regardless of the pool's internal scaling mode; `WithLittleLawScaling()` is
still the default for consistent internal worker sizing.

Earlier versions of this example used `workers_demand`. Keep that metric for
backward compatibility and dashboards, but point external autoscaling at
`workers_demand_littlelaw`.

## Verified behaviour

The KEDA wiring below was verified on a single-node kind cluster with KEDA
2.21. Those measurements used the legacy `workers_demand` gauge; the shipped
ScaledObject now reads `workers_demand_littlelaw`, whose formula and unrounded
value are covered by the repository's unit tests.
The legacy observations were:

- The HPA condition reads `ScalingActive: True — the HPA was able to
  successfully calculate a replica count from external metric
  s0-metric-api-agilepool_workers_demand`, so the scaler resolves the gauge
  and sums it over the ready pods.
- `workers_demand` equals `workers_target` on every pod that is not clamped
  by its capacity, and `workers_saturated` stays at 0. On a pod that is
  clamped, `workers_demand` is larger and `workers_saturated` turns to 1. A
  summed demand of 29 against a summed target of 25 means one pod wanted
  twelve workers while it was only allowed eight.
- A summed demand of 29 with a budget of 4 asks for `ceil(29/4) = 8` pods.
  With `maxReplicaCount: 6` the HPA reports `ScalingLimited: True — the
  desired replica count is more than the maximum replica count`.
- The summed demand returns to zero once the load stops, and the deployment
  scales back in.

## Choosing the budget

The budget is `targetValue` in the ScaledObject. It is the number of
concurrent workers one pod should carry before another pod is added. With the
raw `workers_demand_littlelaw` gauge it is a policy choice rather than a
clamping workaround:

- `targetValue = POOL_WORKERS` sizes each pod for the pool's default 0.8 target
  utilization, because the utilization headroom is already part of the raw
  value.
- A lower `targetValue` deliberately leaves more burst headroom and buys more
  replicas.
- The example keeps `targetValue: "4"` for an 8-worker pod to reserve that extra
  headroom; the formula works with either value.

The legacy `workers_target` metric is still clamped and does need the older
budget-below-capacity rule.

## What the pods must do

1. **Serve `/metrics`.** `metrics.Handler(collector)` is enough.
2. **Have a readiness probe that reflects real readiness.** KEDA reads the
   ready endpoints of the EndpointSlice, so a pod that is not ready yet
   contributes nothing to the sum. This gives a cold start protection for
   free.
3. **Shut down gracefully on SIGTERM.** Kubernetes sends SIGTERM before it
   removes the pod from the endpoints. Stop accepting new work, let the
   in-flight tasks finish, then exit. `pool.Close()` rejects further
   submissions and `pool.Wait()` returns once every accepted task has
   completed.

## Traps

**Do not set `metricType: Value`.** `AverageValue` is the KEDA default and
selects the per-pod HPA formula, which computes `ceil(usage / target)`
without multiplying by the replica count. `Value` selects the other formula,
`ceil(usage / target * replicas)`, which scales out far too aggressively.

**Do not use `aggregationType: average`.** Averaging divides the summed
value by the number of endpoints, so N pods each reporting 8 become 8 in
total instead of 8N. The replica count then never grows. `sum` is the
correct aggregation for a per-pod value.

**Do not install the KEDA ScaledJob CRD with a plain `kubectl apply`.** The
CRD is larger than the 256 KB limit for the last-applied annotation, so the
apply fails. Use `kubectl apply --server-side`. Without the CRD the KEDA
operator crash-loops while waiting for its caches, the metrics API server
cannot reach it, and the HPA silently receives no metric at all: nothing
scales and nothing reports an error.

## Scope

This scheme is for services whose bottleneck is a goroutine pool inside one
process. It needs the application to expose the pool metrics, which is the
price of the signal: a CPU-based or queue-depth-based autoscaler needs no
code change.

It also assumes the pods run comparable work. The demand is measured per
pod and summed, so a pod that serves slower tasks reports a higher demand
than one that serves fast tasks.

## See also

- The metric reference in the [main README](../../readme.md#prometheus-metrics)
- `GetScalerDemand()` and `GetScalerTarget()` in the pool API

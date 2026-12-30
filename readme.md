# agilePool

<p align="center">
  <img src="assets/logo.jpg" alt="agilePool logo" width="260">
</p>

<p align="center">
  <a href="https://github.com/Yiming1997/agilePool/actions/workflows/ci.yml"><img src="https://github.com/Yiming1997/agilePool/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://codecov.io/gh/Yiming1997/agilePool"><img src="https://codecov.io/gh/Yiming1997/agilePool/branch/main/graph/badge.svg" alt="Codecov"></a>
  <a href="https://go.dev/"><img src="https://img.shields.io/badge/go-%3E%3D1.23.4-00ADD8" alt="Go Version"></a>
  <a href="https://github.com/Yiming1997/agilePool/tags"><img src="https://img.shields.io/github/v/tag/Yiming1997/agilePool?label=tag" alt="Tag"></a>
  <a href="https://pkg.go.dev/github.com/Yiming1997/agilePool/v2"><img src="https://pkg.go.dev/badge/github.com/Yiming1997/agilePool/v2.svg" alt="Go Reference"></a>
  
  <a href="LICENSE"><img src="https://img.shields.io/github/license/Yiming1997/agilePool" alt="License"></a>
  <a href="https://agilepool.stardreamer.cloud"><img src="https://img.shields.io/badge/Website-agilepool.stardreamer.cloud-2F6FED?logo=googlechrome&logoColor=white" alt="Website"></a>
  <a href="https://hub.xerj.org/contributors/Yiming1997"><img src="https://hub.xerj.org/contributors/Yiming1997/badge.svg" alt="XERJ Corpus Hub contributor"></a>
  <a href="https://awesome-go.com/#goroutines"><img src="https://awesome.re/mentioned-badge.svg" alt="Mentioned in Awesome Go"></a>
</p>

[简体中文](README_zh-CN.md)

`agilePool` is a high-performance goroutine pool for Go. It features **adaptive worker scaling** driven by sliding-window rate statistics, bounded concurrency, idle worker reuse, a sharded handoff queue with strict backpressure (plus an optional overflow buffer), retryable tasks, and graceful shutdown — ideal for applications submitting millions of small asynchronous jobs without unbounded goroutine growth.

## Features

- **Adaptive scaler** — sizes the pool from sliding-window medians and a measured per-task service time. **Little's law is the default** (`arrivalRate × serviceTime / targetUtilization`); `WithBacklogScaling()` opts into the backlog heuristics that aim to clear a queue within `drainHorizon`.
- **Bounded workers** with configurable capacity (`WithWorkerNumCapacity`).
- **Sharded handoff queue** — the submit channel is split into a power-of-two number of shards, so producers and workers do not serialise on a single channel lock.
- **Strict backpressure by default** — a submitter that finds the queue full waits for room; `WithOverflowBuffer` routes the task into a chunked linked-list buffer (hard-capped at `maxChunkLen`) instead.
- **Blocking & non-blocking** submit modes.
- **Submit-driven burst spawn** — a cold pool fans out on the submit path (up to `burstSpawnLimit` workers) instead of growing one scaler tick at a time.
- **Warm standby workers** — up to `warmIdleWorkers` goroutines stay parked on a wake channel, so the next task does not pay a goroutine start.
- **Automatic idle worker cleanup** — background cleaner purges idle workers that have been idle for more than a fixed 1s.
- **Pluggable idle containers** — LinkedList (FIFO), MinHeap (LRU), Treap (LRU), Slice (FIFO), RingQueue (circular buffer, O(1) Pop).
- **Retryable tasks** with exponential backoff (default) or custom backoff strategy.
- **Context-aware submission** — `SubmitCtx` supports cancellation before and after queueing.
- **Time-bounded submission** — `SubmitBefore` with a deadline window.
- **Graceful shutdown** — `Wait` blocks until all in-flight tasks complete; `Close` stops new submissions.
- **Custom logger** — plug any `Printf`/`Println` implementation (e.g. `zap.SugaredLogger`).
- **Lifecycle hooks** — `hook.NewHooks()` dispatches Submitted / Enqueued / Started / Completed / PoolClosed callbacks, with an optional Rejected extension; panicking callbacks are isolated and logged.
- **Prometheus metrics** — the optional `metrics` package exposes seventeen pool statistics in text format 0.0.4, including the scaler's internal target, the raw Little's law demand and the occupancy-based instant demand for external autoscaling.

## Installation

```bash
go get github.com/Yiming1997/agilePool/v2
```

## Quick Start

```go
package main

import (
	"time"

	agilepool "github.com/Yiming1997/agilePool/v2"
)

func main() {
	pool := agilepool.NewPool(agilepool.NewConfig())
	defer pool.Close()

	for i := 0; i < 1000; i++ {
		pool.Submit(agilepool.NewTask(func() error {
			time.Sleep(10 * time.Millisecond)
			return nil
		}))
	}

	pool.Wait()
}
```

## Configuration

Create a pool with `NewConfig` and functional options:

```go
pool := agilepool.NewPool(agilepool.NewConfig(
	agilepool.WithWorkerNumCapacity(20000),
	agilepool.WithCleanPeriod(500*time.Millisecond),
	agilepool.WithBlockMode(agilepool.BLOCK),
	agilepool.WithIdleContainerType(agilepool.LinkedListType),
	agilepool.WithScalerPeriod(10*time.Millisecond),
	agilepool.WithBacklogDecayFactor(0.3),
))
defer pool.Close()
```

### Available options

| Option | Default | Description |
| --- | --- | --- |
| `WithWorkerNumCapacity` | `math.MaxInt64` | Maximum number of running workers. Set it in production. |
| `WithTaskQueueSize` | `20000` | Total capacity of the internal handoff queues, split as `ceil(size / shards)` per shard. |
| `WithTaskQueueShards` | auto | Number of handoff shards, rounded up to a power of two. `<= 0` picks 1 shard below 1024 slots, otherwise `min(GOMAXPROCS, 32)`. |
| `WithBlockMode` | `BLOCK` | `BLOCK` queues tasks; `NONBLOCK` rejects submissions when the shards are full. |
| `WithOverflowBuffer` | off | Route submissions that find the queue full into the chunked buffer instead of making the submitter wait. |
| `WithIdleContainerType` | `LinkedListType` | Data structure for idle workers (see [Idle Worker Containers](#idle-worker-containers)). |
| `WithLockType` | `MutexLock` | Lock guarding the idle container: `MutexLock` (`sync.Mutex`) or `SpinLock`. |
| `WithCleanPeriod` | `500ms` | How often the background cleaner scans for expired idle workers. The 1s expiry age itself is fixed. |
| `WithWarmIdleWorkers` | `256` | Workers kept parked on the wake channel instead of returning to the idle container. `<= 0` disables warm parking. |
| `WithWarmIdleTimeout` | `1s` | How long a warm worker waits for work before exiting. |
| `WithSubmitDrivenGrowth` | `true` | Whether a submission may start a worker when the outstanding backlog exceeds the workforce. |
| `WithBurstSpawnLimit` | `256` | Workers the submit path may start before the scaler takes over. Refilled whenever the pool goes idle. |
| `WithStatsSamplePeriod` | `100ms` | Rate-statistics sampling interval. |
| `WithStatsWindowSize` | `10` | Number of sliding windows for median calculation; also the size of the service-time ring. |
| `WithScalerPeriod` | `10ms` | How often the scaler evaluates whether to spawn workers. |
| `WithTargetUtilization` | `0.8` | Duty cycle Little's law targets, in (0, 1]. Applies to Little's law mode and the raw external Little's law gauge, regardless of internal scaling mode. |
| `WithBacklogScaling` / `WithLittleLawScaling` | Little's law | Selects the scaling formula; Little's law is the default and `WithBacklogScaling()` opts into the backlog heuristics. |
| `WithBacklogDecayFactor` | `0.3` | Weight (0–1) for backlog in the scaler target formula. Higher values make the scaler more aggressive at draining queues. Backlog mode only. |
| `WithDrainHorizon` | `15ms` | Time the scaler aims to spend clearing the current backlog. The backlog-driven ramp-up target is `ceil(queuedTasks × serviceTime / drainHorizon)`, the number of workers that can finish the queued work within that time. Shorter horizons ramp up harder and cost more peak workers. Backlog mode only. |
| `WithZeroConsumeScaleInterval` | `100ms` | Minimum interval between growth steps of the zero-consume fallback: when the pool has queued work but the measured consumption is zero (e.g. a burst of long tasks after an idle period), the scaler grows on queue depth at most once per interval. |
| `WithMaxZeroConsumeScaleStep` | `64` | Maximum number of workers a single zero-consume growth step may add. |
| `WithPanicHandler` | `nil` | Custom `func(task Task, recovered any, stack []byte)` invoked when a task panics, replacing the default log line. Defaults to logging with `SetLogger`. |

Options ignore invalid values and keep the default, so a setting that appears to do nothing is usually out of range.

> **Note**: with the default backpressure the handoff queue *is* the pool's burst window — a submission that finds it full waits for room, which keeps queue delay bounded by the queue capacity. `WithOverflowBuffer` lets the submitter return immediately by storing those tasks in the chunked buffer, at the cost of extra work per submission and a deeper queue; `WithBlockMode(NONBLOCK)` rejects instead and is usually the better choice for a latency-sensitive producer.

## Submitting Tasks

### Basic submission

```go
pool.Submit(agilepool.NewTask(func() error {
	// Do work here.
	return nil
}))
```

`NewTask` wraps a plain `func() error` as a task. The `Task` execution method is private, so application code does not need to implement the task interface; use `TaskWithRetry` when retries are needed.

`TaskFunc` returns `error` for compatibility with retry patterns; plain `Submit` does not inspect the returned error.

### Observing acceptance

`Submit` reports nothing: a task refused because the pool is closed or saturated is dropped silently. Use `TrySubmit` when the caller must know:

```go
if !pool.TrySubmit(task) {
	http.Error(w, "system busy", http.StatusTooManyRequests)
}
```

`TrySubmit` never waits, in any work mode: a task that cannot be queued immediately is rejected, which makes it the natural admission gate for a `NONBLOCK` pool. To count rejections without changing the call site, register the optional `Rejected` hook (see [Lifecycle Hooks](#lifecycle-hooks)) or use the `metrics` collector.

### Context-aware submission

`SubmitCtx` supports cooperative cancellation:

```go
ctx, cancel := context.WithCancel(context.Background())
defer cancel()

pool.SubmitCtx(ctx, agilepool.TaskFunc(func() error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		// Do work here.
		return nil
	}
}))
```

Cancellation semantics:
- If `ctx` is already canceled before submission → task is **dropped**.
- In `BLOCK` mode, waiting for queue space is **interruptible** by `ctx` cancellation.
- If the task is queued but not yet started → worker skips execution when `ctx` is canceled.
- If the task has already started → the pool does **not** forcibly stop the goroutine; the task must check `ctx.Done()` or pass `ctx` to downstream calls.

### Deadline-bound submission

`SubmitBefore` schedules a task with a timeout window. If the deadline expires before the worker picks up the task, it is skipped. In `BLOCK` mode, a call waiting at the backpressure limit also returns when the deadline expires, without enqueueing the task.

```go
pool.SubmitBefore(
	agilepool.TaskFunc(func() error {
		time.Sleep(10 * time.Millisecond)
		return nil
	}),
	10*time.Second,
)
```

## Retryable Tasks

`TaskWithRetry` retries a task when it returns an error. Uses exponential backoff by default; provide `BackOffStrategy` for custom behaviour.

```go
pool.Submit(&agilepool.TaskWithRetry{
	MinBackOff: 1 * time.Second,
	MaxBackOff: 30 * time.Second,
	RetryNum:   3,
	Task: func() error {
		return errors.New("temporary failure")
	},
})
```

`RetryNum` counts *extra* attempts, so the task runs at most `RetryNum + 1` times, and the default backoff sleeps `MinBackOff × 2^n` (capped at `MaxBackOff`) before retry `n`. The retries sleep inside the worker goroutine: the worker stays occupied for the whole sequence, the measured service time includes the backoff, and the loop cannot be cancelled. A zero `MinBackOff` retries immediately.

## Idle Worker Containers

The pool reuses idle workers. Choose the container that fits your workload:

| Container | Ordering | Pop | Cleanup | Best for |
| --- | --- | --- | --- | --- |
| `LinkedListType` | Insertion order (FIFO) | O(1) | O(n) full scan | General-purpose, simple FIFO reuse. |
| `MinHeapType` | `lastActiveAt` (LRU) | O(log n) | O(k log n) early-stop | Many workers, efficient expiry scan. |
| `TreapType` | `lastActiveAt` (LRU) | Expected O(log n) | Expected O(log n + k) | Large batches of expired idle workers. |
| `SliceType` | Insertion order (FIFO) | O(1) | O(n) full scan | Moderate idle counts, cache-friendly. |
| `RingQueueType` | Insertion order (FIFO) | O(1) | O(n) scan with wrap | Fixed-capacity idle pool, O(1) Pop. |

```go
pool := agilepool.NewPool(agilepool.NewConfig(
	agilepool.WithIdleContainerType(agilepool.RingQueueType),
	agilepool.WithWorkerNumCapacity(20000),
))
```

## Adaptive Scaler

The scaler is the core mechanism that keeps the worker count aligned with the submission rate. It runs **every `scalerPeriod`** (default 10 ms) and uses a three-step pipeline:

**1. Rate sampling** — Every `statsSamplePeriod` (100 ms), the `statsSampler` swaps and resets the `submitCount` and `exitCount` counters and records them, together with the `consumeCount` delta and the running worker count, into sliding windows.

**2. Median extraction** — Each window retains the last `statsWindowSize` (10) samples **exactly**. `getMedianRates()` returns the **median** submit / consume / exit rate, which is far more resilient to short spikes than an average, and `getRunningAverage()` returns the mean running worker count over the same window.

> The rates are measured exactly on purpose. The scaler derives its target from exact samples — the *ratio* of two rates in backlog mode, the arrival rate itself in Little's law mode — and a bucketed histogram destroyed that: a submit rate of 10000 and a consume rate of 3571 landed in the same bucket and both came back as 6000, so the scaler concluded that it was keeping up and never grew the pool. Exact samples keep the signal intact.

**3. Scaling decision** — `scaleIfNeeded()` computes a target worker count, applies the floors listed below, then clamps it to the outstanding backlog (`pendingTasks`) and to `capacity`. The formula depends on the scaling mode.

### Default: Little's law

```
target = ceil(arrivalRate × serviceTime / targetUtilization)
```

`arrivalRate` is the submit median of the last statistics window scaled to per second, and `serviceTime` is the median duration of recently finished tasks — measured for every task into a lock-free ring and ignored when the newest sample is older than one statistics window. `targetUtilization` (default 0.8) leaves 20% headroom, because at exactly λW any arrival or service-time variance turns into a standing queue.

The raw Little's law value contains **no queue depth and no worker count** and is published for external autoscaling as `GetScalerLittleLawDemand()` and `agilepool_workers_demand_littlelaw`. It is unrounded and has no running-worker, saturation, queue/backlog or capacity floor. The internal worker target still applies those floors: `GetScalerTarget()` returns the clamped target and `GetScalerDemand()` the internal value before the capacity clamp (see [Autoscaling with KEDA](#autoscaling-with-keda)).

The internal target applies two additional corrections on top of the raw
formula; they do not change the raw external gauge:

- **Saturation bump** — while tasks are waiting for a worker, the target is raised to at least `running + max(running/2, 1)`. Little's law only measures the arrival rate the pool *accepts*, so a saturated pod and a correctly sized pod would otherwise report the same demand.
- **Blocked-submitter floor** — a submitter waiting for room in the handoff queue means work is offered faster than the pool takes it, even when the queue is too short to show a backlog. The floor asks for `running + max(running/2, blockedSubmitters)`.

When no task has been measured yet (a new or recently idle pool), Little's law has no `W` to multiply, so the target falls back to the outstanding backlog — or to the current worker count when there is no backlog — until the first measurement arrives.

### Opt-in: backlog heuristics

`WithBacklogScaling()` selects the older pipeline, which takes the larger of two targets:

```
rateTarget  = submitMed × runningAvg / consumeMed             (steady state)
drainTarget = ceil(queuedTasks × serviceTime / drainHorizon)   (burst ramp-up)
target      = max(rateTarget, drainTarget)
```

`runningAvg` is the **windowed average** concurrency, not the live worker count. That distinction matters: the implied service time (`runningAvg / consumeMed`) is a property of the observed window, so a scale-up cannot raise the pool's own target. With the live count the target was proportional to the current worker size, which let one burst multiply the pool on every scaler tick until the backlog brake stopped it.

| | live `running` | windowed `runningAvg` |
| --- | --- | --- |
| Target after a scale-up | rises again next tick | unchanged within the window |
| Steady-state peak goroutines (20k tasks/s, 1 ms tasks) | 439 | 47 |

`drainTarget` closes the gap the window leaves behind. The rate target only moves once per statistics window, so a cold pool that receives a burst stays at one worker for a whole window and then grows one bounded step per window — under IO workloads the burst is over before the target reacts and the throughput is lost.

`drainTarget` is the number of workers that can finish the queued work within `drainHorizon` (default 15 ms). Its service time is measured per task from a ring of recent completions, so it is available as soon as one task returns rather than after a whole window, and it describes the workload rather than the queue depth: a pool serving slow tasks opens a large one for the same queue, a pool serving fast tasks keeps a small one. The target contains no worker count, so it cannot feed back on the pool's own scaling decision, and it shrinks with the queue, so it cannot run away.

When a backlog exists, the backlog-weighted target treats the waiting work as extra arrivals through a **dynamic decay factor**:

```
pressure      = 1.0 when a submitter is blocked, else min(1.0, staging / consumeMed × 0.15)
dynamicDecay  = backlogDecayFactor + (1 - backlogDecayFactor) × pressure
waiting       = queuedTasks + blockedSubmitters
backlogTarget = (submitMed + waiting × dynamicDecay) × runningAvg / consumeMed
```

`staging` is whichever area actually holds the backlog: the handoff shards under the default backpressure, the chunked buffer when `WithOverflowBuffer` is enabled. Only waiting tasks count as extra arrivals — the tasks already executing are accounted for by the worker count.

This means:
- **Shallow backlog** → decay stays near `backlogDecayFactor` (0.3) → conservative scaling.
- **Deep backlog** → pressure pushes decay toward 1.0 → aggressive scaling to drain quickly.

### Applied to both modes

- **Backlog clamp** — the target never exceeds `pendingTasks`: a worker runs one task at a time, so more workers than outstanding tasks cannot help.
- **Capacity clamp** — the internal target never exceeds `capacity`; `GetScalerDemand()` publishes the internal target from before this clamp. The raw external gauge ignores the capacity, queue and running-worker floors entirely.
- **Queue-pressure floor** — once the pool has measured a service time and already runs at half its capacity or more, a pending backlog raises the target by a bounded step so it reaches the ceiling instead of settling at the current throughput. With the default unbounded capacity this floor never engages.
- **Exit compensation** — the spawn count adds the worker exits expected during the next tick (`exitMed`), and is re-checked under lock for thread safety before spawning.

### Tuning the scaler

| Scenario | Recommended tweak |
| --- | --- |
| Saturated pods that must scale out | Keep the default Little's law mode and tune `WithTargetUtilization` (lower = more headroom per pod). |
| Bursty, short-lived traffic | `WithBacklogScaling()` plus a higher `backlogDecayFactor` (e.g. 0.6) for faster ramp-up. |
| Bursty, IO-bound traffic | `WithBacklogScaling()` and a lower `WithDrainHorizon` (e.g. 8ms) so the pool opens up fast enough to drain the backlog. |
| Steady, predictable load | Decrease `scalerPeriod` to 5 ms for tighter tracking. |
| Memory-constrained | Lower `WithWorkerNumCapacity` to cap peak workers. |

## Lifecycle

**Wait** — blocks until all submitted tasks complete:

```go
pool.Wait()
```

**WaitContext** — like `Wait`, but bounded by a context. It returns `nil` once all accepted tasks have completed, or `ctx.Err()` when the context ends first. Unlike shutdown APIs that call `Close`, `WaitContext` never closes the pool: new submissions are still accepted while waiting, and the pool remains usable after a timeout. A `nil` ctx is treated as `context.Background()`:

```go
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
if err := pool.WaitContext(ctx); err != nil {
	// ctx expired while accepted tasks were still running; the pool is still open.
}
```

**Close** — stops accepting new tasks; later submissions are rejected. Already submitted tasks continue to run, and the sampler and scaler keep ticking until the pool has drained, so accepted work still gets workers. The idle cleaner exits immediately. Idempotent and safe from any goroutine, including from inside a task — but do not call `Wait` from inside a task: the caller's own task is part of the pending count, so it can never reach zero.

```go
pool.Close()
```

Typical shutdown pattern (either order works):

```go
pool.Close()
pool.Wait()
```

## Custom Logger

Replace the default `log.Default()` logger with any implementation of `Printf`/`Println`:

```go
pool.SetLogger(log.Default())       // stdlib
pool.SetLogger(zapLogger.Sugar())   // zap
```

## Lifecycle Hooks

The `hook` package ships the default dispatcher for the five lifecycle events. Register callbacks before submitting tasks, then install it with `SetHook`:

```go
import (
	"context"

	agilepool "github.com/Yiming1997/agilePool/v2"
	"github.com/Yiming1997/agilePool/v2/hook"
)

h := hook.NewHooks()
h.AddTaskSubmitted(func(ctx context.Context) { /* submitted */ })
h.AddTaskEnqueued(func(ctx context.Context)  { /* enqueued */ })
h.AddTaskRejected(func(ctx context.Context)  { /* refused before acceptance; optional event */ })
h.AddTaskStarted(func(ctx context.Context)   { /* started */ })
h.AddTaskCompleted(func(ctx context.Context, recovered any) {
	// recovered is nil on normal exit, otherwise the value passed to panic.
})
h.AddPoolClosed(func(p *agilepool.Pool) { /* closed */ })
pool.SetHook(h)
```

- Callbacks run in the goroutine that triggers the event: the submitting goroutine for `Submitted`/`Enqueued`/`Rejected`, a worker for `Started`/`Completed`, and the `Close` caller for `PoolClosed`.
- A panicking callback is recovered and logged; the remaining callbacks of that event still run.
- `Enqueued` fires exactly once per accepted task. On the overflow-buffer path it is dispatched after the buffer lock is released, so it may be observed after `Started` (or even `Completed`); ordering between lifecycle events is not guaranteed.
- The task itself is not passed to callbacks; carry per-task data through `ctx` via `SubmitCtx`.
- Register before the pool starts processing tasks: the hook set is read without synchronization on every dispatch. A custom implementation only needs the five methods of `agilepool.Hooks`.

## Prometheus metrics

The optional `metrics` package exposes seventeen pool statistics using Prometheus text
format 0.0.4. Task counters live in an opt-in `Collector` with no additional dependencies.
Register its callbacks alongside your own hooks before the first submission:

```go
import (
    "github.com/Yiming1997/agilePool/v2/hook"
    "github.com/Yiming1997/agilePool/v2/metrics"
)

collector := metrics.NewCollector(pool)
hooks := hook.NewHooks() // hook/dynamic.NewHooks() also works.
collector.Register(hooks)
// Add your own callbacks to the same dispatcher.
pool.SetHook(hooks) // Install once before submitting tasks.

mux := http.NewServeMux()
mux.Handle("/metrics", metrics.Handler(collector))
// Or write to any io.Writer:
// err := metrics.WriteText(w, collector)
```

Run `go run ./example/prometheus_example`, request
`http://127.0.0.1:8080/submit`, then inspect `http://127.0.0.1:8080/metrics`.
The example uses NONBLOCK and returns 503 for rejected tasks, 202 for accepted tasks.

| Metric (default name) | Type | Meaning |
| --- | --- | --- |
| `agilepool_workers_running` | gauge | Workers counted as running, including fetching tasks and warm workers parked on the wake channel; excludes workers in the idle container. |
| `agilepool_workers_target` | gauge | Workers the adaptive scaler wants this pool to have, clamped to the backlog and the worker capacity. |
| `agilepool_workers_demand` | gauge | Internal worker target before the capacity clamp; includes the running, saturation and queue-pressure floors. |
| `agilepool_workers_demand_littlelaw` | gauge | Unrounded per-pod `arrivalRate × serviceTime / targetUtilization`, with no running, saturation, queue/backlog or capacity floor. Zero until a service-time measurement exists. |
| `agilepool_workers_demand_instant` | gauge | Occupancy-based per-pod demand: `executingTasks / targetUtilization + queuedTasks × serviceTime / demandHorizon`. Built from live counters, so it keeps a resolution of one concurrent task instead of the arrival-rate quantization of the sampling window. |
| `agilepool_service_time_seconds` | gauge | Median duration of the recently finished tasks, in seconds. Zero until the pool has finished a task. |
| `agilepool_workers_saturated` | gauge | 1 when the scaler demand exceeds the worker capacity, 0 otherwise. |
| `agilepool_workers_idle` | gauge | Workers parked for reuse: the idle container plus warm workers on the wake channel. A warm worker is counted here and in `workers_running`. |
| `agilepool_workers_created_total` | counter | Lifetime worker struct allocations, not goroutine starts. |
| `agilepool_tasks_submitted_total` | counter | Accepted tasks observed since registration; each retrying task counts once. |
| `agilepool_tasks_completed_total` | counter | Observed tasks whose worker handling finished, including recovered panics and cancellation skips; not a success count. |
| `agilepool_tasks_rejected_total` | counter | Observed non-nil tasks refused before acceptance: closed pool, NONBLOCK saturation, or cancellation (including an already-cancelled `SubmitCtx`). |
| `agilepool_tasks_queued` | gauge | Handoff shards plus overflow buffer; excludes blocked submitters and batches already fetched by workers. |
| `agilepool_tasks_executing` | gauge | Tasks currently running inside a worker; excludes workers that are fetching a task and the warm workers parked on the wake channel. |
| `agilepool_task_queue_capacity` | gauge | Configured handoff capacity; excludes overflow capacity and extra slots from shard rounding. |
| `agilepool_worker_capacity` | gauge | Configured maximum running workers. |
| `agilepool_tasks_pending` | gauge | Unfinished tasks, including queued, executing, prefetched, and blocked submissions. |

Nil tasks are ignored. Cancellation after acceptance counts as completion, not
rejection. Counters belong to the collector, are independent of the scaler's
resettable statistics, and start at zero when a collector is created. Register
once before the first submission for full pool-lifetime totals; an unregistered
collector observes no task events. Do not share one collector across pools.
`Register` supports both bundled dispatchers; custom dispatchers can call the
collector's `OnTaskEnqueued`, `OnTaskCompleted`, and `OnTaskRejected` callbacks.
They must implement the optional `agilepool.RejectedHooks` for exact rejection totals.
The existing five-method `Hooks` interface remains compatible.

Completion callbacks run before `Wait` returns. Rejection callbacks run after
pending bookkeeping is balanced and before the submission method returns; join
submitters before checking final rejection totals. Values are independent snapshots:
a very fast worker can complete before
its submitter records acceptance, so cross-metric equalities are only meaningful
after submitters have returned and the pool has drained.

Collection reads the overflow-buffer length under its existing mutex; it does not
install or replace hooks, or alter scheduling. Queue occupancy is an approximate concurrent
snapshot, not the exact number of all tasks that have yet to start.

`metrics.WithNamespace("myapp")` adds a prefix, producing
`myapp_agilepool_workers_running`; `metrics.WithSubsystem("pool")` produces
`agilepool_pool_workers_running`. Both options can be combined. Empty values use
the default names. Prefixes must form ASCII metric identifiers (letters,
underscores, digits, with no leading digit). Invalid names or a nil collector/pool return an
error from `WriteText`, or HTTP 500 from `Handler`. Writer errors are returned.
The handler supports GET and HEAD; other methods receive 405 with `Allow: GET, HEAD`.

These are scrapeable application metrics. Exposing `/metrics` alone does not
configure autoscaling. For the Kubernetes Horizontal Pod Autoscaler, use the
`metrics-api` scaler of [KEDA](example/keda_example/README.md): it reads the
same endpoint from every ready pod and needs neither a Prometheus server nor a
metrics adapter. A CPU-based HPA needs neither of them either, but it cannot
see a pool that is waiting on IO.

Validation: `go test ./metrics` covers the text and HTTP contracts. With the
official `promtool` on PATH, `go test ./metrics -run TestPromtool -v` also parses
and lints the output (otherwise that optional check is skipped).
Use `go test ./metrics -run '^$' -bench BenchmarkWriteText -benchmem` to measure
collection while idle and under concurrent submissions.

Without collector callbacks, accepted-task and worker execution paths perform
no new metric increments. Rejection paths check for the optional rejection hook.
Enabling a collector adds callback dispatch and atomic counting even when metrics
are not scraped. See the [three-way throughput report](docs/benchmarks/prometheus-metrics-optin/README.md)
for upstream, collector-disabled, and collector-enabled measurements.

## Autoscaling with KEDA

### Two external demand signals

The pool publishes two external demand gauges, and they answer different questions.

**Default recommendation: scale on `agilepool_workers_demand_instant`.** It is
built from live counters, so it works at any request rate and reacts to bursts
immediately. Keep `agilepool_workers_demand_littlelaw` for dashboards and
backward compatibility.

| Gauge | Formula | Use it when |
| --- | --- | --- |
| `agilepool_workers_demand_instant` | `executingTasks / targetUtilization + queuedTasks × serviceTime / demandHorizon` | **Recommended.** Any request rate, especially pods serving fewer than ten requests per second, or when the arrival rate must not be quantized. |
| `agilepool_workers_demand_littlelaw` | `arrivalRate × serviceTime / targetUtilization` | The arrival rate is high enough to be measured accurately (roughly ten requests per second per pod and above), or you already consume this gauge. |

The Little's law gauge derives the arrival rate from task counts sampled once per
`statsSamplePeriod` (100 ms by default) and reduced to the median of the last
`statsWindowSize` windows. With that default the rate is quantized to ten
requests per second: a pod serving twelve requests per second reports ten, and
a pod serving four reports zero — no demand at all, so an autoscaler never
scales it out. The instant gauge does not estimate an arrival rate at all. It
reads the live number of running tasks and the live queue depth, so its
resolution is one concurrent task and it reacts to a burst as soon as the
submissions are queued.

The instant gauge is also the one to watch when the pool is saturated: the
Little's law gauge only sees the arrival rate the pool *accepts*, while the
queued term of the instant gauge grows with the backlog. Its cost is that it
is an instantaneous value, so pair it with the usual HPA/KEDA stabilization
windows.

`WithDemandHorizon(d)` sets the time the instant demand aims to spend clearing
the queued tasks; the default is one second. It is a policy parameter, not a
sampling window, and it does not affect the pool's own worker target.

The pool publishes its raw Little's law demand through
`GetScalerLittleLawDemand()` and the metrics endpoint. KEDA's built-in
`metrics-api` scaler reads it straight from the pod endpoints — no Prometheus
server and no metrics adapter involved.

> **Little's law sizing is the default.** The external value is
> `arrivalRate × serviceTime / targetUtilization`, unrounded and without the
> internal running-worker, saturation, queue/backlog or capacity floors. A
> backlog that exists only because the pool is undersized therefore cannot
> inflate it, and KEDA can divide it by a per-pod concurrency budget directly.
>
> The backlog heuristics stay available with `WithBacklogScaling()` for a pool
> that must drain a queue as fast as possible rather than run at a steady duty
> cycle. They affect the internal worker target; the raw external gauge remains
> the unrounded Little's law value.
>
> ```go
> pool := agilepool.NewPool(agilepool.NewConfig(
>     agilepool.WithWorkerNumCapacity(1000), // Little's law is the default
> ))
>
> // Opt back into the backlog heuristics:
> pool = agilepool.NewPool(agilepool.NewConfig(
>     agilepool.WithBacklogScaling(),
> ))
> ```

```yaml
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: my-service
spec:
  scaleTargetRef:
    name: my-service
  minReplicaCount: 1
  maxReplicaCount: 10
  triggers:
    - type: metrics-api
      metricType: AverageValue
      metadata:
        url: http://my-service.default.svc.cluster.local:8080/metrics
        format: prometheus
        valueLocation: agilepool_workers_demand_littlelaw
        aggregateFromKubeServiceEndpoints: "true"
        aggregationType: sum
        targetValue: "4"
```

For the recommended signal, point `valueLocation` at the occupancy-based gauge
instead — nothing else changes:

```yaml
        valueLocation: agilepool_workers_demand_instant
```

A ready-to-apply ScaledObject for it lives in
[example/keda_example/scaledobject-workers-instant.yaml](example/keda_example/scaledobject-workers-instant.yaml).

`targetValue` is the concurrency budget of one pod: how many workers a pod
should carry before another pod is added. With the raw gauge it is a policy
choice rather than a clamping workaround. `targetValue = POOL_WORKERS` sizes a
pod for the default 0.8 utilization target, because the headroom is already in
the gauge; a lower value deliberately adds burst headroom and buys more
replicas.

The legacy `workers_demand`/`workers_target` metrics still add the internal
running, saturation and queue-pressure floors, so they are not the right input
for an external per-pod budget. If admission is throttled by a bounded queue,
pair the raw gauge with a saturation or queue-depth trigger: the accepted
arrival rate alone can then undercount the offered load.

This targets short IO-bound tasks. While such a task waits, the pod burns
almost no CPU, so a CPU-based HPA never scales out even while the backlog
grows: measured on a kind cluster, two pods took the queue from 0 to 17309
tasks while sitting at 131m of a 2000m CPU limit. The pool's own signal
scales out and drains the backlog.

The full walkthrough, the pod-side requirements and the traps to avoid are
in [example/keda_example](example/keda_example/README.md).

## Benchmark

A comprehensive benchmark suite comparing agilePool against other popular Go goroutine pools is available at [agilePool-benchmark](https://github.com/Yiming1997/agilePool-benchmark).

## Acknowledgments

The adaptive scaler design draws inspiration from [Little's Law](https://en.wikipedia.org/wiki/Little%27s_law) — special thanks to [@knowledge404](https://github.com/a3141294854) for the insightful suggestion of applying queuing theory to worker pool auto-scaling.

## License

[MIT](LICENSE)

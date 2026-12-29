package agilepool

import (
	"time"

	"github.com/Yiming1997/agilePool/v2/internal/idle"
)

// IdleContainerType is an alias for the idle container selector defined in
// internal/idle. It is re-exported here so that library consumers can keep
// using agilepool.LinkedListType, agilepool.MinHeapType, etc.
type IdleContainerType = idle.IdleContainerType

// The idle container type constants are re-exported from internal/idle to
// preserve the public API of the package.
const (
	LinkedListType = idle.LinkedListType
	MinHeapType    = idle.MinHeapType
	SliceType      = idle.SliceType
	RingQueueType  = idle.RingQueueType
	TreapType      = idle.TreapType
)

// LockType defines the lock implementation for muIdle (idle worker container lock).
//
//	MutexLock  = sync.Mutex, suitable for longer or unpredictable hold times
//	SpinLock   = spin lock, suitable for very short hold times under high contention (recommended with RingQueue)
type LockType int8

// defaultDrainHorizon is the default time the scaler aims to spend clearing
// the current backlog. It is a little over one scaler tick, so a pool that
// measured a 1ms service time needs 40 000 * 1ms / 15ms = 2667 workers to
// finish 40 000 queued tasks, while a pool that measured a 10us service time
// needs only 27. It is only consulted in ScalingBacklog mode.
const defaultDrainHorizon = 15 * time.Millisecond

// defaultTargetUtilization keeps Little's law from sizing the pool for a 100%
// duty cycle. At exactly λW, any arrival or service-time variance creates a
// standing queue; 0.8 leaves 20% headroom for that variance.
const defaultTargetUtilization = 0.8

// defaultDemandHorizon is the default time the occupancy-based external demand
// aims to spend clearing the tasks that are currently queued. The demand is
//
//	executingTasks / targetUtilization + queuedTasks * serviceTime / demandHorizon
//
// The second term is the number of workers that can finish the queued work
// within the horizon. A horizon of one second is a policy choice, not a
// sampling window: the estimate does not depend on statsSamplePeriod, so it
// keeps its resolution at low arrival rates.
const defaultDemandHorizon = time.Second

// Supported lock implementations for the idle-worker container.
const (
	MutexLock LockType = iota // sync.Mutex (default, compatible with existing behavior)
	SpinLock                  // spin lock (CAS + exponential backoff, no kernel involvement)
)

// Config holds the tunable parameters of a Pool. Build one with NewConfig and
// the With* options; the zero value is not intended for direct use.
type Config struct {
	cleanPeriod        time.Duration
	warmIdleWorkers    int
	warmIdleTimeout    time.Duration
	taskQueueSize      int64 // total capacity of the internal handoff queues
	taskQueueShards    int   // number of handoff-queue shards; 0 = auto
	workerNumCapacity  int64
	workMode           WorkMode
	idleContainerType  IdleContainerType
	lockType           LockType      // muIdle lock type: MutexLock or SpinLock
	statsSamplePeriod  time.Duration // sampling interval for rate stats (e.g. 100ms)
	statsWindowSize    int           // number of windows for median calculation
	scalerPeriod       time.Duration // scaler tick interval (e.g. 10ms)
	backlogDecayFactor float64       // queue backlog weight in scaler target (0-1)
	// submitDrivenGrowth lets a submission start a worker as soon as the
	// outstanding backlog exceeds the workforce, instead of waiting for the
	// scaler's next period. See WithSubmitDrivenGrowth.
	submitDrivenGrowth bool
	// burstSpawnLimit is how many workers the submit path may start before the
	// scaler takes over. The allowance is refilled whenever the pool goes idle,
	// so a cold start fans out at once while a long steady run stays
	// scaler-driven. See WithBurstSpawnLimit.
	burstSpawnLimit int
	// zeroConsumeScaleInterval and maxZeroConsumeScaleStep tune the fallback the
	// scaler uses when queued work exists but consumption is observed as zero,
	// for example right after an idle period (see Pool.scaleIfNeeded).
	zeroConsumeScaleInterval time.Duration
	maxZeroConsumeScaleStep  int64
	// backpressureOnly is the default: a submission that finds the handoff
	// queue full waits for room instead of spilling into the overflow buffer.
	// WithOverflowBuffer clears it. See WithOverflowBuffer for the trade-off.
	backpressureOnly bool
	// scalingMode selects the formula the scaler uses to size the pool.
	scalingMode ScalingMode
	// targetUtilization is the duty cycle Little's law sizes the pool for. It
	// applies to ScalingLittleLaw and to the raw external Little's law gauge,
	// which is computed regardless of the internal scaling mode. See
	// WithTargetUtilization.
	targetUtilization float64
	// drainHorizon is the time the scaler aims to spend clearing the current
	// backlog. The backlog-driven ramp-up target is
	// ceil(queuedTasks * serviceTime / drainHorizon): the number of workers
	// that can finish the queued work within the horizon. It only applies to
	// ScalingBacklog. See WithDrainHorizon.
	drainHorizon time.Duration
	// demandHorizon is the time the occupancy-based external demand aims to
	// spend clearing the queued tasks. It only affects the published
	// instant-demand gauge, never the pool's own worker target. See
	// WithDemandHorizon.
	demandHorizon time.Duration
	panicHandler  PanicHandler // custom task-panic handler (nil keeps default logging)
}

// ConfigOption mutates a Config while NewConfig is building it.
type ConfigOption func(*Config)

// PanicHandler is invoked when a task panics while running inside a worker.
// Setting one with WithPanicHandler replaces the pool's default behaviour of
// logging the recovered value and stack trace, letting callers route panics
// to their own error reporting.
//
//   - task:      the task whose execution panicked
//   - recovered: the value passed to panic
//   - stack:     formatted call stack captured at the recovery point
//
// A nil handler keeps the default logging behaviour. A handler that panics is
// itself recovered and logged, so it can never crash the worker goroutine or
// skip task-completion bookkeeping; see Pool.handlePanic.
type PanicHandler func(task Task, recovered any, stack []byte)

// NewConfig returns a Config populated with defaults and applies opts in order.
func NewConfig(opts ...ConfigOption) *Config {
	config := &Config{
		cleanPeriod:        defaultCleanPeriod,
		warmIdleWorkers:    defaultWarmIdleWorkers,
		warmIdleTimeout:    defaultWarmIdleTimeout,
		taskQueueSize:      defaultTaskQueueSize,
		workerNumCapacity:  defaultMaxWorkerNumCapacity,
		workMode:           defaultWorkMode,
		idleContainerType:  defaultIdleContainerType,
		lockType:           MutexLock, // default to sync.Mutex, compatible with existing behavior
		statsSamplePeriod:  defaultStatsSamplePeriod,
		statsWindowSize:    defaultStatsWindowSize,
		scalerPeriod:       defaultScalerPeriod,
		backlogDecayFactor: defaultBacklogDecayFactor,

		backpressureOnly:         true,
		submitDrivenGrowth:       true,
		burstSpawnLimit:          defaultBurstSpawnLimit,
		zeroConsumeScaleInterval: defaultZeroConsumeScaleInterval,
		maxZeroConsumeScaleStep:  defaultMaxZeroConsumeScaleStep,
		scalingMode:              ScalingLittleLaw,
		targetUtilization:        defaultTargetUtilization,
		drainHorizon:             defaultDrainHorizon,
		demandHorizon:            defaultDemandHorizon,
	}
	for _, opt := range opts {
		opt(config)
	}
	return config
}

// WithCleanPeriod sets how often the idle-worker cleaner runs. Non-positive
// values are ignored.
func WithCleanPeriod(duration time.Duration) ConfigOption {
	return func(c *Config) {
		if duration > 0 {
			c.cleanPeriod = duration
		}
	}
}

// defaultWarmIdleWorkers is the number of workers kept alive on a shared wake
// channel when the handoff queues go empty. Workers beyond this allowance keep
// the historical exit-and-recycle behavior, so a 30k pool does not retain 30k
// parked goroutines unless the caller asks for it.
const defaultWarmIdleWorkers = 256

// defaultWarmIdleTimeout bounds how long a warm worker stays parked without
// work. The old behavior kept it until Close; one second keeps the latency win
// for bursty traffic while allowing an idle pod to release its goroutines.
const defaultWarmIdleTimeout = time.Second

// WithWarmIdleTimeout sets how long a warm worker waits for a new task before
// exiting. Non-positive values are ignored.
func WithWarmIdleTimeout(d time.Duration) ConfigOption {
	return func(c *Config) {
		if d > 0 {
			c.warmIdleTimeout = d
		}
	}
}

// WithWarmIdleWorkers keeps up to n goroutines parked on the pool's wake
// channel instead of returning them to the idle object container. A parked
// worker costs one goroutine stack (a few KiB), but it avoids the goroutine
// start on the next task and removes the submit-to-start gap that a busy pool
// sees when the queue goes empty between requests. Non-positive values disable
// warm parking and restore the historical behavior.
func WithWarmIdleWorkers(n int) ConfigOption {
	return func(c *Config) {
		c.warmIdleWorkers = n
	}
}

// WithTaskQueueSize sets the total capacity of the internal handoff queues
// (default 20000). The capacity is split across the shards chosen by
// WithTaskQueueShards as ceil(size / shards) per shard, so the effective total
// is never below size and can be slightly above it.
//
// What happens to a task that finds every shard full depends on the
// backpressure rules: by default the submitter waits for room, with
// WithOverflowBuffer the task is stored in the dynamic chunked buffer instead,
// and WithBlockMode(NONBLOCK) rejects it.
func WithTaskQueueSize(size int64) ConfigOption {
	return func(c *Config) {
		if size > 0 {
			c.taskQueueSize = size
		}
	}
}

// WithTaskQueueShards sets how many shards the internal handoff queue is split
// into. Sharding spreads channel-lock contention across multiple channel locks,
// which matters when the pool runs a very large number of workers that would
// otherwise serialise on a single channel. The value is rounded up to a power
// of two and each shard gets at least one slot. n <= 0 selects a default: a
// single shard for small queues and GOMAXPROCS (capped) for large ones.
func WithTaskQueueShards(n int) ConfigOption {
	return func(c *Config) {
		c.taskQueueShards = n
	}
}

// WithWorkerNumCapacity caps the maximum number of concurrent workers.
// Non-positive values are ignored, leaving the default unbounded capacity.
func WithWorkerNumCapacity(capacity int64) ConfigOption {
	return func(c *Config) {
		if capacity > 0 {
			c.workerNumCapacity = capacity
		}
	}
}

// WithBlockMode selects the submission policy when the pool is saturated:
// BLOCK waits for capacity, NONBLOCK rejects tasks that cannot be accepted
// immediately.
func WithBlockMode(workMode WorkMode) ConfigOption {
	return func(c *Config) {
		c.workMode = workMode
	}
}

// WithIdleContainerType selects the idle-worker container implementation:
// LinkedListType, MinHeapType, SliceType, RingQueueType or TreapType.
func WithIdleContainerType(containerType IdleContainerType) ConfigOption {
	return func(c *Config) {
		c.idleContainerType = containerType
	}
}

// WithStatsSamplePeriod sets the interval at which submit, consume and exit
// rates are sampled for adaptive scaling. Non-positive values are ignored.
func WithStatsSamplePeriod(d time.Duration) ConfigOption {
	return func(c *Config) {
		if d > 0 {
			c.statsSamplePeriod = d
		}
	}
}

// WithStatsWindowSize sets how many recent rate samples the scaler keeps in
// its median windows (default 10). It also sizes the service-time ring, so a
// larger window keeps a longer service-time history. Non-positive values are
// ignored.
func WithStatsWindowSize(n int) ConfigOption {
	return func(c *Config) {
		if n > 0 {
			c.statsWindowSize = n
		}
	}
}

// WithScalerPeriod sets how often the scaler adjusts the worker count.
// Non-positive values are ignored.
func WithScalerPeriod(d time.Duration) ConfigOption {
	return func(c *Config) {
		if d > 0 {
			c.scalerPeriod = d
		}
	}
}

// WithLockType sets the lock type for muIdle.
//
//	MutexLock — sync.Mutex (default), better performance for long hold times (avoids CPU spinning)
//	SpinLock  — spin lock, higher throughput for very short hold times under high contention (eliminates kernel switching overhead)
//
// If not called, defaults to MutexLock.
func WithLockType(lockType LockType) ConfigOption {
	return func(c *Config) {
		c.lockType = lockType
	}
}

// WithBacklogDecayFactor weights the queued backlog in the scaler's target
// worker count: waiting tasks are treated as extra arrivals, multiplied by a
// decay factor that rises from this value towards 1 as the backlog deepens.
// Valid values are in [0, 1]; anything else is ignored.
//
// This option only affects ScalingBacklog.
func WithBacklogDecayFactor(factor float64) ConfigOption {
	return func(c *Config) {
		if factor >= 0 && factor <= 1 {
			c.backlogDecayFactor = factor
		}
	}
}

// defaultBurstSpawnLimit is how many workers a cold start may start on the
// submit path before the scaler takes over. 256 covers the fan-out of a typical
// burst (a few hundred concurrent handlers) without turning the submit path into
// a second scaler.
const defaultBurstSpawnLimit = 256

// WithBurstSpawnLimit sets how many workers a submission may start before the
// scaler takes over (default 256). The allowance is refilled whenever the pool
// goes idle, so every cold start fans out immediately, while a pool that stays
// busy grows through the scaler only. Non-positive values disable the submit
// path entirely, which is what WithSubmitDrivenGrowth(false) does as well.
func WithBurstSpawnLimit(n int) ConfigOption {
	return func(c *Config) {
		c.burstSpawnLimit = n
	}
}

// WithSubmitDrivenGrowth controls whether a submission may start a worker
// immediately when the outstanding backlog exceeds the workforce (default true).
//
// With it enabled a burst fans out at once: 256 tasks that block for 10 ms all
// start in ~0.13 ms, instead of the pool growing one scaler period at a time.
// Disable it to keep the worker count strictly scaler-driven; the scaler unit
// tests do that so the scaler is their only subject.
func WithSubmitDrivenGrowth(enabled bool) ConfigOption {
	return func(c *Config) {
		c.submitDrivenGrowth = enabled
	}
}

// WithZeroConsumeScaleInterval sets the minimum interval between two growth
// steps of the zero-consume fallback. The fallback applies when the consume
// median over the statistics window is zero while tasks are queued — typically
// a burst of long-running tasks submitted after an idle period — and grows the
// pool by one bounded step per interval instead of staying at a single worker.
// Non-positive values are ignored.
func WithZeroConsumeScaleInterval(d time.Duration) ConfigOption {
	return func(c *Config) {
		if d > 0 {
			c.zeroConsumeScaleInterval = d
		}
	}
}

// WithMaxZeroConsumeScaleStep caps how many workers a single zero-consume growth
// step may add, bounding the ramp-up of the fallback described in
// WithZeroConsumeScaleInterval. Non-positive values are ignored.
func WithMaxZeroConsumeScaleStep(n int64) ConfigOption {
	return func(c *Config) {
		if n > 0 {
			c.maxZeroConsumeScaleStep = n
		}
	}
}

// WithPanicHandler installs a custom handler invoked when a task panics inside
// a worker, replacing the default logger-based reporting. Pass nil to keep the
// default behaviour.
func WithPanicHandler(handler PanicHandler) ConfigOption {
	return func(c *Config) {
		c.panicHandler = handler
	}
}

// WithDrainHorizon sets the time the scaler aims to spend clearing the
// current backlog. The backlog-driven ramp-up target is
//
//	target = ceil(queuedTasks * serviceTime / drainHorizon)
//
// which is the number of workers that can finish the queued work within the
// horizon. A short horizon makes the pool ramp up harder and drain bursts
// faster at the cost of more workers; a long horizon keeps the pool leaner and
// lets more work wait in the queue.
//
// The target only applies once the pool has measured how long a task takes.
// Before that the scaler falls back to the rate-based target.
//
// This option only affects ScalingBacklog; WithLittleLawScaling (the default)
// sizes the pool from the arrival rate instead.
//
// Non-positive values are ignored.
func WithDrainHorizon(d time.Duration) ConfigOption {
	return func(c *Config) {
		if d > 0 {
			c.drainHorizon = d
		}
	}
}

// WithDemandHorizon sets the time the occupancy-based external demand aims to
// spend clearing the tasks that are currently queued. The published
// instant-demand gauge is
//
//	executingTasks / targetUtilization + queuedTasks * serviceTime / demandHorizon
//
// The first term is the concurrency the pool needs to keep serving the work it
// is running right now without exceeding the target utilization; the second
// term is the number of workers that can finish the queued work within the
// horizon. A short horizon raises the demand faster when work piles up, a long
// horizon lets more work wait in the queue.
//
// The horizon is a policy parameter, not a sampling window: unlike the
// Little's law gauge, which is derived from per-window task counts, this
// estimate does not depend on statsSamplePeriod and therefore keeps its
// resolution at low arrival rates.
//
// The option only affects the published demand; it never changes the pool's
// own worker target.
//
// Non-positive values are ignored.
func WithDemandHorizon(d time.Duration) ConfigOption {
	return func(c *Config) {
		if d > 0 {
			c.demandHorizon = d
		}
	}
}

// WithOverflowBuffer routes submissions that find the handoff queue full into
// the shared overflow buffer instead of waiting for room.
//
// The buffer lets a submitter run ahead of the workers up to maxChunkLen tasks,
// so Submit returns without blocking even when the pool is saturated. That extra
// absorption is not free: every submission past the queue capacity then pays a
// buffer lock, a push and a handoff attempt that cannot succeed, and the task
// waits behind everything already buffered. Measured on a 30k-worker pool with
// 500k tasks of 50 ms it cost about 20% of the throughput ceiling, and 82% on a
// mixed 1 ms/5 ms/20 ms/100 ms workload, because work was accepted that the pool
// could not start promptly.
//
// The default is strict backpressure: a full queue makes the submitter wait for
// room (an honest signal that the pool is saturated), which keeps the queue
// delay bounded by the queue capacity. Enable this option only when the
// producer must not block and rejecting the task is worse than queueing it
// behind a deep buffer; WithBlockMode(NONBLOCK) rejects instead of queueing and
// is usually the better choice for a latency-sensitive producer.
func WithOverflowBuffer() ConfigOption {
	return func(c *Config) {
		c.backpressureOnly = false
	}
}

// ScalingMode selects the formula the adaptive scaler uses to size the pool.
type ScalingMode int

const (
	// ScalingLittleLaw is the default: the raw formula is
	// arrivalRate × serviceTime / targetUtilization. That formula contains no
	// queue depth and no worker count, so a backlog that exists only because the
	// pool is undersized cannot inflate it. It is also the fastest mode measured on
	// throughput-bound workloads (30k workers with 5 ms tasks: +5.7%; real pread
	// IO: +9.8%) and the mode behind the raw external demand gauge.
	ScalingLittleLaw ScalingMode = iota
	// ScalingBacklog derives the target from the observed submit and consume
	// rates, the outstanding backlog and the drain horizon. It reacts quickly to
	// bursts, but the target grows with the queue depth, which is itself a
	// function of how few workers are running, so using it directly as an
	// external per-pod signal over-provisions. Select it with WithBacklogScaling.
	ScalingBacklog
)

// WithLittleLawScaling selects Little's law sizing, which is the default:
//
//	target = ceil(arrivalRate * serviceTime / targetUtilization)
//
// The raw formula contains no queue depth and no worker count, so a backlog
// that exists only because the pool is undersized cannot inflate it; the
// internal target still adds the running, saturation and queue-pressure floors.
//
// The difference matters for the internal worker target. The backlog heuristics
// answer "how many workers would clear this queue within drainHorizon", so a
// single saturated pod's internal target becomes proportional to its own queue
// and over-provisions if used as an external per-pod signal (measured: 16 pods
// for a load Little's law sizes at 3). The Little's law target reports the
// workers the current arrival rate actually occupies, so its internal target
// stays consistent with the raw external gauge, GetScalerLittleLawDemand.
//
// The trade-off is burst behaviour: without the drain target the pool grows to
// the arrival rate rather than to "clear the queue within drainHorizon", so a
// sudden burst is absorbed more slowly. Use WithBacklogScaling when draining a
// queue as fast as possible matters more than a stable replica count.
//
// On a default configuration the option changes nothing. It remains so existing
// code keeps compiling and so a pool that switched to the backlog heuristics
// elsewhere can switch back explicitly. See WithTargetUtilization for the
// headroom term.
func WithLittleLawScaling() ConfigOption {
	return func(c *Config) {
		c.scalingMode = ScalingLittleLaw
	}
}

// WithBacklogScaling selects the backlog heuristics instead of Little's law.
//
// Use it when the pool should drain a queue as fast as it can rather than run at
// a steady duty cycle: the internal target then follows the drain horizon and
// the outstanding backlog, which reacts sooner to a burst but also grows with
// the queue. The raw external gauge is unaffected.
func WithBacklogScaling() ConfigOption {
	return func(c *Config) {
		c.scalingMode = ScalingBacklog
	}
}

// WithTargetUtilization sets the duty cycle Little's law targets, in (0, 1].
// The raw Little's law result λW is the concurrency at 100% utilization, where
// any variance produces a standing queue. A value of 0.8 asks for λW/0.8
// workers, leaving 20% headroom. Non-positive or >1 values are ignored.
//
// This option affects ScalingLittleLaw and the raw external Little's law
// demand gauge, which is computed regardless of the internal scaling mode.
func WithTargetUtilization(utilization float64) ConfigOption {
	return func(c *Config) {
		if utilization > 0 && utilization <= 1 {
			c.targetUtilization = utilization
		}
	}
}

package agilepool

import (
	"context"
	"log"
	"math"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Yiming1997/agilePool/v2/internal/idle"
)

const (
	defaultCleanPeriod          = 500 * time.Millisecond
	defaultTaskQueueSize        = 20000
	defaultMaxWorkerNumCapacity = math.MaxInt64
	defaultWorkMode             = BLOCK
	defaultIdleContainerType    = LinkedListType
	defaultStatsSamplePeriod    = 100 * time.Millisecond
	defaultStatsWindowSize      = 10
	defaultScalerPeriod         = 10 * time.Millisecond
	defaultBacklogDecayFactor   = 0.3

	// defaultZeroConsumeScaleInterval rate-limits the zero-consume growth
	// fallback in scaleIfNeeded unless Config overrides it.
	defaultZeroConsumeScaleInterval = 100 * time.Millisecond

	// defaultMaxZeroConsumeScaleStep caps how many workers one zero-consume
	// growth step may add, so a deep backlog ramps up instead of spawning in
	// one burst.
	defaultMaxZeroConsumeScaleStep = int64(64)

	// taskChunkSize is the number of Task slots per chunk in the linked-list
	// buffer. Small, fixed-size chunks avoid the ~2× memory overhead of a
	// single dynamically-growing slice and reduce GC pressure.
	taskChunkSize = 4096

	// maxChunkLen caps the total number of tasks in the chunked buffer.
	// When reached, submitters block on the handoff channel instead of
	// growing the buffer further, bounding peak memory.
	maxChunkLen = 100_000

	// minShardableQueueSize is the smallest handoff capacity that is split
	// into multiple shards. Smaller queues stay single-channel so the exact
	// backpressure behaviour of tiny configurations is preserved.
	minShardableQueueSize = 1024

	// maxAutoShards caps the shard count chosen automatically from GOMAXPROCS.
	maxAutoShards = 32
)

// WorkMode controls how submission behaves when the pool cannot accept a task
// immediately.
type WorkMode int8

const (
	// BLOCK makes the submitter wait until the task is accepted or the pool
	// closes.
	BLOCK WorkMode = iota
	// NONBLOCK rejects the task immediately when it cannot be accepted; use
	// TrySubmit to observe the rejection.
	NONBLOCK
)

// Logger defines the logging interface used by the pool.
// Both the standard library's *log.Logger and structured loggers
// (e.g. zap.SugaredLogger) satisfy this interface.
type Logger interface {
	Printf(format string, v ...interface{})
	Println(v ...interface{})
}

// defaultPool holds the most recently created Pool instance.
// It allows users to retrieve the pool object conveniently without
// keeping a reference themselves.
var defaultPool atomic.Pointer[Pool]

// GetDefaultPool returns the most recently created Pool, or nil if
// no pool has been created yet or the pool has been closed.
func GetDefaultPool() *Pool {
	p := defaultPool.Load()
	if p != nil && atomic.LoadInt32(&p.closed) == 1 {
		return nil
	}
	return p
}

// Pool is a goroutine pool with adaptive worker scaling, bounded concurrency,
// idle-worker reuse and an overflow task buffer. Create one with NewPool and
// release its resources with Close; call Wait for graceful shutdown.
type Pool struct {
	taskQueues []chan Task // sharded handoff queues; len is a power of two
	shardMask  uint64      // len(taskQueues)-1, enables mask-based shard selection
	// submitGrowth caches config.submitDrivenGrowth next to the fields the
	// submit path already reads. The config pointer chase cost 3.9% of the
	// 30k-worker throughput even when the option was off, because it touched a
	// cold cache line on every submission.
	submitGrowth bool
	// spawnBudget is what is left of config.burstSpawnLimit: the submit path may
	// start that many workers before the scaler takes over. It is refilled
	// whenever the pool goes idle, so a cold start fans out and a long steady run
	// stays scaler-driven.
	spawnBudget       int64
	sendSeq           uint64 // atomic round-robin cursor picking the target shard
	workerSeq         uint64 // atomic cursor assigning distinct scan start shards
	taskQueueSize     int    // configured total handoff capacity (GetTaskQueueCapacity)
	closePoolCn       chan struct{}
	capacity          int64 // The maximum number of workers in the pool.
	runningWorkersNum int64
	closed            int32       // 1 once Close has been called, otherwise 0
	muIdle            sync.Locker // idle container lock: sync.Mutex for MutexLock, spin lock for SpinLock
	workerPool        sync.Pool   // Worker object pool
	idleWorks         idle.IdleContainer[*worker]
	warmIdle          int64
	warmCh            chan struct{}
	config            *Config
	lock              *sync.Mutex

	// drainMu guards drainCh, the completion signal used by Wait. It is only
	// taken by Wait and by done on the 1→0 transition, so the per-task hot
	// path remains a single atomic operation. Wait creates the channel when it
	// observes a non-zero pendingTasks under drainMu, and the next done that
	// reaches zero closes it. A channel generation is used instead of a sync.WaitGroup
	// because it cannot panic when a rejected submission races with Wait:
	// there is no internal zero-waiter state for Add to violate.
	drainMu sync.Mutex
	drainCh chan struct{} // non-nil while a Wait caller is blocked on a pending drain; guarded by drainMu
	// logger is read by every goroutine that reports a panic (workers, the
	// submitting goroutine, Close), so it is stored atomically: SetLogger may
	// be called while the pool is running.
	logger atomic.Pointer[Logger]
	// workerCreateCount counts the total allocations from sync.Pool.New
	// over the pool lifetime. For the number of currently active workers,
	// use GetRunningWorkersNum().
	workerCreateCount int64
	// taskBuf stores tasks in a chunked linked-list buffer when the handoff
	// shards are full. It is only written when WithOverflowBuffer is enabled;
	// with the default strict backpressure a submitter waits for room instead.
	taskBuf *chunkedTaskBuffer

	// pendingTasks counts submitted tasks that have not completed yet: queued,
	// executing inside a worker, or still being handed off by a submitter.
	// Unlike buf+channel occupancy it includes submitters blocked on
	// p.taskQueue <- task, giving the scaler full visibility into demand
	// regardless of buffer saturation. It is therefore NOT the queue depth:
	// use queuedTasks for the tasks that still need a worker.
	pendingTasks int64

	// ---- rate statistics for adaptive scaling ----
	submitCount  int64 // atomic, tasks submitted per window
	consumeCount int64 // atomic, tasks picked up by a worker per window
	exitCount    int64 // atomic, goroutines exited per window

	// lastSampleConsume is the consumeCount value at the last statistics
	// sample. Only the stats sampler touches it.
	lastSampleConsume int64

	statMu       sync.Mutex
	submitWindow *medianWindow // submit count per window
	consumeWin   *medianWindow // consume count per window
	exitWindow   *medianWindow // exit count per window
	// runningWindow keeps the running worker count sampled once per stats
	// window. The scaler reads its mean instead of the instantaneous count so
	// that scaling up does not immediately raise the pool's own target.
	runningWindow *int64Window

	// ---- service time measurement ----
	//
	// serviceDurations is a lock-free ring holding the durations of the most
	// recent finished tasks, in nanoseconds. A worker writes one sample when
	// a task returns; the scaler reads the ring and takes the median.
	//
	// The previous estimate derived the service time from the tick aggregates
	// (elapsed x running / done), which only equals the task duration while
	// every worker stays busy for the whole tick. A pool with spare workers
	// reported the tick period instead, and the backlog-driven target then
	// sized the pool from that inflated number.
	serviceDurations []int64
	// serviceIdx is the atomic write cursor into serviceDurations.
	serviceIdx uint64
	// serviceSampleAt is the unix-nanosecond timestamp of the newest sample.
	serviceSampleAt int64
	// serviceTimeMaxAge is how long a sample stays valid. A sample older than
	// the statistics window describes a load the pool is no longer serving.
	serviceTimeMaxAge time.Duration
	// serviceScratch is the scaler-side scratch buffer for reading the ring;
	// it is guarded by statMu.
	serviceScratch []int64

	// lastZeroConsumeScale is the timestamp of the last growth step taken by
	// the zero-consume fallback in scaleIfNeeded; accessed only by the scaler
	// goroutine.
	lastZeroConsumeScale time.Time

	// scalerTarget is the worker count the scaler last decided the pool
	// should have. The scaler computes it from the submit/consume medians and
	// the measured service time, clamps it to the outstanding backlog and to
	// the worker capacity, and then spawns the difference. It is the pool's
	// internal worker-sizing decision; external autoscaling should consume
	// scalerLittleLawDemand.
	//
	// It is written only by the scaler goroutine and read by anyone, so it is
	// accessed atomically. A value of 0 means the scaler has not observed any
	// work yet, or the pool is idle.
	scalerTarget atomic.Int64

	// scalerDemand is the pool's internal worker target before the worker
	// capacity clamp. It still includes the running-worker, saturation and
	// queue-pressure floors and the integer rounding; it is published for
	// compatibility and observability of that internal decision. For external
	// autoscaling use scalerLittleLawDemand.
	//
	// Like scalerTarget, it is written only by the scaler goroutine and read
	// atomically.
	scalerDemand atomic.Int64
	// scalerLittleLawDemand is the unrounded, per-pod Little's law demand:
	// arrivalRate * serviceTime / targetUtilization. Unlike scalerDemand it
	// contains no running-worker, saturation, queue/backlog or capacity floor,
	// and it is stored as float64 bits so external autoscalers receive the
	// value before integer rounding. A zero value means there is no service
	// time measurement yet.
	scalerLittleLawDemand atomic.Uint64
	// demandInstant is the occupancy-based external demand:
	//
	//	executingTasks / targetUtilization + queuedTasks * serviceTime / demandHorizon
	//
	// The first term is the concurrency the pool needs to keep serving the work
	// it is running right now without exceeding the target utilization; the
	// second term is the number of workers that can finish the queued work
	// within the demand horizon.
	//
	// Unlike scalerLittleLawDemand it is not derived from per-window task
	// counts, so it does not inherit the arrival-rate quantization of a short
	// sampling window: its resolution is one concurrent task. It is stored as
	// float64 bits so external autoscalers receive the value before rounding.
	demandInstant atomic.Uint64
	// serviceTimeNanos is the service time the scaler measured on its last
	// tick, in nanoseconds. It is zero until the pool has finished a task.
	serviceTimeNanos atomic.Int64
	// blockedSubmitters counts the submitters currently waiting for room in the
	// handoff queue. It is the only signal that the pool is saturated when the
	// queue is too short to hold a backlog.
	blockedSubmitters atomic.Int64

	hooks        Hooks        // lifecycle callbacks registered via SetHook
	panicHandler PanicHandler // custom task-panic handler (nil keeps default logging)
}

// NewPool creates a pool from c and starts its background cleaner, sampler and
// scaler goroutines. A nil Config uses the NewConfig defaults.
func NewPool(c *Config) *Pool {
	if c == nil {
		c = NewConfig()
	}
	p := &Pool{
		closePoolCn:  make(chan struct{}),
		config:       c,
		lock:         &sync.Mutex{},
		muIdle:       &sync.Mutex{}, // default value, overridden below based on config
		capacity:     c.workerNumCapacity,
		taskBuf:      newChunkedTaskBuffer(),
		panicHandler: c.panicHandler,
		submitGrowth: c.submitDrivenGrowth,
		spawnBudget:  int64(c.burstSpawnLimit),
	}
	defaultLogger := Logger(log.Default())
	p.logger.Store(&defaultLogger)

	// Shard the handoff queue so a very large worker count does not serialise
	// on a single channel lock. Each shard gets at least one slot and the
	// total capacity stays >= the configured value.
	shardCount := resolveTaskQueueShards(c)
	perShardCap := (int(c.taskQueueSize) + shardCount - 1) / shardCount
	if perShardCap < 1 {
		perShardCap = 1
	}
	p.taskQueues = make([]chan Task, shardCount)
	for i := range p.taskQueues {
		p.taskQueues[i] = make(chan Task, perShardCap)
	}
	p.shardMask = uint64(shardCount - 1)
	p.taskQueueSize = int(c.taskQueueSize)

	// Select muIdle lock implementation based on config: SpinLock or MutexLock (sync.Mutex)
	if c.lockType == SpinLock {
		p.muIdle = newSpinLock()
	}

	switch c.idleContainerType {
	case idle.MinHeapType:
		p.idleWorks = idle.NewMinHeap[*worker]()
	case idle.SliceType:
		p.idleWorks = idle.NewSlice[*worker]()
	case idle.RingQueueType:
		p.idleWorks = idle.NewRingQueue[*worker]()
	case idle.TreapType:
		p.idleWorks = idle.NewTreap[*worker]()
	default:
		p.idleWorks = idle.NewLinkedList[*worker]()
	}

	atomic.StoreInt64(&p.workerCreateCount, 0)
	if c.warmIdleWorkers > 0 {
		p.warmCh = make(chan struct{}, c.warmIdleWorkers)
	}

	p.submitWindow = newMedianWindow(c.statsWindowSize)
	p.consumeWin = newMedianWindow(c.statsWindowSize)
	p.exitWindow = newMedianWindow(c.statsWindowSize)
	p.runningWindow = newInt64Window(c.statsWindowSize)
	p.serviceDurations = make([]int64, c.statsWindowSize)
	p.serviceTimeMaxAge = time.Duration(c.statsWindowSize) * c.statsSamplePeriod

	p.workerPool.New = func() interface{} {
		atomic.AddInt64(&p.workerCreateCount, 1)
		w := &worker{
			pool: p,
		}
		return w
	}

	go p.expiredWorkerCleaner()
	go p.statsSampler()
	go p.scaler()
	defaultPool.Store(p)
	return p
}

// resolveTaskQueueShards returns the number of handoff-queue shards to use.
// The result is always a power of two so the round-robin cursor can be masked
// cheaply. An explicit Config value wins; otherwise small queues stay
// single-channel and large queues scale with GOMAXPROCS (capped).
func resolveTaskQueueShards(c *Config) int {
	want := c.taskQueueShards
	if want <= 0 {
		if c.taskQueueSize < minShardableQueueSize {
			return 1
		}
		want = runtime.GOMAXPROCS(0)
		if want > maxAutoShards {
			want = maxAutoShards
		}
	}
	if want < 1 {
		want = 1
	}
	shards := 1
	for shards < want {
		shards <<= 1
	}
	// Each shard needs at least one slot; never exceed the configured capacity.
	for int64(shards) > c.taskQueueSize && shards > 1 {
		shards >>= 1
	}
	return shards
}

// SetLogger replaces the default standard-library logger.
// Pass the same logger instance used elsewhere in your application
// (e.g. zap.SugaredLogger) so pool output appears in the same log stream.
//
// It is safe to call SetLogger while the pool is running tasks: the logger is
// read atomically by every logging path (task panics, hook panics and panic
// handlers). Passing nil restores the standard-library logger.
func (p *Pool) SetLogger(l Logger) {
	p.logger.Store(&l)
}

// getLogger returns the currently configured logger, falling back to the
// standard-library logger when none is installed (including after
// SetLogger(nil)).
func (p *Pool) getLogger() Logger {
	if lp := p.logger.Load(); lp != nil && *lp != nil {
		return *lp
	}
	return log.Default()
}

// Submit enqueues task for asynchronous execution. A nil task is ignored.
//
// With the default strict backpressure a saturated pool makes the caller wait
// for room in the handoff queue; WithBlockMode(NONBLOCK) rejects the task
// instead. Submit reports neither outcome: use TrySubmit to observe a rejection,
// or the optional RejectedHooks extension to count them. After Close every
// submission is dropped.
func (p *Pool) Submit(task Task) {
	if isNilTask(task) {
		return
	}

	_ = p.submit(context.Background(), task, true)
}

// TrySubmit submits a task and reports whether the pool accepted it.
// It never waits: a task that cannot be queued immediately is rejected, in
// every work mode. Use Submit or SubmitCtx when the caller can wait.
func (p *Pool) TrySubmit(task Task) bool {
	if isNilTask(task) {
		return false
	}
	return p.submit(context.Background(), task, false)
}

// SubmitCtx enqueues task together with ctx. A task whose ctx is already done
// is dropped, and a caller waiting on a saturated pool stops waiting when ctx
// is cancelled.
func (p *Pool) SubmitCtx(ctx context.Context, task Task) {
	if isNilTask(task) {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		// SubmitCtx's explicit context takes precedence over any context
		// already carried by task; no outer contextTask is created on this path.
		p.dispatchTaskRejectedFor(ctx, nil)
		return
	}

	_ = p.submit(ctx, &contextTask{
		ctx:  ctx,
		task: task,
	}, true)
}

func (p *Pool) submit(ctx context.Context, task Task, block bool) bool {
	// Register the task before the closed check so the scaler cannot observe
	// an empty pool and stop while this submission is still in flight.
	p.addPending()
	if atomic.LoadInt32(&p.closed) == 1 {
		p.done() // Balance the addPending above because the closed pool rejects this task.
		p.dispatchTaskRejectedFor(ctx, task)
		return false
	}
	atomic.AddInt64(&p.submitCount, 1)

	// Cold start: if no goroutine is running, spawn one immediately. When
	// submit-driven growth is active, the enqueue path below starts a worker
	// for every submission (up to the burst allowance) instead.
	if !(block && p.submitGrowth) && atomic.LoadInt64(&p.runningWorkersNum) == 0 {
		if atomic.CompareAndSwapInt64(&p.runningWorkersNum, 0, 1) {
			w := p.workerPool.Get().(*worker)
			p.startWorker(w)
		}
	}
	hookCtx := context.Background()
	if wrapped, ok := task.(*contextTask); ok {
		hookCtx = wrapped.ctx
	}
	p.dispatchHook(func(h Hooks) {
		h.DispatchTaskSubmitted(hookCtx)
	})
	if p.config.workMode == NONBLOCK {
		q := p.nextShard()
		select {
		case q <- task:
			p.dispatchTaskEnqueuedFor(task)
			p.signalWarm()
			return true
		default:
			p.done()
			p.dispatchTaskRejectedFor(ctx, task)
			return false
		}
	}

	q := p.nextShard()
	select {
	case q <- task:
		p.dispatchTaskEnqueuedFor(task)
		p.signalWarm()
		// The task is queued but the outstanding work is still larger than the
		// workforce, so the pool is behind right now. Start a worker here
		// instead of waiting for the next scaler tick: the feedback loop needs a
		// whole period to notice, and a burst that arrives in that period stays
		// queued. The measurement that motivated this: 256 tasks that block for
		// 10 ms, submitted to an empty pool, took ~40 ms to all start because the
		// pool grew through the scaler alone. ants and fib start a worker on
		// their submit path.
		//
		// The rule is "a queued task justifies a worker": a worker is added only
		// while the outstanding task count exceeds the worker count, so the pool
		// converges on the work that actually exists instead of a fixed growth
		// step. Capacity is still the hard limit, and TrySubmit keeps its
		// promise because it never takes this branch (!block returns above).
		if block && p.submitGrowth &&
			(atomic.LoadInt64(&p.warmIdle) == 0 ||
				atomic.LoadInt64(&p.pendingTasks) > atomic.LoadInt64(&p.warmIdle)) {
			p.tryBurstSpawn()
		}
		return true
	default:
	}

	// The handoff queue is full as well: same shortfall, same fix.
	if block && p.submitGrowth {
		p.tryBurstSpawn()
	}

	// Strict backpressure: instead of spilling the task into the shared
	// overflow buffer, wait for room in the handoff queue. Measured at 30k
	// workers and 500k tasks of 50 ms, the buffer path cost ~20% throughput
	// because every submission past the queue capacity pays a lock, a push and
	// a handoff attempt that cannot succeed. Coalescing into the queue is
	// enough; the buffer is only needed when the caller must not block.
	if p.config.backpressureOnly {
		if !block {
			// TrySubmit must never wait: report the pool as saturated instead of
			// parking the caller on the handoff queue.
			p.done()
			p.dispatchTaskRejectedFor(ctx, task)
			return false
		}
		q = p.nextShard()
		// Announce that a submitter is waiting: with a short queue this is the
		// only evidence the scaler has that work is being offered faster than
		// the pool accepts it. See littleLawBump.
		p.blockedSubmitters.Add(1)
		select {
		case q <- task:
			p.blockedSubmitters.Add(-1)
			p.dispatchTaskEnqueuedFor(task)
			p.signalWarm()
			return true
		case <-ctx.Done():
			p.blockedSubmitters.Add(-1)
			p.done()
			p.dispatchTaskRejectedFor(ctx, task)
			return false
		case <-p.closePoolCn:
			p.blockedSubmitters.Add(-1)
			p.done()
			p.dispatchTaskRejectedFor(ctx, task)
			return false
		}
	}

	result := p.taskBuf.PushAndForward(task, func(t Task) bool {
		select {
		case p.nextShard() <- t:
			return true
		default:
			return false
		}
	})

	switch result {
	case taskBufferClosed:
		p.done()
		p.dispatchTaskRejectedFor(ctx, task)
		return false
	case taskBufferFull:
		// TrySubmit can use the overflow buffer but must not wait for space.
		if !block {
			p.done()
			p.dispatchTaskRejectedFor(ctx, task)
			return false
		}
		// Once both queues are saturated, do not use a bare channel send:
		// SubmitCtx promises that cancellation interrupts this wait. Listening
		// for pool shutdown also prevents a blocked submitter from being left
		// behind after Close.
		q = p.nextShard()
		select {
		case q <- task:
			p.dispatchTaskEnqueuedFor(task)
			p.signalWarm()
			return true
		case <-ctx.Done():
			p.done()
			p.dispatchTaskRejectedFor(ctx, task)
			return false
		case <-p.closePoolCn:
			p.done()
			p.dispatchTaskRejectedFor(ctx, task)
			return false
		}
	default:
		// taskBufferAccepted: the task now lives in the overflow buffer, so
		// it is enqueued in the pool's sense and must fire Enqueued exactly
		// once. Dispatch after PushAndForward returned, i.e. outside the
		// buffer lock, so a slow or reentrant callback cannot stall buffer
		// access or self-deadlock on taskMu. The trade off is ordering: a
		// worker may already have consumed the task, so Enqueued can be
		// observed after Started (and, rarely, after Completed).
		p.dispatchTaskEnqueuedFor(task)
		p.signalWarm()
		return true
	}
}

func (p *Pool) dispatchTaskEnqueuedFor(task Task) {
	ctx := context.Background()
	if wrapped, ok := task.(*contextTask); ok {
		ctx = wrapped.ctx
	}
	p.dispatchHook(func(h Hooks) {
		h.DispatchTaskEnqueued(ctx)
	})
}

// dispatchTaskRejectedFor runs after admission bookkeeping has been balanced,
// so a rejected callback cannot strand this submission in Wait. Existing hook
// implementations need not implement the optional rejection event.
func (p *Pool) dispatchTaskRejectedFor(ctx context.Context, task Task) {
	if p.hooks == nil {
		return
	}
	rejected, ok := p.hooks.(RejectedHooks)
	if !ok {
		return
	}
	if wrapped, ok := task.(*contextTask); ok {
		ctx = wrapped.ctx
	}
	p.dispatchHook(func(Hooks) {
		rejected.DispatchTaskRejected(ctx)
	})
}

type contextTask struct {
	ctx  context.Context
	task Task
}

// UpdateTask wraps task with ctx so it can be submitted through Submit or
// TrySubmit. A nil ctx uses context.Background, matching SubmitCtx.
func UpdateTask(ctx context.Context, task Task) *contextTask {
	if ctx == nil {
		ctx = context.Background()
	}
	return &contextTask{ctx: ctx, task: task}
}

func (t *contextTask) process() {
	if t.ctx.Err() != nil {
		return
	}
	t.task.process()
}

// SubmitBefore submits a task with a start timeout. If the deadline expires
// while waiting for queue space or before execution, the task is skipped.
func (p *Pool) SubmitBefore(task Task, timeout time.Duration) {
	if isNilTask(task) {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	accepted := p.submit(ctx,
		TaskFunc(func() error {
			defer cancel() // Ensures context is released after task completes to avoid resource leak
			select {
			case <-ctx.Done():
				return nil // Timeout reached, exit early
			default:
				task.process() // Execute the task
			}
			return nil
		}),
		true,
	)
	if !accepted {
		cancel()
	}
}

func isNilTask(task Task) bool {
	if task == nil {
		return true
	}

	switch t := task.(type) {
	case TaskFunc:
		return t == nil
	case *TaskWithRetry:
		return t == nil
	case *contextTask:
		return t == nil || isNilTask(t.task)
	default:
		return false
	}
}

func (p *Pool) addToIdle(w *worker) {
	p.muIdle.Lock()
	defer p.muIdle.Unlock()
	p.idleWorks.Add(w)
}

// signalWarm wakes one worker parked on the shared warm channel. The channel
// is buffered to the warm-worker limit, so a burst can wake several workers
// without blocking the submit path; once the buffer is full every warm worker
// is already awake or about to wake.
func (p *Pool) signalWarm() {
	if p.warmCh == nil {
		return
	}
	// At high worker counts the active workers are already scanning the
	// shards; a wake token per submission only adds channel traffic. Warm
	// workers are the low/moderate-concurrency fast path, so only signal while
	// the running set is still in the warm range.
	if atomic.LoadInt64(&p.runningWorkersNum) > int64(p.config.warmIdleWorkers) {
		return
	}
	select {
	case p.warmCh <- struct{}{}:
	default:
	}
}

func (p *Pool) addRunningWorkersNum(num int64) {
	atomic.AddInt64(&p.runningWorkersNum, num)
}

// backlogExceedsWorkforce reports whether more tasks are outstanding than there
// are workers to run them, that is whether a task is queued and waiting for a
// worker. pendingTasks counts queued, executing and in-handoff tasks, so the
// difference from the worker count is the queue.
func (p *Pool) backlogExceedsWorkforce() bool {
	return atomic.LoadInt64(&p.pendingTasks) > atomic.LoadInt64(&p.runningWorkersNum)
}

// tryBurstSpawn is the submit path's only way to add a worker. It draws on the
// cold-start allowance, so a burst fans out at once while a pool that stays busy
// grows through the scaler.
//
// The allowance is checked here rather than at the call site: the limit belongs
// to the operation, so a caller added later cannot bypass it by calling the raw
// primitive.
func (p *Pool) tryBurstSpawn() bool {
	if !p.takeSpawnBudget() {
		return false
	}
	if !p.startOneWorker() {
		// Nothing was started (capacity reached), so the allowance is still
		// there for the next submission.
		atomic.AddInt64(&p.spawnBudget, 1)
		return false
	}
	return true
}

// takeSpawnBudget claims one of the workers the submit path may start before
// the scaler takes over. The allowance is per idle period: a cold start fans out,
// a pool that stays busy grows through the scaler.
func (p *Pool) takeSpawnBudget() bool {
	for {
		left := atomic.LoadInt64(&p.spawnBudget)
		if left <= 0 {
			return false
		}
		if atomic.CompareAndSwapInt64(&p.spawnBudget, left, left-1) {
			return true
		}
	}
}

// refillSpawnBudget restores the cold-start allowance; done calls it when the
// pool drains.
func (p *Pool) refillSpawnBudget() {
	atomic.StoreInt64(&p.spawnBudget, int64(p.config.burstSpawnLimit))
}

// startOneWorker starts a single worker right now, reusing an idle one when
// there is one. It enforces capacity but no policy: callers decide whether a
// worker is warranted. Capacity is checked under the same lock the scaler uses so
// the two paths cannot overshoot together.
func (p *Pool) startOneWorker() bool {
	if atomic.LoadInt64(&p.runningWorkersNum) >= p.capacity {
		return false
	}
	p.lock.Lock()
	if atomic.LoadInt64(&p.runningWorkersNum) >= p.capacity {
		p.lock.Unlock()
		return false
	}
	p.addRunningWorkersNum(1)
	p.lock.Unlock()

	p.muIdle.Lock()
	w := p.idleWorks.Pop()
	p.muIdle.Unlock()
	if w == nil {
		w = p.workerPool.Get().(*worker)
	}
	p.startWorker(w)
	return true
}

// nextShard returns the handoff queue for the next submission using a lock-free
// round-robin cursor, spreading producer traffic across shards so that no
// single channel lock becomes a contention hotspot.
func (p *Pool) nextShard() chan Task {
	seq := atomic.AddUint64(&p.sendSeq, 1)
	return p.taskQueues[seq&p.shardMask]
}

// startWorker launches w's run loop, assigning it a round-robin scan start
// shard so freshly spawned workers do not all probe the same shard first.
func (p *Pool) startWorker(w *worker) {
	w.cursor = atomic.AddUint64(&p.workerSeq, 1) & p.shardMask
	go w.run(nil)
}

func (p *Pool) expiredWorkerCleaner() {
	ticker := time.NewTicker(p.config.cleanPeriod)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			p.muIdle.Lock()
			// The expiry age is a fixed 1s; cleanPeriod only sets how often this
			// scan runs, not how long an idle worker is kept.
			p.idleWorks.RemoveExpired(time.Now(), 1*time.Second)
			p.muIdle.Unlock()
			runtime.Gosched()
		case <-p.closePoolCn:
			return
		}
	}
}

// statsSampler samples the rate counters periodically and records them into
// the sliding-window histories. It outlives Close so the scaler keeps fresh
// medians while draining.
func (p *Pool) statsSampler() {
	ticker := time.NewTicker(p.config.statsSamplePeriod)
	defer ticker.Stop()

	for range ticker.C {
		p.sampleRates()
		// Keep sampling until the pool is closed and drained.
		if atomic.LoadInt32(&p.closed) == 1 && atomic.LoadInt64(&p.pendingTasks) == 0 {
			return
		}
	}
}

func (p *Pool) sampleRates() {
	sub := atomic.SwapInt64(&p.submitCount, 0)
	ext := atomic.SwapInt64(&p.exitCount, 0)

	// consumeCount is a monotonic total: the scaler reads it as well, to
	// measure the completion rate of a single tick, so it must not be reset
	// here. Each reader keeps its own baseline instead.
	cur := atomic.LoadInt64(&p.consumeCount)
	con := cur - p.lastSampleConsume
	p.lastSampleConsume = cur

	p.statMu.Lock()
	defer p.statMu.Unlock()

	p.submitWindow.add(sub)
	p.consumeWin.add(con)
	p.exitWindow.add(ext)
	// Sample the running worker count in the same window as the rates, so the
	// scaler reasons about one consistent snapshot of (arrivals, departures,
	// concurrency) instead of mixing a windowed rate with a live counter.
	p.runningWindow.add(atomic.LoadInt64(&p.runningWorkersNum))
}

// queuedTasks returns the number of tasks waiting for a worker: the handoff
// queue shards plus the chunked overflow buffer. Tasks already executing are
// not included, unlike pendingTasks.
func (p *Pool) queuedTasks() int64 {
	return int64(p.GetTaskQueueLen()) + p.taskBuf.Len()
}

// littleLawRawTarget returns the unrounded Little's law demand per pod:
//
//	demand = arrivalRate * serviceTime / targetUtilization
//
// It deliberately applies no rounding, running-worker floor, saturation bump,
// queue/backlog floor or capacity clamp. It is zero until both an arrival-rate
// window and a fresh service-time measurement exist.
func (p *Pool) littleLawRawTarget(submitMed float64, serviceTime time.Duration) float64 {
	if serviceTime <= 0 || submitMed <= 0 {
		return 0
	}
	window := p.config.statsSamplePeriod.Seconds()
	if window <= 0 {
		return 0
	}
	utilization := p.config.targetUtilization
	if utilization <= 0 || utilization > 1 {
		utilization = 1
	}
	return submitMed / window * serviceTime.Seconds() / utilization
}

// instantDemand returns the occupancy-based external demand:
//
//	executingTasks / targetUtilization + queuedTasks * serviceTime / demandHorizon
//
// The first term is the concurrency the pool needs to keep serving the work it
// is running right now without exceeding the target utilization. It is the
// instantaneous Little's law: no arrival-rate estimate is involved, so the
// resolution is one concurrent task.
//
// The second term is the number of workers that can finish the queued work
// within the demand horizon. Queued tasks are counted as soon as they are
// submitted, so a burst shows up in the demand immediately instead of waiting
// for the next sampling window.
//
// Without a service-time measurement the queued term cannot be computed and is
// skipped; the occupancy term does not depend on it.
//
// The caller passes the queued and running counts it already sampled, so both
// terms describe the same instant.
func (p *Pool) instantDemand(serviceTime time.Duration, queued, executing int64) float64 {
	utilization := p.config.targetUtilization
	if utilization <= 0 || utilization > 1 {
		utilization = 1
	}
	demand := float64(executing) / utilization
	if queued > 0 && serviceTime > 0 {
		horizon := p.config.demandHorizon.Seconds()
		if horizon > 0 {
			demand += float64(queued) * serviceTime.Seconds() / horizon
		}
	}
	return demand
}

// littleLawTarget implements Little's law for the pool's internal worker count:
//
//	target = ceil(arrivalRate * serviceTime / targetUtilization)
//
// where arrivalRate is the submissions observed in the last statistics window,
// scaled to per-second. Dividing by targetUtilization leaves headroom: the raw
// λW result is the concurrency at a 100% duty cycle, which is exactly where
// arrival and service-time variance turns into a standing queue.
func (p *Pool) littleLawTarget(submitMed float64, serviceTime time.Duration, running, backlog int64) int64 {
	if serviceTime <= 0 || submitMed <= 0 {
		// Cold start / no measurement: Little's law has no W to multiply.
		// Fall back to the outstanding backlog so a newly created or recently
		// idle pool can still open workers; the normal measurement takes over
		// on a later tick.
		if backlog > running {
			return backlog
		}
		return running
	}
	window := p.config.statsSamplePeriod.Seconds()
	if window <= 0 {
		return running
	}
	target := int64(math.Ceil(p.littleLawRawTarget(submitMed, serviceTime)))
	if target < running {
		// The pool never kills workers, so asking for fewer than are running
		// would only stop growth for a tick.
		target = running
	}
	return target
}

// littleLawBump returns how many extra workers to ask for while tasks are
// waiting for a worker. Little's law alone cannot see saturation: with
// backpressure it only measures the arrival rate it accepts, so a saturated pod
// and a correctly sized one report the same target. The bump is a fraction of
// the current size, not of the queue depth, so the internal target can keep
// adding capacity until the queues drain without jumping to "enough workers to
// clear the whole backlog". The raw external gauge does not include this bump.
// It returns 0 when nothing is queued or no worker is running.
func (p *Pool) littleLawBump(running int64) int64 {
	return p.littleLawBumpFor(running, p.queuedTasks())
}

// littleLawBumpFor is the pure form of littleLawBump, exposed for tests.
func (p *Pool) littleLawBumpFor(running, queued int64) int64 {
	if running <= 0 || queued <= 0 {
		return 0
	}
	return p.growthStep(running, 1)
}

// blockedFloor is the saturation signal that does not depend on the queue being
// deep enough to hold a backlog: a submitter waiting for room means tasks are
// being offered faster than the pool accepts them right now.
//
// A short queue hides the backlog from every other signal. The queue fills
// immediately, producers block, and the accepted rate stays at whatever the
// current worker count supports, so the scaler sees a small arrival rate and a
// small queue and settles: measured with a 100-slot queue, a 30k-worker pool sat
// at ~600 workers and 55k tasks/s while the same pool reached 2.1M tasks/s with
// a 20k queue. Every blocked submitter is holding a task the pool has no room
// for, so asking for at least that many more workers is justified.
func (p *Pool) blockedFloor(running int64) int64 {
	blocked := p.blockedSubmitters.Load()
	if blocked <= 0 {
		return 0
	}
	return running + p.growthStep(running, blocked)
}

// growthStep is how many workers to add: half the current size, or floorCount
// when that is larger, and at least one. The second argument is a
// caller-supplied floor rather than necessarily a blocked-submitter count: the
// saturation paths pass the number of blocked submitters, littleLawBumpFor
// passes 1, and the queue-pressure floor passes the number of tasks waiting.
func (p *Pool) growthStep(running, floorCount int64) int64 {
	step := running / 2
	if floorCount > step {
		step = floorCount
	}
	if step < 1 {
		step = 1
	}
	return step
}

// backlogWeightedTarget treats the waiting work as additional incoming tasks:
//
//	target = (submitRate + waiting x decay) x workersPerWindow
//
// decay rises from backlogDecayFactor towards 1 as the staging area holds more
// windows' worth of work relative to the drain rate, so a pool that is falling
// behind asks for more than one that is merely busy.
//
// Three details matter:
//
//   - Pressure is measured from wherever the backlog actually waits. With the
//     overflow buffer (WithOverflowBuffer) that is the chunked buffer; with the
//     default backpressure the buffer is never written, so a buffer-only
//     measurement is always zero and the decay would sit at its floor forever.
//     Use the handoff queue in that case.
//   - A blocked submitter saturates the pressure. The staging area is capped by
//     its capacity, so a short queue can never look "several windows deep" no
//     matter how far behind the pool is (a 100-slot queue with 2000 completions
//     per window reports 0.05 windows of work). A submitter waiting for room is
//     the strongest evidence available and does not depend on the queue size.
//   - Only the tasks waiting count as extra arrivals. The outstanding backlog
//     also holds the tasks already executing, and those are accounted for by the
//     worker count: adding them again inflates the target by up to 1.5x the
//     backlog for slow tasks, because each waiting task maps to
//     decay x serviceTime / window extra workers. Every blocked submitter holds
//     one waiting task, so they are added to the waiting count.
func (p *Pool) backlogWeightedTarget(submitMed, consumeMed, runningAvg float64, queued, bufDepth, blocked int64) int64 {
	if consumeMed <= 0 || runningAvg <= 0 {
		return 0
	}
	staging := queued
	if !p.config.backpressureOnly {
		staging = bufDepth
	}
	cycles := float64(staging) / consumeMed
	pressure := min(1.0, cycles*0.15)
	if blocked > 0 {
		pressure = 1.0
	}
	decay := p.config.backlogDecayFactor + (1-p.config.backlogDecayFactor)*pressure
	waiting := queued + blocked
	return int64((submitMed + float64(waiting)*decay) * runningAvg / consumeMed)
}
func (p *Pool) scaleIfNeeded() {
	submitMed, consumeMed, exitMed := p.getMedianRates()
	running := atomic.LoadInt64(&p.runningWorkersNum)

	// serviceTime is how long one task takes, measured from the tasks the
	// pool has just finished. It is a property of the workload, not of the
	// queue depth: a pool serving slow tasks needs many workers to drain a
	// queue, a pool serving fast tasks needs few.
	//
	// The measurement is 0 when the pool has not finished a task recently. The
	// drain target is then skipped, and Little's law falls back to the
	// outstanding backlog, instead of sizing the pool from a guess.
	serviceTime := p.measureServiceTime()
	p.scalerLittleLawDemand.Store(math.Float64bits(p.littleLawRawTarget(submitMed, serviceTime)))
	p.serviceTimeNanos.Store(int64(serviceTime))

	bufDepth := p.taskBuf.Len()

	// queued is every task waiting for a worker, whichever staging area holds it:
	// the handoff shards and, when WithOverflowBuffer is enabled, the chunked
	// overflow buffer. It is sampled once per tick and shared by the backlog
	// pressure, the backlog-weighted target and the drain target.
	queued := p.queuedTasks()

	// The occupancy-based external demand is published next to the Little's law
	// gauge, but it is computed from live counters instead of from the sampled
	// rates: the two must not share an error.
	p.demandInstant.Store(math.Float64bits(p.instantDemand(serviceTime, queued, p.executingTaskCount(queued))))

	// totalBacklog uses pendingTasks (atomic), covering all submitted
	// tasks that have not completed yet, including submitters blocked on
	// the handoff channel that are invisible to bufDepth + len(taskQueue).
	totalBacklog := atomic.LoadInt64(&p.pendingTasks)

	// An idle pool gets its cold-start allowance back, so the next burst fans out
	// on the submit path again. A busy pool does not, so it keeps growing through
	// the scaler.
	if totalBacklog == 0 {
		p.refillSpawnBudget()
	}

	var target int64

	// runningAvg is the mean running worker count over the same statistics
	// window as submitMed and consumeMed. Using the windowed average instead
	// of the live counter keeps the target from feeding back on itself: a
	// scale-up changes `running` immediately, but the windowed snapshot stays
	// fixed until the next sample, so the target cannot compound within one
	// stale window.
	runningAvg := p.getRunningAverage()

	// The three targets below (rate, backlog-weighted, drain) only decide the
	// pool size in ScalingBacklog mode. In the default ScalingLittleLaw mode
	// they are still computed and then replaced wholesale further down, so they
	// do not move a default pool; keep them consistent with each other, but read
	// them as the backlog-mode pipeline.
	//
	// Rate-based target: target = b / a = submitMed * runningAvg / consumeMed.
	// The implied service time (runningAvg / consumeMed) is a property of the
	// observed window, not of the pool's current size.
	if runningAvg > 0 && consumeMed > 0 && submitMed > 0 {
		target = int64(submitMed * runningAvg / consumeMed)
	}

	// Backlog-weighted target: treat waiting work as additional incoming tasks.
	// decayFactor is dynamically adjusted by the backlog pressure — when the
	// staging area holds many windows' worth of work relative to the drain rate,
	// the scaler becomes more aggressive; when it is shallow, the configured
	// decayFactor dominates.
	if totalBacklog > 0 {
		switch {
		case running == 0:
			// Cold start: spawn enough to drain the backlog (up to capacity).
			target = totalBacklog
		case consumeMed > 0:
			qTarget := p.backlogWeightedTarget(submitMed, consumeMed, runningAvg, queued, bufDepth, p.blockedSubmitters.Load())
			if qTarget > target {
				target = qTarget
			}
		default:
			// Zero-consume fallback: while the pool idles its sliding window
			// fills with zeros, so a one-shot burst of long-running tasks
			// cannot raise either median. Both branches above then stay blind
			// although work is queued, and only the single cold-start worker
			// ever runs — the pool never grows even though capacity allows it.
			// Fall back to the real queue depth (excluding executing tasks)
			// and ramp up in bounded steps.
			room := p.capacity - running
			now := time.Now()
			if queued > 0 && room > 0 &&
				now.Sub(p.lastZeroConsumeScale) >= p.config.zeroConsumeScaleInterval {
				growth := min(queued, max(int64(1), running), p.config.maxZeroConsumeScaleStep, room)
				target = running + growth
				p.lastZeroConsumeScale = now
			}
		}
	}

	// Backlog-driven ramp-up target.
	//
	// The rate target above only moves once per statistics window, so a cold
	// pool that receives a burst stays at one worker for a whole window and
	// then grows one bounded step per window. Under IO workloads the burst is
	// over before the target reacts and the throughput is lost.
	//
	// The target below is the number of workers that can finish the queued
	// work within the drain horizon:
	//
	//	drainTarget = ceil(queuedTasks * serviceTime / drainHorizon)
	//
	// It contains no worker count, so it cannot feed back on the pool's own
	// scaling decision, and it shrinks with the queue, so it cannot run away.
	// Because it is derived from the measured service time, a pool serving
	// fast tasks keeps a small pool while a pool serving slow tasks opens a
	// large one for the same queue depth.
	if p.config.drainHorizon > 0 && serviceTime > 0 {
		if queued > 0 {
			need := float64(queued) * float64(serviceTime) / float64(p.config.drainHorizon)
			drainTarget := int64(math.Ceil(need))
			if drainTarget > target {
				target = drainTarget
			}
		}
	}

	// Little's law mode replaces every target above with
	//
	//	target = ceil(arrivalRate × serviceTime / targetUtilization)
	//
	// because the backlog-driven targets answer a different question: "how many
	// workers would clear the current queue within the drain horizon". That
	// number grows with the queue, and the queue grows when the pool is too
	// small, so an autoscaler that divides it by a per-pod budget provisions far
	// more pods than the arrival rate needs. The Little's law target contains
	// neither the queue depth nor the worker count, so it cannot feed back.
	if p.config.scalingMode == ScalingLittleLaw {
		target = p.littleLawTarget(submitMed, serviceTime, running, totalBacklog)

		// Little's law sizes the pool but cannot start a scale-out: a pod that is
		// saturated reports the same target as one that is exactly right, because
		// the arrival rate it can measure is only the share it accepts. Add a
		// multiplicative bump while the pod is at capacity with work waiting, so
		// an autoscaler that divides the demand by a per-pod budget keeps adding
		// capacity until the queues drain. The bump is a fraction of the current
		// size, not the queue depth, so it converges in a few steps instead of
		// jumping to "enough workers to clear the whole backlog".
		if bump := p.littleLawBump(running); bump > 0 {
			if target < running+bump {
				target = running + bump
			}
		}
	}

	// A submitter blocked on the handoff queue means the pool is refusing work
	// right now, whatever the queue is long enough to show. This applies to both
	// scaling modes: with a short queue the backlog never grows large enough for
	// the rate or drain targets to see it, so without this floor the pool settles
	// at whatever its current worker count supports (measured: a 100-slot queue
	// held a 30k-worker pool at ~600 workers and 55k tasks/s).
	if floor := p.blockedFloor(running); floor > target {
		target = floor
	}

	// Queue-pressure floor: a task waiting for a worker is a worker the pool
	// is missing right now. The rate target is derived from the rate the pool
	// already accepts, so by itself it can settle below capacity: with 256
	// clients and 256 workers it asked for only 188 because the accepted rate
	// was already throttled by that worker count. The backlog target likewise
	// depends on the queue the workers have already drained into their handoff
	// path. Add a bounded growth step while work is pending and the pool is
	// below its hard ceiling, so the target reaches capacity instead of
	// stabilizing at the current throughput.
	//
	// The floor only engages once the pool already runs at half its capacity or
	// more (running*2 >= capacity): a small pool is left to the targets above,
	// and an unbounded-capacity pool (the default) never reaches that ratio.
	if serviceTime > 0 && totalBacklog > running && running < p.capacity &&
		running*2 >= p.capacity {
		pending := totalBacklog - running
		floor := running + p.growthStep(running, pending)
		if floor > target {
			target = floor
		}
	}

	// A pool never needs more workers than there are pending tasks: a worker
	// runs at most one task at a time, so any extra worker would find nothing
	// to do and park immediately. This is also the brake on the backlog target
	// above: qTarget scales with the current worker count, so with the default
	// unbounded capacity a deep queue would otherwise multiply the running
	// count on every scaler tick until it runs away.
	if target > totalBacklog {
		target = totalBacklog
	}

	// scalerDemand is the legacy internal worker target before the capacity
	// clamp. The backlog clamp above stays because a worker processes one task
	// at a time. The capacity clamp still hides information for this internal
	// value; the raw external gauge is published separately from
	// littleLawRawTarget.
	p.scalerDemand.Store(target)

	if target > p.capacity {
		target = p.capacity
	}

	// Publish the internal decision before the early return below: a tick that
	// decides the pool is already large enough is still a decision. The value
	// is clamped to the outstanding backlog and the configured capacity.
	p.scalerTarget.Store(target)

	if target <= running {
		return
	}

	toSpawn := target - running

	// Compensate for goroutines that will exit during the next scaler tick.
	// Scale exitMed (per-sample-window) to scaler-period units.
	exitPerTick := int64(exitMed * float64(p.config.scalerPeriod) / float64(p.config.statsSamplePeriod))
	if exitPerTick > 0 {
		toSpawn += exitPerTick
	}

	// Bounding checks
	maxSpawn := p.capacity - running
	if toSpawn > maxSpawn {
		toSpawn = maxSpawn
	}
	if toSpawn <= 0 {
		return
	}

	p.lock.Lock()
	// Re-check under lock for thread safety. Another spawner (the submit
	// cold-start path or the submit-driven burst) may have added workers since
	// the target was computed; clamp the spawn to the workers still missing so
	// the scaler cannot overshoot the target it just decided.
	currentRunning := atomic.LoadInt64(&p.runningWorkersNum)
	actualSpawn := target + exitPerTick - currentRunning
	if actualSpawn > toSpawn {
		actualSpawn = toSpawn
	}
	if maxSpawn := p.capacity - currentRunning; actualSpawn > maxSpawn {
		actualSpawn = maxSpawn
	}
	if actualSpawn <= 0 {
		p.lock.Unlock()
		return
	}
	p.addRunningWorkersNum(actualSpawn)
	p.lock.Unlock()

	p.muIdle.Lock()
	for i := int64(0); i < actualSpawn; i++ {
		// Reuse idle workers before allocating new ones.
		w := p.idleWorks.Pop()
		if w == nil {
			w = p.workerPool.Get().(*worker)
		}
		p.muIdle.Unlock()
		p.startWorker(w)
		p.muIdle.Lock()
	}
	p.muIdle.Unlock()
}

// recordServiceTime stores the duration of one finished task.
//
// It is called by a worker on the task-completion path, so it must not take a
// lock: the ring is written with an atomic cursor and an atomic store, and
// the scaler reads it once per tick.
func (p *Pool) recordServiceTime(d time.Duration) {
	if d <= 0 {
		return
	}
	idx := atomic.AddUint64(&p.serviceIdx, 1) - 1
	atomic.StoreInt64(&p.serviceDurations[idx%uint64(len(p.serviceDurations))], int64(d))
	atomic.StoreInt64(&p.serviceSampleAt, time.Now().UnixNano())
}

// measureServiceTime returns how long one task takes, measured directly from
// the tasks the pool has just finished.
//
// The previous estimate divided the tick duration by the completions per tick
// and scaled it by the running worker count:
//
//	perWorker = elapsed * running / done
//
// That formula only equals the task duration while every worker stays busy
// for the whole tick. A worker that finished early and waited for more work
// inflates the result, so a pool with spare workers reported the tick period
// instead of the task duration. The backlog-driven target then multiplied the
// queue depth with that inflated number and asked for more workers, which
// made the pool even less busy and the estimate even larger.
//
// The samples are taken per task, so they do not depend on the tick schedule
// and do not care whether the workers are saturated. The result is the median
// of the most recent samples: a stable estimate that a single slow task
// cannot move.
//
// It returns 0 when there is no recent sample, so the caller can tell "not
// measured yet" from "measured as zero".
func (p *Pool) measureServiceTime() time.Duration {
	last := atomic.LoadInt64(&p.serviceSampleAt)
	if last == 0 {
		return 0
	}
	// A sample older than the statistics window describes a load the pool is
	// no longer serving, so it is not a measurement of the current service
	// time.
	if time.Since(time.Unix(0, last)) > p.serviceTimeMaxAge {
		return 0
	}

	p.statMu.Lock()
	buf := p.serviceScratch[:0]
	for i := range p.serviceDurations {
		if v := atomic.LoadInt64(&p.serviceDurations[i]); v > 0 {
			buf = append(buf, v)
		}
	}
	p.serviceScratch = buf[:0]
	p.statMu.Unlock()

	if len(buf) == 0 {
		return 0
	}
	slices.Sort(buf)
	return time.Duration(buf[len(buf)/2])
}

// getMedianRates returns the median value of each counters over the last
// statsWindowSize windows (one sample per statsSamplePeriod).
// Returns (submitMed, consumeMed, exitMed).
func (p *Pool) getMedianRates() (submitMed, consumeMed, exitMed float64) {
	p.statMu.Lock()
	defer p.statMu.Unlock()
	return p.submitWindow.median(), p.consumeWin.median(), p.exitWindow.median()
}

// getRunningAverage returns the mean running worker count over the statistics
// window. It is sampled once per stats window, so it trails the live counter
// by up to statsWindowSize windows; that lag is the point: the scaler decides
// how many workers to run from a snapshot that its own recent scaling actions
// cannot change.
func (p *Pool) getRunningAverage() float64 {
	p.statMu.Lock()
	defer p.statMu.Unlock()
	return p.runningWindow.mean()
}

// scaler periodically checks whether the pool needs more goroutines to keep up
// with the submission rate, and spawns them proactively. It outlives Close:
// accepted tasks still need workers to drain.
func (p *Pool) scaler() {
	ticker := time.NewTicker(p.config.scalerPeriod)
	defer ticker.Stop()

	for range ticker.C {
		p.scaleIfNeeded()
		// Keep scaling until the pool is closed and drained; stopping at Close
		// would leave stranded tasks without workers and hang Wait.
		if atomic.LoadInt32(&p.closed) == 1 && atomic.LoadInt64(&p.pendingTasks) == 0 {
			return
		}
	}
}

// Close marks the pool as closed and stops accepting new work. After Close:
//   - new submissions are rejected (the task is dropped, no goroutine is started)
//   - in-flight tasks already submitted continue to run to completion
//   - Wait() returns once all in-flight tasks are done, enabling graceful shutdown
//
// Close does not wait for in-flight tasks, and it does not stop the stats
// sampler or the scaler immediately: both keep ticking until the pool is closed
// and drained, so accepted tasks still get workers. The idle cleaner exits at
// once, and submitters blocked on the handoff queue are released with their task
// dropped.
//
// Close is idempotent and safe to call from any goroutine, including from
// within a running task.
func (p *Pool) Close() {
	if !atomic.CompareAndSwapInt32(&p.closed, 0, 1) {
		return
	}
	defaultPool.CompareAndSwap(p, nil)

	p.taskBuf.Close()

	close(p.closePoolCn)
	p.dispatchHook(func(h Hooks) {
		h.DispatchPoolClosed(p) // fire OnPoolClosed hooks
	})
}

// Wait blocks until every accepted task has completed. It does not stop the
// pool; call Close afterwards to release the background goroutines.
//
// Wait may be called concurrently with Submit, including a Submit that is
// rejected because the pool is already closed; such a rejected submission is
// still accounted for and cannot panic the waiter.
func (p *Pool) Wait() {
	p.drainMu.Lock()
	// Decide from the counter, not from whether a channel exists: a submitter
	// that has already incremented pendingTasks is pending, regardless of
	// whether anyone has published a channel for it yet.
	if atomic.LoadInt64(&p.pendingTasks) == 0 {
		p.drainMu.Unlock()
		return
	}
	if p.drainCh == nil {
		p.drainCh = make(chan struct{})
	}
	ch := p.drainCh
	p.drainMu.Unlock()
	<-ch
}

// WaitContext blocks until every accepted task has completed or ctx is done,
// whichever happens first. It returns nil once the pending count reaches zero,
// or ctx.Err() if the wait was cut short.
//
// Unlike DrainContext, WaitContext never closes the pool: new submissions keep
// being accepted while waiting, and the pool stays usable after a timeout. This
// makes it suitable for bounded quiescence checks or readiness gating rather
// than process shutdown. A nil ctx is treated as context.Background.
//
// WaitContext may be called concurrently with Submit and with other Wait or
// WaitContext calls. Like Wait, it must not be called from inside a task unless
// ctx bounds the wait: the caller's own task is part of pendingTasks.
func (p *Pool) WaitContext(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.drainMu.Lock()
	// Decide from the counter, not from whether a channel exists: a submitter
	// that has already incremented pendingTasks is pending, regardless of
	// whether anyone has published a channel for it yet.
	if atomic.LoadInt64(&p.pendingTasks) == 0 {
		p.drainMu.Unlock()
		return nil
	}
	if p.drainCh == nil {
		p.drainCh = make(chan struct{})
	}
	ch := p.drainCh
	p.drainMu.Unlock()

	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		// Completion may have raced with ctx; prefer the successful outcome
		// when the drain signal is already closed.
		select {
		case <-ch:
			return nil
		default:
			return ctx.Err()
		}
	}
}

// addPending registers a task in the pending count before it can be rejected
// or executed. The drain channel is created lazily by Wait, so submission is
// a single atomic with no lock or allocation.
func (p *Pool) addPending() {
	atomic.AddInt64(&p.pendingTasks, 1)
}

// done marks one task complete and wakes Wait callers when the pending count
// reaches zero. The zero check is repeated under drainMu because a concurrent
// addPending may have made the pool non-empty again after the decrement, and
// a channel Wait created for that new batch must not be closed early.
func (p *Pool) done() {
	if atomic.AddInt64(&p.pendingTasks, -1) != 0 {
		return
	}
	// The pool just went idle: restore the cold-start allowance so the next burst
	// fans out on the submit path again instead of waiting for the scaler.
	if p.submitGrowth {
		p.refillSpawnBudget()
	}
	p.drainMu.Lock()
	if atomic.LoadInt64(&p.pendingTasks) == 0 && p.drainCh != nil {
		close(p.drainCh)
		p.drainCh = nil
	}
	p.drainMu.Unlock()
}

// GetRunningWorkersNum returns the number of workers currently executing
// tasks, excluding workers parked in the idle container.
func (p *Pool) GetRunningWorkersNum() int64 {
	return atomic.LoadInt64(&p.runningWorkersNum)
}

// GetWorkerCreateCount returns the total number of worker structs that have
// been allocated from sync.Pool.New over the pool's lifetime.
func (p *Pool) GetWorkerCreateCount() int64 {
	return atomic.LoadInt64(&p.workerCreateCount)
}

// GetScalerTarget returns the number of workers the adaptive scaler last
// decided this pool should have.
//
// In the default Little's law mode the value is ceil(arrivalRate × serviceTime
// / targetUtilization), raised by a saturation bump while tasks wait for a
// worker; in ScalingBacklog mode it is the larger of the rate and drain targets.
// Either way it is clamped to the outstanding backlog and to the configured
// worker capacity. It is therefore the number of workers that would be useful
// right now, not the number that happen to be running.
//
// The value is published on every scaler tick, including ticks that decide
// no new worker is needed, so it stays meaningful while the pool is at
// steady state. A value of 0 means the scaler has not observed any work
// yet, or the pool is idle.
//
// A consumer that wants to grow beyond this pool should compare it with
// GetRunningWorkersNum and GetCapacity: a target at the capacity ceiling
// together with a non-empty queue means the pool wants more workers than it
// is allowed to run.
//
// The scaler writes the value from its own goroutine and the getter may be
// called from any goroutine, so the read is atomic. The value is a snapshot:
// it can change on the next tick, which happens every scalerPeriod (10ms by
// default).
func (p *Pool) GetScalerTarget() int64 {
	return p.scalerTarget.Load()
}

// GetScalerDemand returns the number of workers the adaptive scaler would run
// if the pool were allowed to exceed its worker capacity.
//
// Unlike GetScalerTarget, the value is not clamped to the capacity. It is
// still clamped to the outstanding backlog, because a worker processes one
// task at a time and more workers than pending tasks cannot help.
//
// A demand above GetCapacity means the pool wants more workers than it is
// allowed to run. GetScalerTarget reports the same situation as the capacity
// ceiling, so it cannot tell "just at the limit" apart from "far above the
// limit". This is the scaler's internal target, including the running-worker,
// saturation and queue-pressure floors. For an external autoscaler use
// GetScalerLittleLawDemand, which publishes the raw Little's law value without
// those floors or integer rounding.
//
// The scaler writes the value from its own goroutine and the getter may be
// called from any goroutine, so the read is atomic. The value is a snapshot:
// it can change on the next tick, which happens every scalerPeriod (10ms by
// default).
func (p *Pool) GetScalerDemand() int64 {
	return p.scalerDemand.Load()
}

// GetScalerLittleLawDemand returns the unrounded per-pod Little's law demand:
//
//	arrivalRate * serviceTime / targetUtilization
//
// It contains no running-worker floor, saturation bump, queue/backlog floor or
// worker-capacity clamp. It is intended for external autoscalers; for the
// pool's internal integer worker target use GetScalerTarget / GetScalerDemand.
// The value is zero until both an arrival-rate window and a fresh service-time
// measurement exist. Reads are atomic and are snapshots of the scaler's most
// recent tick.
func (p *Pool) GetScalerLittleLawDemand() float64 {
	return math.Float64frombits(p.scalerLittleLawDemand.Load())
}

// GetScalerInstantDemand returns the occupancy-based external demand:
//
//	executingTasks / targetUtilization + queuedTasks * serviceTime / demandHorizon
//
// The first term is the concurrency the pool needs to keep serving the work it
// is running right now without exceeding the target utilization; the second
// term is the number of workers that can finish the queued tasks within the
// demand horizon (WithDemandHorizon). The running tasks are derived from the
// counters the pool already keeps, so the estimate adds no work to the
// submission path.
//
// It is meant for external autoscalers that cannot use the Little's law gauge.
// That gauge is derived from per-window task counts, so with the default 100ms
// sampling window its arrival rate is quantized to ten requests per second: a
// pod serving fewer than five requests per second reports no demand at all,
// and one serving twelve reports ten. This estimate is built from live
// counters, so its resolution is one concurrent task.
//
// The value is a snapshot of the pool's last scaler tick. It is zero while the
// pool is idle.
func (p *Pool) GetScalerInstantDemand() float64 {
	return math.Float64frombits(p.demandInstant.Load())
}

// GetExecutingTaskCount returns the number of tasks that are currently running
// inside a worker.
//
// It is derived from the counters the pool already keeps: the outstanding
// tasks minus the ones waiting in the handoff queues and the ones whose
// submitter is still waiting for room. Nothing is counted twice, so the
// demand estimate that uses it costs no extra work on the submission path.
//
// Unlike GetRunningWorkersNum it does not count workers that are fetching a
// task or the warm standby workers parked on the wake channel.
func (p *Pool) GetExecutingTaskCount() int64 {
	return p.executingTaskCount(p.queuedTasks())
}

// executingTaskCount returns the number of running tasks, given the number of
// queued tasks the caller already sampled.
//
// The outstanding count holds the queued tasks, the running tasks and the
// tasks of the submitters that are still waiting for room in the handoff
// queue, so the running ones are what remains.
func (p *Pool) executingTaskCount(queued int64) int64 {
	executing := atomic.LoadInt64(&p.pendingTasks) - queued - p.blockedSubmitters.Load()
	if executing < 0 {
		// The counters are read one after the other, so a concurrent
		// submission can make the difference negative for an instant.
		return 0
	}
	return executing
}

// GetServiceTime returns the service time the scaler measured on its last
// tick: the median duration of the recently finished tasks. It is zero until
// the pool has finished a task.
func (p *Pool) GetServiceTime() time.Duration {
	return time.Duration(p.serviceTimeNanos.Load())
}

// GetPendingTaskCount returns unfinished tasks, including queued tasks,
// worker-held tasks and submissions still waiting for queue space.
func (p *Pool) GetPendingTaskCount() int64 {
	return atomic.LoadInt64(&p.pendingTasks)
}

// GetQueuedTaskCount returns a snapshot of the handoff shards plus the
// overflow buffer. It excludes tasks already fetched by workers (including
// prefetched batches) and blocked submitters. Reading the buffer takes its
// mutex; the shard and buffer readings are not one atomic snapshot.
func (p *Pool) GetQueuedTaskCount() int64 {
	return p.queuedTasks()
}

// GetTaskQueueLen returns the number of tasks currently queued in the handoff
// shards, i.e. tasks submitted but not yet picked up by a worker. It is the sum
// of len() over the shards, read one shard at a time, and does not include tasks
// waiting in the chunked overflow buffer; use GetQueuedTaskCount for both.
func (p *Pool) GetTaskQueueLen() int {
	// Returns the number of tasks across all handoff-queue shards that have
	// been submitted but not yet picked up by a worker.
	total := 0
	for _, q := range p.taskQueues {
		total += len(q)
	}
	return total
}

// GetTaskQueueCapacity returns the total handoff capacity configured for this
// pool (WithTaskQueueSize). It is not the sum of the shard capacities: each
// shard holds ceil(size / shards), so the real total can be slightly larger.
func (p *Pool) GetTaskQueueCapacity() int {
	return p.taskQueueSize
}

// GetIdleWorkerCount returns the number of workers waiting to be reused: those
// parked in the idle container plus the warm workers parked on the wake channel.
// Neither is processing a task, but a warm worker is still counted as running by
// GetRunningWorkersNum, so the two getters can overlap.
func (p *Pool) GetIdleWorkerCount() int64 {
	// Returns the current number of idle workers available for task assignment.
	// Warm workers are parked on the wake channel rather than in the idle
	// object container, so count both.
	return p.idleWorks.Len() + atomic.LoadInt64(&p.warmIdle)
}

// GetCapacity returns the maximum number of workers that the pool can run
// concurrently, as configured by WithWorkerNumCapacity. The value is fixed when
// the pool is created and stays constant for its lifetime; the default is
// unbounded (math.MaxInt64).
func (p *Pool) GetCapacity() int64 {
	return p.capacity
}

// SetHook installs the lifecycle callback dispatcher. Register callbacks
// before the pool starts processing tasks: the hook set is read without
// synchronization by every dispatch path, so replacing it while tasks are in
// flight is a data race. A nil set disables hook dispatch.
func (p *Pool) SetHook(hooks Hooks) error {
	p.hooks = hooks
	return nil
}

// dispatchHook invokes fn with the pool's hook set and absorbs any panic a
// hooks implementation raises. hook.Hooks already recovers each registered
// callback; this guard additionally keeps a custom implementation that panics
// mid-dispatch from crashing the submitting goroutine, a worker, or Close,
// and from skipping pool bookkeeping such as done().
func (p *Pool) dispatchHook(fn func(h Hooks)) {
	if p.hooks == nil {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			p.getLogger().Printf("hook dispatch panicked: %v\n%s\n", r, Stack(1))
		}
	}()
	fn(p.hooks)
}

// handlePanic reports a task panic that was recovered by the worker's runTask
// defer. When a PanicHandler is configured it takes over; otherwise the
// recovered value and stack trace are written to the pool logger, preserving
// the historical default. A panicking handler is itself recovered and logged
// so it cannot crash the worker goroutine or skip the task-completion hook
// that runTask dispatches afterwards.
func (p *Pool) handlePanic(task Task, recovered any, stack []byte) {
	handler := p.panicHandler
	if handler == nil {
		p.getLogger().Printf("worker exits from panic: %v\n%s\n", recovered, stack)
		return
	}
	defer func() {
		if r := recover(); r != nil {
			p.getLogger().Printf("panic handler panicked: %v\n%s\n", r, Stack(1))
		}
	}()
	handler(task, recovered, stack)
}

// IsClosed reports whether the pool is closed.
// a nil pool is also considered closed.
func (p *Pool) IsClosed() bool {
	if p == nil || atomic.LoadInt32(&p.closed) == 1 {
		return true
	}
	return false
}

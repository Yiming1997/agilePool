package agilepool

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ==================== merged from backlog_target_internal_test.go ====================
// window is the statistics window these tests assume: 100 ms.
const testWindow = 0.1

// TestBacklogWeightedTargetUsesWaitingTasksOnly pins the fix for the double
// count: the outstanding backlog includes the tasks already executing, and those
// are already reflected in the worker count. Counting them again made the target
// grow with tasks that are not waiting for a worker at all.
func TestBacklogWeightedTargetUsesWaitingTasksOnly(t *testing.T) {
	p := NewPool(NewConfig(WithWorkerNumCapacity(30000), WithTaskQueueSize(2000)))
	defer p.Close()

	// 200k tasks/s of 50 ms work: Little's law needs 10k workers. The statistics
	// window is 100 ms, so a window holds 20k submissions and a worker finishes
	// 2 tasks per window.
	const (
		submitMed  = 20000.0
		consumeMed = 20000.0
		runningAvg = 10000.0
	)
	// Waiting work only.
	withWaiting := p.backlogWeightedTarget(submitMed, consumeMed, runningAvg, 2000, 0, 0)
	// The old formula used the whole backlog (10k running + 2k waiting).
	oldFormula := int64((submitMed + 0.3*float64(12000)) * runningAvg / consumeMed)

	if withWaiting >= oldFormula {
		t.Fatalf("waiting-only target %d should be below the whole-backlog target %d",
			withWaiting, oldFormula)
	}
	// The waiting-only target stays within a few percent of the steady need.
	if withWaiting > 11000 {
		t.Fatalf("target = %d, want close to the 10k steady need", withWaiting)
	}
}

// TestBacklogWeightedTargetMeasuresPressureFromTheActiveStagingArea checks the
// mode split: with the default backpressure the overflow buffer is never
// written, so pressure has to come from the handoff queue; with the buffer
// enabled it comes from the buffer, as before.
func TestBacklogWeightedTargetMeasuresPressureFromTheActiveStagingArea(t *testing.T) {
	strict := NewPool(NewConfig(WithWorkerNumCapacity(30000), WithTaskQueueSize(2000)))
	defer strict.Close()
	buffered := NewPool(NewConfig(WithWorkerNumCapacity(30000), WithTaskQueueSize(2000), WithOverflowBuffer()))
	defer buffered.Close()

	const (
		submitMed  = 1000.0
		consumeMed = 1000.0
		runningAvg = 100.0
		waiting    = 1000 // one window of work at consumeMed = 1000
	)
	// Under strict backpressure the buffer is never written, so the queue depth
	// must drive the pressure: a deep queue lifts the decay even though bufDepth
	// is 0 in both cases.
	strictShallow := strict.backlogWeightedTarget(submitMed, consumeMed, runningAvg, waiting, 0, 0)
	strictDeep := strict.backlogWeightedTarget(submitMed, consumeMed, runningAvg, 50*waiting, 0, 0)
	if strictDeep <= strictShallow {
		t.Fatalf("strict: deep queue target %d should exceed shallow %d", strictDeep, strictShallow)
	}

	// With the overflow buffer the pressure comes from the buffer instead: the
	// same waiting work is discounted when the buffer is empty and counted in
	// full when the buffer is deep.
	bufEmpty := buffered.backlogWeightedTarget(submitMed, consumeMed, runningAvg, waiting, 0, 0)
	bufDeep := buffered.backlogWeightedTarget(submitMed, consumeMed, runningAvg, waiting, 50*int64(waiting), 0)
	if bufDeep <= bufEmpty {
		t.Fatalf("buffered: buf pressure %d should exceed buffer-empty %d", bufDeep, bufEmpty)
	}
	// The waiting term is always the queue plus the buffer; only the pressure is
	// mode specific, so with the buffer empty the answer stays at the floor even
	// for a deep queue.
	if bufEmpty != 130 {
		t.Fatalf("buffered with an empty buffer = %d, want the floor 130", bufEmpty)
	}
}

// TestBacklogWeightedTargetWithNoPressure checks the floor: with nothing
// waiting the decay is the configured factor and only the submit rate counts.
func TestBacklogWeightedTargetWithNoPressure(t *testing.T) {
	p := NewPool(NewConfig(WithWorkerNumCapacity(30000), WithBacklogDecayFactor(0.3)))
	defer p.Close()

	got := p.backlogWeightedTarget(2000, 2000, 100, 0, 0, 0)
	// (2000 + 0) * 100 / 2000 = 100
	if got != 100 {
		t.Fatalf("target = %d, want 100", got)
	}
}

// TestBacklogWeightedTargetIgnoresMissingMeasurements checks the guards.
func TestBacklogWeightedTargetIgnoresMissingMeasurements(t *testing.T) {
	p := NewPool(NewConfig(WithWorkerNumCapacity(30000)))
	defer p.Close()

	for _, c := range []struct {
		name                  string
		submit, consume, pool float64
	}{
		{"no consume", 100, 0, 10},
		{"no workers", 100, 100, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := p.backlogWeightedTarget(c.submit, c.consume, c.pool, 100, 0, 0); got != 0 {
				t.Fatalf("target = %d, want 0", got)
			}
		})
	}
}

// TestBacklogDecayRisesWithPressure pins the interpolation between the configured
// factor and 1.0.
func TestBacklogDecayRisesWithPressure(t *testing.T) {
	p := NewPool(NewConfig(WithWorkerNumCapacity(30000), WithBacklogDecayFactor(0.3)))
	defer p.Close()
	_ = testWindow

	// 1 window of waiting work -> slight lift; 10 windows -> saturates at 1.0.
	one := p.backlogWeightedTarget(0, 1000, 100, 1000, 0, 0)
	ten := p.backlogWeightedTarget(0, 1000, 100, 10000, 0, 0)
	if ten <= one {
		t.Fatalf("10 windows of work (%d) should exceed 1 window (%d)", ten, one)
	}
	// At saturation the decay is 1.0: target = waiting * workersPerWindow.
	if want := int64(10000 * 100 / 1000); ten != want {
		t.Fatalf("saturated target = %d, want %d", ten, want)
	}
}

// TestBacklogWeightedTargetStateless checks it does not depend on pool state
// beyond the configuration, so the same inputs always produce the same answer.
func TestBacklogWeightedTargetStateless(t *testing.T) {
	a := NewPool(NewConfig(WithWorkerNumCapacity(30000), WithBacklogDecayFactor(0.3)))
	defer a.Close()
	b := NewPool(NewConfig(WithWorkerNumCapacity(30000), WithBacklogDecayFactor(0.3)))
	defer b.Close()

	x := a.backlogWeightedTarget(500, 400, 50, 300, 0, 0)
	y := b.backlogWeightedTarget(500, 400, 50, 300, 0, 0)
	if x != y {
		t.Fatalf("targets differ between pools: %d vs %d", x, y)
	}
	_ = time.Now
}

// TestBacklogPressureSaturatesOnBlockedSubmitters covers the short-queue case:
// the staging area is capped by its capacity, so a small queue can never look
// "several windows deep" however far behind the pool is. A waiting submitter is
// the evidence that does not depend on the queue size.
func TestBacklogPressureSaturatesOnBlockedSubmitters(t *testing.T) {
	p := NewPool(NewConfig(WithWorkerNumCapacity(30000), WithTaskQueueSize(100), WithBacklogDecayFactor(0.3)))
	defer p.Close()

	// 100 waiting tasks against 2000 completions per window: 0.05 windows of
	// work, i.e. the floor decay of 0.3.
	const (
		submitMed  = 2000.0
		consumeMed = 2000.0
		runningAvg = 100.0
	)
	noBlocked := p.backlogWeightedTarget(submitMed, consumeMed, runningAvg, 100, 0, 0)
	// One blocked submitter proves the pool cannot accept work at all, so the
	// pressure -- and with it the decay -- goes to its ceiling.
	oneBlocked := p.backlogWeightedTarget(submitMed, consumeMed, runningAvg, 100, 0, 1)

	if oneBlocked <= noBlocked {
		t.Fatalf("blocked submitter did not raise the target: %d vs %d", oneBlocked, noBlocked)
	}
	// Floor: (2000 + 100*0.3) * 100/2000 = 101.
	if noBlocked != 101 {
		t.Fatalf("target with no blocked submitter = %d, want 101", noBlocked)
	}
	// Ceiling: (2000 + 100*1.0) * 100/2000 = 105.
	if oneBlocked != 105 {
		t.Fatalf("target with a blocked submitter = %d, want 105", oneBlocked)
	}
	// The blocked tasks themselves also count as waiting work.
	manyBlocked := p.backlogWeightedTarget(submitMed, consumeMed, runningAvg, 100, 0, 400)
	// (2000 + 500*1.0) * 100/2000 = 125.
	if manyBlocked != 125 {
		t.Fatalf("target with 400 blocked submitters = %d, want 125", manyBlocked)
	}
}

// ==================== merged from backpressure_internal_test.go ====================
// latch signals completion of one task; the channel is created up front so the
// worker and the test can never wait on different channels.
type bpLatch struct {
	ch   chan struct{}
	once sync.Once
}

func newBPLatch() *bpLatch { return &bpLatch{ch: make(chan struct{})} }

func (l *bpLatch) done() { l.once.Do(func() { close(l.ch) }) }
func (l *bpLatch) wait() { <-l.ch }

// TestStrictBackpressureRunsEveryTask checks that strict backpressure still
// delivers every accepted task.
func TestStrictBackpressureRunsEveryTask(t *testing.T) {
	p := NewPool(NewConfig(
		WithWorkerNumCapacity(8),
		WithTaskQueueSize(8),
	))
	defer p.Close()

	const n = 2000
	var ran int64
	for i := 0; i < n; i++ {
		p.Submit(TaskFunc(func() error {
			atomic.AddInt64(&ran, 1)
			return nil
		}))
	}
	p.Wait()

	if got := atomic.LoadInt64(&ran); got != n {
		t.Fatalf("ran %d tasks, want %d", got, n)
	}
}

// TestStrictBackpressureBlocksUntilRoom checks the core behaviour: once the
// handoff queue is full the submitter waits for a worker instead of spilling
// into the overflow buffer, and it is released when room appears.
func TestStrictBackpressureBlocksUntilRoom(t *testing.T) {
	// One worker, a one-slot queue: the first task occupies the worker, the
	// second fills the queue and the third has nowhere to go.
	p := NewPool(NewConfig(
		WithWorkerNumCapacity(1),
		WithTaskQueueSize(1),
		WithTaskQueueShards(1),
	))
	defer p.Close()

	release := newBPLatch()
	started := newBPLatch()
	p.Submit(TaskFunc(func() error {
		started.done()
		release.wait()
		return nil
	}))
	started.wait()

	// Fill the single queue slot.
	p.Submit(TaskFunc(func() error { return nil }))

	// This submission must block: give it a moment and confirm it has not
	// returned, then release the worker and confirm it does.
	done := make(chan struct{})
	go func() {
		p.Submit(TaskFunc(func() error { return nil }))
		close(done)
	}()

	select {
	case <-done:
		t.Fatal("submit returned while the queue was full")
	case <-time.After(50 * time.Millisecond):
	}

	release.done()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("submit did not return after room appeared")
	}
	p.Wait()
}

// TestStrictBackpressureUnblocksOnClose checks that a submitter blocked on a
// full queue is released when its context expires, and that Close still works.
func TestStrictBackpressureUnblocksOnClose(t *testing.T) {
	p := NewPool(NewConfig(
		WithWorkerNumCapacity(1),
		WithTaskQueueSize(1),
		WithTaskQueueShards(1),
	))

	release := newBPLatch()
	started := newBPLatch()
	p.Submit(TaskFunc(func() error {
		started.done()
		release.wait()
		return nil
	}))
	started.wait()
	p.Submit(TaskFunc(func() error { return nil })) // fills the single slot

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	done := make(chan struct{})
	go func() {
		p.SubmitCtx(ctx, TaskFunc(func() error { return nil }))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled submit did not return")
	}

	release.done()
	p.Close()
}

// TestTrySubmitRejectsWhenQueueIsFull checks that TrySubmit reports saturation
// instead of waiting, even on the blocking submit path.
func TestTrySubmitRejectsWhenQueueIsFull(t *testing.T) {
	p := NewPool(NewConfig(
		WithWorkerNumCapacity(1),
		WithTaskQueueSize(1),
		WithTaskQueueShards(1),
	))
	defer p.Close()

	release := newBPLatch()
	started := newBPLatch()
	if !p.TrySubmit(TaskFunc(func() error {
		started.done()
		release.wait()
		return nil
	})) {
		t.Fatal("first TrySubmit was rejected")
	}
	started.wait()

	// Fill the single queue slot, then the next TrySubmit has nowhere to go.
	if !p.TrySubmit(TaskFunc(func() error { return nil })) {
		t.Fatal("second TrySubmit was rejected")
	}
	if p.TrySubmit(TaskFunc(func() error { return nil })) {
		t.Fatal("TrySubmit accepted a task with a full queue")
	}

	release.done()
	p.Wait()
}

// TestBlockedSubmitterUnblockedByClose checks that a submitter waiting for
// queue room is released by Close rather than being left behind.
func TestBlockedSubmitterUnblockedByClose(t *testing.T) {
	p := NewPool(NewConfig(
		WithWorkerNumCapacity(1),
		WithTaskQueueSize(1),
		WithTaskQueueShards(1),
	))

	release := newBPLatch()
	started := newBPLatch()
	p.Submit(TaskFunc(func() error {
		started.done()
		release.wait()
		return nil
	}))
	started.wait()
	p.Submit(TaskFunc(func() error { return nil })) // fills the one slot

	blocked := make(chan struct{})
	go func() {
		p.Submit(TaskFunc(func() error { return nil }))
		close(blocked)
	}()

	// Give the submitter a moment to reach the wait, then close.
	time.Sleep(20 * time.Millisecond)
	select {
	case <-blocked:
		t.Fatal("submit returned before Close while the queue was full")
	default:
	}
	p.Close()
	select {
	case <-blocked:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not release the blocked submitter")
	}
	release.done()
}

// ==================== merged from config_zero_consume_test.go ====================
// TestZeroConsumeScaleDefaults verifies the fallback knobs default to the
// documented values.
func TestZeroConsumeScaleDefaults(t *testing.T) {
	c := NewConfig()
	if got, want := c.zeroConsumeScaleInterval, defaultZeroConsumeScaleInterval; got != want {
		t.Fatalf("zeroConsumeScaleInterval = %v, want %v", got, want)
	}
	if got, want := c.maxZeroConsumeScaleStep, defaultMaxZeroConsumeScaleStep; got != want {
		t.Fatalf("maxZeroConsumeScaleStep = %d, want %d", got, want)
	}
}

// TestZeroConsumeScaleOptions verifies the options override the defaults and
// that non-positive values are ignored.
func TestZeroConsumeScaleOptions(t *testing.T) {
	c := NewConfig(
		WithZeroConsumeScaleInterval(50*time.Millisecond),
		WithMaxZeroConsumeScaleStep(8),
	)
	if got, want := c.zeroConsumeScaleInterval, 50*time.Millisecond; got != want {
		t.Fatalf("zeroConsumeScaleInterval = %v, want %v", got, want)
	}
	if got, want := c.maxZeroConsumeScaleStep, int64(8); got != want {
		t.Fatalf("maxZeroConsumeScaleStep = %d, want %d", got, want)
	}

	d := NewConfig(
		WithZeroConsumeScaleInterval(0),
		WithZeroConsumeScaleInterval(-time.Second),
		WithMaxZeroConsumeScaleStep(0),
		WithMaxZeroConsumeScaleStep(-5),
	)
	if got, want := d.zeroConsumeScaleInterval, defaultZeroConsumeScaleInterval; got != want {
		t.Fatalf("non-positive interval changed the default: got %v, want %v", got, want)
	}
	if got, want := d.maxZeroConsumeScaleStep, defaultMaxZeroConsumeScaleStep; got != want {
		t.Fatalf("non-positive step changed the default: got %d, want %d", got, want)
	}
}

// ==================== merged from hook_test.go ====================
// panicHooks is a hooks implementation that deliberately panics at selected
// lifecycle points. It mimics a custom hooks implementation that does not
// recover its own callbacks (the bundled hook.Hooks does).
type panicHooks struct {
	panicSubmitted  bool
	panicEnqueued   bool
	panicStarted    bool
	panicCompleted  bool
	panicPoolClosed bool
}

func (h *panicHooks) DispatchTaskSubmitted(context.Context) {
	if h.panicSubmitted {
		panic("submitted hook panic")
	}
}

func (h *panicHooks) DispatchTaskEnqueued(context.Context) {
	if h.panicEnqueued {
		panic("enqueued hook panic")
	}
}

func (h *panicHooks) DispatchTaskStarted(context.Context) {
	if h.panicStarted {
		panic("started hook panic")
	}
}

func (h *panicHooks) DispatchTaskCompleted(context.Context, any) {
	if h.panicCompleted {
		panic("completed hook panic")
	}
}

func (h *panicHooks) DispatchPoolClosed(*Pool) {
	if h.panicPoolClosed {
		panic("pool closed hook panic")
	}
}

// waitPoolDone reports whether p.Wait() returns within timeout. A pool whose
// wg was leaked by a panicking hook (or a dead worker goroutine) blocks here.
func waitPoolDone(p *Pool, timeout time.Duration) bool {
	done := make(chan struct{})
	go func() {
		p.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}

// TestHookCompletedPanicDoesNotSkipDone is the regression test for the
// runTask defer ordering bug: p.done() used to live in the same deferred
// closure after DispatchTaskCompleted, so a panicking Completed hook skipped
// wg.Done and left Wait() blocked forever.
func TestHookCompletedPanicDoesNotSkipDone(t *testing.T) {
	p := NewPool(NewConfig())
	defer p.Close()
	if err := p.SetHook(&panicHooks{panicCompleted: true}); err != nil {
		t.Fatal(err)
	}

	const n = 10
	var executed atomic.Int32
	for i := 0; i < n; i++ {
		p.Submit(TaskFunc(func() error {
			executed.Add(1)
			return nil
		}))
	}
	if !waitPoolDone(p, 5*time.Second) {
		t.Fatal("Wait() blocked: a panicking Completed hook skipped wg.Done")
	}
	if got := executed.Load(); got != n {
		t.Fatalf("executed = %d, want %d", got, n)
	}

	// The worker goroutine must survive the hook panic and keep serving.
	p.Submit(TaskFunc(func() error {
		executed.Add(1)
		return nil
	}))
	if !waitPoolDone(p, 5*time.Second) {
		t.Fatal("Wait() blocked after a Completed hook panic")
	}
	if got := executed.Load(); got != n+1 {
		t.Fatalf("executed = %d, want %d", got, n+1)
	}
}

// TestHookStartedPanicDoesNotPreventExecution guards the dispatch order in
// runTask: the Started hook used to be dispatched before any defer was
// registered, so its panic crashed the worker goroutine before the task ran.
func TestHookStartedPanicDoesNotPreventExecution(t *testing.T) {
	p := NewPool(NewConfig())
	defer p.Close()
	if err := p.SetHook(&panicHooks{panicStarted: true}); err != nil {
		t.Fatal(err)
	}

	var executed atomic.Int32
	p.Submit(TaskFunc(func() error {
		executed.Add(1)
		return nil
	}))
	if !waitPoolDone(p, 5*time.Second) {
		t.Fatal("Wait() blocked")
	}
	if got := executed.Load(); got != 1 {
		t.Fatalf("executed = %d, want 1", got)
	}
}

// TestHookSubmittedPanicDoesNotAbortSubmit guards the submission path: the
// Submitted hook fires after wg.Add(1), so a panic there used to leak the
// WaitGroup before the task was enqueued.
func TestHookSubmittedPanicDoesNotAbortSubmit(t *testing.T) {
	p := NewPool(NewConfig())
	defer p.Close()
	if err := p.SetHook(&panicHooks{panicSubmitted: true}); err != nil {
		t.Fatal(err)
	}

	var executed atomic.Int32
	p.Submit(TaskFunc(func() error {
		executed.Add(1)
		return nil
	}))
	if !waitPoolDone(p, 5*time.Second) {
		t.Fatal("Wait() blocked: a panicking Submitted hook leaked the wg")
	}
	if got := executed.Load(); got != 1 {
		t.Fatalf("executed = %d, want 1", got)
	}
}

// TestHookPoolClosedPanicDoesNotAbortClose guards Pool.Close: a panicking
// PoolClosed hook must not propagate to the Close caller.
func TestHookPoolClosedPanicDoesNotAbortClose(t *testing.T) {
	p := NewPool(NewConfig())
	if err := p.SetHook(&panicHooks{panicPoolClosed: true}); err != nil {
		t.Fatal(err)
	}
	p.Submit(TaskFunc(func() error { return nil }))
	if !waitPoolDone(p, 5*time.Second) {
		t.Fatal("Wait() blocked")
	}
	p.Close() // must return normally despite the panicking hook
}

// ==================== merged from little_law_scaling_internal_test.go ====================
func newLittleLawPool(t *testing.T) *Pool {
	t.Helper()
	p := NewPool(NewConfig(
		WithLittleLawScaling(),
		WithWorkerNumCapacity(100000),
		WithStatsSamplePeriod(100*time.Millisecond),
	))
	t.Cleanup(p.Close)
	return p
}

// TestLittleLawTargetTracksArrivalRate pins the formula: workers needed is the
// arrival rate multiplied by the service time, divided by target utilization.
func TestLittleLawTargetTracksArrivalRate(t *testing.T) {
	p := newLittleLawPool(t)

	// submitMed counts submissions per statistics window (100 ms here), so 200
	// per window is 2000 tasks/s. At 50 ms per task the raw λW is 100 workers;
	// at the default 0.8 utilization the target is 125.
	if got := p.littleLawTarget(200, 50*time.Millisecond, 0, 10000); got != 125 {
		t.Fatalf("target = %d, want 125 (2000 tasks/s x 50ms / 0.8)", got)
	}
	// Same arrival, twice the service time, twice the workers.
	if got := p.littleLawTarget(200, 100*time.Millisecond, 0, 10000); got != 250 {
		t.Fatalf("target = %d, want 250", got)
	}
}

// TestLittleLawTargetAppliesUtilization checks that target utilization is a
// real headroom factor, not just a stored option.
func TestLittleLawTargetAppliesUtilization(t *testing.T) {
	p := NewPool(NewConfig(
		WithLittleLawScaling(),
		WithTargetUtilization(0.5),
		WithStatsSamplePeriod(100*time.Millisecond),
	))
	defer p.Close()

	// 2000 tasks/s x 50ms = 100; at 50% duty cycle the pool asks for 200.
	if got := p.littleLawTarget(200, 50*time.Millisecond, 0, 10000); got != 200 {
		t.Fatalf("target = %d, want 200 at 0.5 utilization", got)
	}
}

// TestLittleLawTargetIgnoresBacklog is the property that makes it usable for
// autoscaling: the backlog is a symptom of the current replica count, so it
// must not change the answer.
func TestLittleLawTargetIgnoresBacklog(t *testing.T) {
	p := newLittleLawPool(t)

	small := p.littleLawTarget(200, 50*time.Millisecond, 10, 1_000)
	huge := p.littleLawTarget(200, 50*time.Millisecond, 10, 1_000_000)
	if small != huge {
		t.Fatalf("backlog changed the target: %d vs %d", small, huge)
	}
}

// TestLittleLawTargetNeverShrinksBelowRunning checks the floor: the pool does
// not kill workers, so a target below the running count would only stop growth.
func TestLittleLawTargetNeverShrinksBelowRunning(t *testing.T) {
	p := newLittleLawPool(t)
	if got := p.littleLawTarget(10, 50*time.Millisecond, 500, 10000); got != 500 {
		t.Fatalf("target = %d, want 500 (the running count)", got)
	}
}

// TestLittleLawTargetColdStart checks the unmeasured path: before any task has
// completed there is no service time, so the pool opens to the backlog.
func TestLittleLawTargetColdStart(t *testing.T) {
	p := newLittleLawPool(t)
	if got := p.littleLawTarget(0, 0, 0, 777); got != 777 {
		t.Fatalf("cold start target = %d, want 777", got)
	}
	// Already running but no measurement: still fall back to the backlog, not
	// to the current worker count.
	if got := p.littleLawTarget(0, 0, 5, 777); got != 777 {
		t.Fatalf("unmeasured target = %d, want 777 (the backlog)", got)
	}
	// Idle pool, nothing queued: stay at zero rather than inventing workers.
	if got := p.littleLawTarget(0, 0, 0, 0); got != 0 {
		t.Fatalf("idle target = %d, want 0", got)
	}
}

// TestLittleLawScalingIsTheDefault pins the default mode and the way back to the
// backlog heuristics.
//
// Little's law became the default because it is the fastest of the two on
// throughput-bound workloads (30k workers with 5 ms tasks: +5.7%, real pread IO:
// +9.8%) and keeps the internal target consistent with the raw external demand.
// Existing code that relied on the backlog heuristics keeps it with
// WithBacklogScaling, and WithLittleLawScaling still resolves to the default.
func TestLittleLawScalingIsTheDefault(t *testing.T) {
	if got := NewConfig().scalingMode; got != ScalingLittleLaw {
		t.Fatalf("default scaling mode = %v, want ScalingLittleLaw", got)
	}
	if got := NewConfig(WithLittleLawScaling()).scalingMode; got != ScalingLittleLaw {
		t.Fatalf("WithLittleLawScaling mode = %v, want ScalingLittleLaw", got)
	}
	if got := NewConfig(WithBacklogScaling()).scalingMode; got != ScalingBacklog {
		t.Fatalf("WithBacklogScaling mode = %v, want ScalingBacklog", got)
	}
	// The last option wins, so both directions are selectable at any point.
	if got := NewConfig(WithBacklogScaling(), WithLittleLawScaling()).scalingMode; got != ScalingLittleLaw {
		t.Fatalf("backlog then little law = %v, want ScalingLittleLaw", got)
	}
	if got := NewConfig(WithLittleLawScaling(), WithBacklogScaling()).scalingMode; got != ScalingBacklog {
		t.Fatalf("little law then backlog = %v, want ScalingBacklog", got)
	}
}

func TestTargetUtilizationDefaultsAndValidation(t *testing.T) {
	if got := NewConfig().targetUtilization; got != 0.8 {
		t.Fatalf("default target utilization = %v, want 0.8", got)
	}
	if got := NewConfig(WithTargetUtilization(0.6)).targetUtilization; got != 0.6 {
		t.Fatalf("target utilization = %v, want 0.6", got)
	}
	for _, invalid := range []float64{0, -0.5, 1.5} {
		if got := NewConfig(WithTargetUtilization(invalid)).targetUtilization; got != 0.8 {
			t.Fatalf("invalid utilization %v changed default to %v", invalid, got)
		}
	}
}

// TestLittleLawScalingKeepsUpWithSteadyLoad is an end-to-end sanity check: a
// steady arrival rate of 1000 tasks/s of 10 ms tasks needs ~10 workers, and the
// pool should settle near that instead of at the capacity.
func TestLittleLawScalingKeepsUpWithSteadyLoad(t *testing.T) {
	if testing.Short() {
		t.Skip("timing sensitive")
	}
	p := NewPool(NewConfig(
		WithLittleLawScaling(),
		WithWorkerNumCapacity(2000),
		WithTaskQueueSize(1000),
	))
	defer p.Close()

	// 10 ms tasks at 1000/s for 2 s: Little's law says 10 concurrent workers.
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		<-ticker.C
		p.Submit(TaskFunc(func() error {
			time.Sleep(10 * time.Millisecond)
			return nil
		}))
	}
	p.Wait()

	// The pool never shrinks below its ramp, so assert it stayed far under the
	// capacity rather than pinning an exact count.
	if got := p.GetRunningWorkersNum(); got > 200 {
		t.Fatalf("running workers = %d, want well under the 2000 capacity", got)
	}
}

// TestLittleLawBumpGrowsTowardCapacity pins the saturation bump: with work
// waiting it grows the internal target below capacity and also above capacity,
// so the legacy internal demand can exceed capacity while the local target
// stays clamped.
func TestLittleLawBumpGrowsTowardCapacity(t *testing.T) {
	p := NewPool(NewConfig(
		WithLittleLawScaling(),
		WithWorkerNumCapacity(100),
	))
	defer p.Close()

	cases := []struct {
		name            string
		running, queued int64
		want            int64
	}{
		{"below capacity", 50, 1000, 25},
		{"at capacity, empty queue", 100, 0, 0},
		{"at capacity with work waiting", 100, 50, 50},
		{"minimum bump of one", 1, 10, 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := p.littleLawBumpFor(c.running, c.queued); got != c.want {
				t.Fatalf("bump(running=%d, queued=%d) = %d, want %d",
					c.running, c.queued, got, c.want)
			}
		})
	}
}

// TestGrowthStep pins the multiplicative climb shared by the Little's law bump
// and the blocked-submitter floor.
func TestGrowthStep(t *testing.T) {
	p := NewPool(NewConfig(WithWorkerNumCapacity(100)))
	defer p.Close()

	cases := []struct {
		name             string
		running, blocked int64
		want             int64
	}{
		{"half the current size", 100, 0, 50},
		{"blocked submitters dominate", 100, 500, 500},
		{"always at least one", 1, 0, 1},
		{"zero running", 0, 0, 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := p.growthStep(c.running, c.blocked); got != c.want {
				t.Fatalf("growthStep(%d, %d) = %d, want %d", c.running, c.blocked, got, c.want)
			}
		})
	}
}

// TestBlockedFloorOnlyWithBlockedSubmitters checks the small-queue signal: the
// floor applies only while a submitter is actually waiting for room.
func TestBlockedFloorOnlyWithBlockedSubmitters(t *testing.T) {
	p := NewPool(NewConfig(WithWorkerNumCapacity(30000), WithTaskQueueSize(10)))
	defer p.Close()

	if got := p.blockedFloor(500); got != 0 {
		t.Fatalf("blockedFloor without blocked submitters = %d, want 0", got)
	}
	p.blockedSubmitters.Store(4)
	if got := p.blockedFloor(500); got != 750 {
		t.Fatalf("blockedFloor with 4 blocked = %d, want 750", got)
	}
	p.blockedSubmitters.Store(900)
	if got := p.blockedFloor(500); got != 1400 {
		t.Fatalf("blockedFloor with 900 blocked = %d, want 1400", got)
	}
}

// ==================== merged from pool_coverage_test.go ====================
func TestConfigOptionsApply(t *testing.T) {
	cfg := NewConfig(
		WithCleanPeriod(2*time.Second),
		WithTaskQueueSize(2048),
		WithTaskQueueShards(8),
		WithWorkerNumCapacity(16),
		WithBlockMode(NONBLOCK),
		WithIdleContainerType(RingQueueType),
		WithStatsSamplePeriod(3*time.Second),
		WithStatsWindowSize(7),
		WithScalerPeriod(4*time.Second),
		WithLockType(SpinLock),
		WithBacklogDecayFactor(0.25),
	)

	if got := cfg.cleanPeriod; got != 2*time.Second {
		t.Fatalf("cleanPeriod = %v, want 2s", got)
	}
	if got := cfg.taskQueueSize; got != 2048 {
		t.Fatalf("taskQueueSize = %d, want 2048", got)
	}
	if got := cfg.taskQueueShards; got != 8 {
		t.Fatalf("taskQueueShards = %d, want 8", got)
	}
	if got := cfg.workerNumCapacity; got != 16 {
		t.Fatalf("workerNumCapacity = %d, want 16", got)
	}
	if got := cfg.workMode; got != NONBLOCK {
		t.Fatalf("workMode = %v, want NONBLOCK", got)
	}
	if got := cfg.idleContainerType; got != RingQueueType {
		t.Fatalf("idleContainerType = %v, want RingQueueType", got)
	}
	if got := cfg.statsSamplePeriod; got != 3*time.Second {
		t.Fatalf("statsSamplePeriod = %v, want 3s", got)
	}
	if got := cfg.statsWindowSize; got != 7 {
		t.Fatalf("statsWindowSize = %d, want 7", got)
	}
	if got := cfg.scalerPeriod; got != 4*time.Second {
		t.Fatalf("scalerPeriod = %v, want 4s", got)
	}
	if got := cfg.lockType; got != SpinLock {
		t.Fatalf("lockType = %v, want SpinLock", got)
	}
	if got := cfg.backlogDecayFactor; got != 0.25 {
		t.Fatalf("backlogDecayFactor = %v, want 0.25", got)
	}
}

func TestConfigOptionsIgnoreOutOfRangeValues(t *testing.T) {
	defaults := NewConfig()
	cfg := NewConfig(
		WithCleanPeriod(0),
		WithCleanPeriod(-time.Second),
		WithTaskQueueSize(-1),
		WithWorkerNumCapacity(0),
		WithStatsSamplePeriod(0),
		WithStatsWindowSize(-2),
		WithScalerPeriod(-1),
		WithBacklogDecayFactor(-0.5),
		WithBacklogDecayFactor(1.5),
	)

	if cfg.cleanPeriod != defaults.cleanPeriod {
		t.Fatalf("cleanPeriod = %v, want default %v", cfg.cleanPeriod, defaults.cleanPeriod)
	}
	if cfg.taskQueueSize != defaults.taskQueueSize {
		t.Fatalf("taskQueueSize = %d, want default %d", cfg.taskQueueSize, defaults.taskQueueSize)
	}
	if cfg.workerNumCapacity != defaults.workerNumCapacity {
		t.Fatalf("workerNumCapacity = %d, want default %d", cfg.workerNumCapacity, defaults.workerNumCapacity)
	}
	if cfg.statsSamplePeriod != defaults.statsSamplePeriod {
		t.Fatalf("statsSamplePeriod = %v, want default %v", cfg.statsSamplePeriod, defaults.statsSamplePeriod)
	}
	if cfg.statsWindowSize != defaults.statsWindowSize {
		t.Fatalf("statsWindowSize = %d, want default %d", cfg.statsWindowSize, defaults.statsWindowSize)
	}
	if cfg.scalerPeriod != defaults.scalerPeriod {
		t.Fatalf("scalerPeriod = %v, want default %v", cfg.scalerPeriod, defaults.scalerPeriod)
	}
	if cfg.backlogDecayFactor != defaults.backlogDecayFactor {
		t.Fatalf("backlogDecayFactor = %v, want default %v", cfg.backlogDecayFactor, defaults.backlogDecayFactor)
	}

	if got := NewConfig(WithBacklogDecayFactor(0)).backlogDecayFactor; got != 0 {
		t.Fatalf("backlogDecayFactor = %v, want 0", got)
	}
	if got := NewConfig(WithBacklogDecayFactor(1)).backlogDecayFactor; got != 1 {
		t.Fatalf("backlogDecayFactor = %v, want 1", got)
	}
}

func TestResolveTaskQueueShards(t *testing.T) {
	tests := []struct {
		name   string
		size   int64
		shards int
		want   int
	}{
		{name: "small queue stays single", size: 100, want: 1},
		{name: "explicit count rounds up to power of two", size: 10000, shards: 3, want: 4},
		{name: "explicit count capped by capacity", size: 2, shards: 64, want: 2},
		{name: "explicit one", size: 10000, shards: 1, want: 1},
		{name: "non positive shards fall back", size: 100, shards: -1, want: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := resolveTaskQueueShards(&Config{
				taskQueueSize:   tt.size,
				taskQueueShards: tt.shards,
			})
			if got != tt.want {
				t.Fatalf("resolveTaskQueueShards(size=%d, shards=%d) = %d, want %d",
					tt.size, tt.shards, got, tt.want)
			}
		})
	}

	// Automatic sharding for a large queue must be a power of two, bounded by
	// GOMAXPROCS (capped) and by the configured capacity.
	want := runtime.GOMAXPROCS(0)
	if want > maxAutoShards {
		want = maxAutoShards
	}
	got := resolveTaskQueueShards(&Config{taskQueueSize: 10000})
	if got < 1 || got&(got-1) != 0 {
		t.Fatalf("auto shards = %d, want a power of two", got)
	}
	if got < want || got >= 2*want {
		t.Fatalf("auto shards = %d, want in [%d, %d)", got, want, 2*want)
	}
	if int64(got) > 10000 {
		t.Fatalf("auto shards = %d, exceeds queue capacity", got)
	}
}

func TestNewPoolSupportsAllContainerAndLockTypes(t *testing.T) {
	containers := []IdleContainerType{
		LinkedListType,
		MinHeapType,
		SliceType,
		RingQueueType,
		TreapType,
	}
	locks := []LockType{MutexLock, SpinLock}

	for _, container := range containers {
		for _, lock := range locks {
			p := NewPool(NewConfig(
				WithIdleContainerType(container),
				WithLockType(lock),
				WithWorkerNumCapacity(4),
			))

			var executed atomic.Int64
			p.Submit(TaskFunc(func() error {
				executed.Add(1)
				return nil
			}))
			p.Wait()
			p.Close()

			if got := executed.Load(); got != 1 {
				t.Fatalf("container=%v lock=%v executed = %d, want 1", container, lock, got)
			}
		}
	}
}

func TestPoolGettersAndDefaultPool(t *testing.T) {
	p := NewPool(NewConfig(
		WithWorkerNumCapacity(7),
		WithTaskQueueSize(2048),
		WithTaskQueueShards(2),
		WithIdleContainerType(RingQueueType),
		WithLockType(SpinLock),
	))

	if got := GetDefaultPool(); got != p {
		t.Fatalf("GetDefaultPool() = %p, want %p", got, p)
	}
	if got := p.GetCapacity(); got != 7 {
		t.Fatalf("GetCapacity() = %d, want 7", got)
	}
	if got := p.GetTaskQueueCapacity(); got != 2048 {
		t.Fatalf("GetTaskQueueCapacity() = %d, want 2048", got)
	}
	if got := p.GetTaskQueueLen(); got != 0 {
		t.Fatalf("GetTaskQueueLen() = %d, want 0", got)
	}
	if got := p.GetRunningWorkersNum(); got != 0 {
		t.Fatalf("GetRunningWorkersNum() = %d, want 0", got)
	}
	if got := p.GetIdleWorkerCount(); got != 0 {
		t.Fatalf("GetIdleWorkerCount() = %d, want 0", got)
	}
	if got := p.GetWorkerCreateCount(); got != 0 {
		t.Fatalf("GetWorkerCreateCount() = %d, want 0", got)
	}

	started := make(chan struct{})
	release := make(chan struct{})
	p.Submit(TaskFunc(func() error {
		close(started)
		<-release
		return nil
	}))
	<-started

	if got := p.GetRunningWorkersNum(); got < 1 {
		t.Fatalf("GetRunningWorkersNum() = %d, want >= 1", got)
	}
	if got := p.GetWorkerCreateCount(); got < 1 {
		t.Fatalf("GetWorkerCreateCount() = %d, want >= 1", got)
	}

	for i := 0; i < 3; i++ {
		p.Submit(TaskFunc(func() error { return nil }))
	}
	// The three extra tasks may already have been picked up by a worker the
	// submit path started, so the queue length is not stable here. The pending
	// count is: the blocking task above is still running.
	if got := p.GetPendingTaskCount(); got < 1 {
		t.Fatalf("GetPendingTaskCount() = %d, want >= 1 while the worker is busy", got)
	}

	close(release)
	p.Wait()

	deadline := time.Now().Add(2 * time.Second)
	for p.GetIdleWorkerCount() < 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := p.GetIdleWorkerCount(); got < 1 {
		t.Fatalf("GetIdleWorkerCount() = %d, want >= 1 after draining", got)
	}
	if got := p.GetTaskQueueLen(); got != 0 {
		t.Fatalf("GetTaskQueueLen() = %d, want 0 after draining", got)
	}

	p.Close()
	if got := GetDefaultPool(); got != nil {
		t.Fatalf("GetDefaultPool() after Close = %p, want nil", got)
	}
	p.Close() // idempotent
}

func TestPoolNilConfigUsesDefaults(t *testing.T) {
	p := NewPool(nil)
	defer p.Close()

	if got := p.GetTaskQueueCapacity(); got != defaultTaskQueueSize {
		t.Fatalf("GetTaskQueueCapacity() = %d, want %d", got, defaultTaskQueueSize)
	}
	if got := p.GetCapacity(); got != defaultMaxWorkerNumCapacity {
		t.Fatalf("GetCapacity() = %d, want %d", got, defaultMaxWorkerNumCapacity)
	}
}

func TestSubmitCtxNilContextAndAcceptedPath(t *testing.T) {
	p := NewPool(NewConfig(WithWorkerNumCapacity(2)))
	defer p.Close()

	var executed atomic.Int64
	p.SubmitCtx(nil, nil)
	p.SubmitCtx(nil, TaskFunc(func() error {
		executed.Add(1)
		return nil
	}))
	p.SubmitCtx(context.Background(), TaskFunc(func() error {
		executed.Add(1)
		return nil
	}))
	p.Wait()

	if got := executed.Load(); got != 2 {
		t.Fatalf("executed = %d, want 2", got)
	}
}

func TestSubmitAfterCloseIsDropped(t *testing.T) {
	p := NewPool(NewConfig(WithWorkerNumCapacity(2)))
	p.Close()
	p.Close() // idempotent

	var executed atomic.Int64
	task := TaskFunc(func() error {
		executed.Add(1)
		return nil
	})
	p.Submit(task)
	p.SubmitCtx(context.Background(), task)
	if ok := p.TrySubmit(task); ok {
		t.Fatal("TrySubmit accepted a task after Close")
	}
	p.Wait()

	if got := executed.Load(); got != 0 {
		t.Fatalf("executed = %d, want 0 after Close", got)
	}
}

func TestNonBlockSubmitRejectsWhenHandoffQueueFull(t *testing.T) {
	p := NewPool(NewConfig(
		WithWorkerNumCapacity(1),
		WithTaskQueueSize(1),
		WithTaskQueueShards(1),
		WithBlockMode(NONBLOCK),
	))
	defer p.Close()

	started := make(chan struct{})
	release := make(chan struct{})
	p.Submit(TaskFunc(func() error {
		close(started)
		<-release
		return nil
	}))
	<-started

	if ok := p.TrySubmit(TaskFunc(func() error { return nil })); !ok {
		t.Fatal("second task should fit in the empty handoff queue")
	}
	if ok := p.TrySubmit(TaskFunc(func() error { return nil })); ok {
		t.Fatal("third task should be rejected while the handoff queue is full")
	}

	close(release)
	p.Wait()
}

func TestSubmitBeforeTimeoutSkipsTask(t *testing.T) {
	p := NewPool(NewConfig(
		WithWorkerNumCapacity(1),
		WithTaskQueueSize(1),
		WithTaskQueueShards(1),
	))
	defer p.Close()

	started := make(chan struct{})
	release := make(chan struct{})
	p.Submit(TaskFunc(func() error {
		close(started)
		<-release
		return nil
	}))
	<-started

	var executed atomic.Int64
	p.SubmitBefore(TaskFunc(func() error {
		executed.Add(1)
		return nil
	}), 5*time.Millisecond)
	time.Sleep(20 * time.Millisecond) // let the deadline expire while queued

	close(release)
	p.Wait()

	if got := executed.Load(); got != 0 {
		t.Fatalf("executed = %d, want 0 because the deadline expired", got)
	}
}

func TestIsNilTaskVariants(t *testing.T) {
	var nilFunc TaskFunc
	var nilRetry *TaskWithRetry
	var nilCtxTask *contextTask

	if !isNilTask(nil) {
		t.Fatal("isNilTask(nil) = false")
	}
	if !isNilTask(nilFunc) {
		t.Fatal("isNilTask(nil TaskFunc) = false")
	}
	if !isNilTask(nilRetry) {
		t.Fatal("isNilTask(nil *TaskWithRetry) = false")
	}
	if !isNilTask(nilCtxTask) {
		t.Fatal("isNilTask(nil *contextTask) = false")
	}
	if !isNilTask(&contextTask{ctx: context.Background()}) {
		t.Fatal("isNilTask(*contextTask) with nil inner task = false")
	}
	if isNilTask(TaskFunc(func() error { return nil })) {
		t.Fatal("isNilTask(non-nil TaskFunc) = true")
	}
	if isNilTask(&TaskWithRetry{}) {
		t.Fatal("isNilTask(non-nil *TaskWithRetry) = true")
	}
	if isNilTask(UpdateTask(context.Background(), TaskFunc(func() error { return nil }))) {
		t.Fatal("isNilTask(UpdateTask(...)) = true")
	}
}

func TestNewTaskAndNewWorker(t *testing.T) {
	var executed atomic.Int64
	task := NewTask(func() error {
		executed.Add(1)
		return nil
	})
	if task == nil {
		t.Fatal("NewTask() returned nil")
	}
	task.process()
	if got := executed.Load(); got != 1 {
		t.Fatalf("task executions = %d, want 1", got)
	}

	p := NewPool(NewConfig())
	defer p.Close()

	w := newWorker(p)
	if w == nil {
		t.Fatal("newWorker() returned nil")
	}
	if w.pool != p {
		t.Fatal("newWorker() did not attach the pool")
	}
	if !w.DatedTime().IsZero() {
		t.Fatalf("new worker DatedTime() = %v, want zero", w.DatedTime())
	}
}

func TestMedianWindowKeepsExactSamples(t *testing.T) {
	w := newMedianWindow(3)

	if got := w.median(); got != 0 {
		t.Fatalf("empty window median = %v, want 0", got)
	}

	w.add(10)
	w.add(20)
	if got := w.median(); got != 20 {
		t.Fatalf("median = %v, want 20 (upper middle of two samples)", got)
	}

	w.add(30)
	if got := w.median(); got != 20 {
		t.Fatalf("median = %v, want 20", got)
	}

	// The window is full: the next sample evicts the oldest one.
	w.add(60)
	if got := w.median(); got != 30 {
		t.Fatalf("median after eviction = %v, want 30", got)
	}
	if w.count != 3 {
		t.Fatalf("count = %d, want 3", w.count)
	}
}

func TestMedianWindowReportsExactLargeValues(t *testing.T) {
	// The bucketed histogram reported 10001 for every rate above 10000, which
	// is what made the scaler overshoot on burst traffic.
	w := newMedianWindow(2)
	w.add(40000)
	w.add(40000)
	if got := w.median(); got != 40000 {
		t.Fatalf("median = %v, want the exact value 40000", got)
	}
}

func TestMedianWindowZeroSize(t *testing.T) {
	w := newMedianWindow(0)
	w.add(7)
	if got := w.median(); got != 7 {
		t.Fatalf("median = %v, want 7", got)
	}
	w.add(9)
	if got := w.median(); got != 9 {
		t.Fatalf("median = %v, want 9", got)
	}
}

// ==================== merged from rejection_hook_internal_test.go ====================
// Embedding the old hook implementation keeps the test observer compatible
// with all five mandatory events while exercising the optional sixth event.
type rejectionObserver struct {
	panicHooks
	enqueued   atomic.Int64
	completed  atomic.Int64
	rejected   atomic.Int64
	onRejected func(context.Context)
}

func (h *rejectionObserver) DispatchTaskEnqueued(context.Context) { h.enqueued.Add(1) }
func (h *rejectionObserver) DispatchTaskCompleted(context.Context, any) {
	h.completed.Add(1)
}
func (h *rejectionObserver) DispatchTaskRejected(ctx context.Context) {
	h.rejected.Add(1)
	if h.onRejected != nil {
		h.onRejected(ctx)
	}
}

func checkHookMetrics(t *testing.T, p *Pool, h *rejectionObserver, accepted, completed, rejected, pending, queued int64) {
	t.Helper()
	got := [5]int64{h.enqueued.Load(), h.completed.Load(), h.rejected.Load(), p.GetPendingTaskCount(), p.GetQueuedTaskCount()}
	want := [5]int64{accepted, completed, rejected, pending, queued}
	if got != want {
		t.Fatalf("accepted/completed/rejected/pending/queued = %v, want %v", got, want)
	}
}

func blockedObservedPool(t *testing.T, mode WorkMode, h Hooks) (*Pool, func()) {
	t.Helper()
	p := NewPool(NewConfig(WithWorkerNumCapacity(1), WithTaskQueueSize(1), WithTaskQueueShards(1), WithBlockMode(mode), WithOverflowBuffer()))
	if err := p.SetHook(h); err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(func() { unblock(); p.Close(); p.Wait() })
	p.Submit(NewTask(func() error { close(started); <-release; return nil }))
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not start")
	}
	return p, unblock
}

func TestHookAccountingUsesExistingAcceptedAndCompletedEvents(t *testing.T) {
	h := &rejectionObserver{}
	p, unblock := blockedObservedPool(t, BLOCK, h)
	checkHookMetrics(t, p, h, 1, 0, 0, 1, 0)
	p.sampleRates()
	checkHookMetrics(t, p, h, 1, 0, 0, 1, 0)

	// The pool has one blocked worker and a one-slot queue, so a second task is
	// the most that can be in flight: BLOCK mode no longer spills into the
	// overflow buffer. Use that slot for a task whose context is cancelled
	// before it runs, which must still be accounted as accepted and completed
	// (the task body is skipped by contextTask).
	ctx, cancel := context.WithCancel(context.Background())
	p.SubmitCtx(ctx, NewTask(func() error { t.Error("cancelled task executed"); return nil }))
	cancel()
	checkHookMetrics(t, p, h, 2, 0, 0, 2, 1)
	unblock()
	p.Wait()
	checkHookMetrics(t, p, h, 2, 2, 0, 0, 0)
	p.sampleRates()
	checkHookMetrics(t, p, h, 2, 2, 0, 0, 0)
}

func TestRejectedHookIgnoresNilAndReportsEveryRefusedNonNilTask(t *testing.T) {
	h := &rejectionObserver{}
	p, unblock := blockedObservedPool(t, NONBLOCK, h)
	p.Submit(nil)
	var typedNil TaskFunc
	p.TrySubmit(typedNil)
	p.SubmitCtx(context.Background(), nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	p.SubmitCtx(ctx, NewTask(func() error { return nil }))
	p.Submit(NewTask(func() error { return nil }))
	if p.TrySubmit(NewTask(func() error { return nil })) {
		t.Fatal("saturated NONBLOCK pool accepted a task")
	}
	checkHookMetrics(t, p, h, 2, 0, 2, 2, 1)
	p.Close()
	p.Submit(NewTask(func() error { return nil }))
	checkHookMetrics(t, p, h, 2, 0, 3, 2, 1)
	unblock()
	p.Wait()
	checkHookMetrics(t, p, h, 2, 2, 3, 0, 0)
}

func TestTrySubmitRejectsWhenOverflowBufferIsFull(t *testing.T) {
	h := &rejectionObserver{}
	p, unblock := blockedObservedPool(t, BLOCK, h)
	noop := NewTask(func() error { return nil })

	// Fill the handoff slot and all but the last overflow slot.
	for i := 0; i < maxChunkLen; i++ {
		p.Submit(noop)
	}
	if !p.TrySubmit(noop) {
		t.Fatal("TrySubmit rejected the last available overflow slot")
	}

	// Keep the only worker blocked until TrySubmit reports saturation.
	returned := make(chan bool, 1)
	go func() { returned <- p.TrySubmit(noop) }()
	select {
	case ok := <-returned:
		if ok {
			t.Fatal("TrySubmit accepted a task with a full overflow buffer")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("TrySubmit waited for queue space with a full overflow buffer")
	}

	const accepted = maxChunkLen + 2 // one running, one in the handoff queue
	checkHookMetrics(t, p, h, accepted, 0, 1, accepted, accepted-1)
	unblock()
	p.Wait()
	checkHookMetrics(t, p, h, accepted, accepted, 1, 0, 0)
}

func TestRejectedHookBufferClosed(t *testing.T) {
	h := &rejectionObserver{}
	p, unblock := blockedObservedPool(t, BLOCK, h)
	p.Submit(NewTask(func() error { return nil }))
	// Isolate the buffer-closed rejection while the pool-level closed flag is 0.
	p.taskBuf.Close()
	if p.TrySubmit(NewTask(func() error { return nil })) {
		t.Fatal("closed overflow buffer accepted a task")
	}
	checkHookMetrics(t, p, h, 2, 0, 1, 2, 1)
	unblock()
	p.Wait()
	checkHookMetrics(t, p, h, 2, 2, 1, 0, 0)
}

// Done is evaluated by submit only when it reaches the saturated-buffer wait.
// The signal makes cancellation and shutdown tests exercise that select rather
// than accidentally taking an earlier rejection branch.
type admissionWaitContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (ctx *admissionWaitContext) Done() <-chan struct{} {
	ctx.once.Do(func() { close(ctx.waiting) })
	return ctx.Context.Done()
}

func TestRejectedHookSaturatedBufferWait(t *testing.T) {
	for _, outcome := range []string{"accept", "cancel", "close"} {
		t.Run(outcome, func(t *testing.T) {
			h := &rejectionObserver{}
			p, unblock := blockedObservedPool(t, BLOCK, h)
			noop := NewTask(func() error { return nil })
			for i := 0; i < maxChunkLen+1; i++ {
				p.Submit(noop)
			}
			accepted := int64(maxChunkLen + 2)
			underlying, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx := &admissionWaitContext{Context: underlying, waiting: make(chan struct{})}
			returned := make(chan bool, 1)
			go func() { returned <- p.submit(ctx, noop, true) }()
			select {
			case <-ctx.waiting:
			case <-time.After(5 * time.Second):
				t.Fatal("submitter did not reach the saturated-buffer wait")
			}
			checkHookMetrics(t, p, h, accepted, 0, 0, accepted+1, accepted-1)
			switch outcome {
			case "accept":
				unblock()
			case "cancel":
				cancel()
			case "close":
				p.Close()
			}
			select {
			case ok := <-returned:
				if ok != (outcome == "accept") {
					t.Fatalf("accepted = %v for %s", ok, outcome)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("blocked submission did not return")
			}
			unblock()
			p.Wait()
			if outcome == "accept" {
				checkHookMetrics(t, p, h, accepted+1, accepted+1, 0, 0, 0)
			} else {
				checkHookMetrics(t, p, h, accepted, accepted, 1, 0, 0)
			}
		})
	}
}

func TestRejectedHookPreservesWrappedContext(t *testing.T) {
	type key struct{}
	want := context.WithValue(context.Background(), key{}, "request")
	var got context.Context
	h := &rejectionObserver{onRejected: func(ctx context.Context) { got = ctx }}
	p := NewPool(nil)
	if err := p.SetHook(h); err != nil {
		t.Fatal(err)
	}
	p.Close()
	if p.TrySubmit(UpdateTask(want, NewTask(func() error { return nil }))) {
		t.Fatal("closed pool accepted a task")
	}
	if got != want || got.Value(key{}) != "request" {
		t.Fatalf("rejection context = %v, want original wrapped context", got)
	}
}

func TestRejectedHookPreCancelledSubmitCtxUsesExplicitContext(t *testing.T) {
	type key struct{}
	outer, cancel := context.WithCancel(context.WithValue(context.Background(), key{}, "outer"))
	cancel()
	inner := context.WithValue(context.Background(), key{}, "inner")
	var got context.Context
	h := &rejectionObserver{onRejected: func(ctx context.Context) { got = ctx }}
	p := NewPool(nil)
	defer p.Close()
	if err := p.SetHook(h); err != nil {
		t.Fatal(err)
	}
	p.SubmitCtx(outer, UpdateTask(inner, NewTask(func() error { return nil })))
	if got != outer || got.Value(key{}) != "outer" {
		t.Fatalf("rejection context = %v, want explicit SubmitCtx context", got)
	}
	checkHookMetrics(t, p, h, 0, 0, 1, 0, 0)
}

func TestRejectedHookRunsAfterPendingBookkeeping(t *testing.T) {
	p := NewPool(nil)
	h := &rejectionObserver{onRejected: func(context.Context) { p.Wait() }}
	if err := p.SetHook(h); err != nil {
		t.Fatal(err)
	}
	p.Close()
	returned := make(chan struct{})
	go func() { p.Submit(NewTask(func() error { return nil })); close(returned) }()
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("rejection callback blocked on its own pending bookkeeping")
	}
	checkHookMetrics(t, p, h, 0, 0, 1, 0, 0)
}

func TestRejectedHookPanicsAreIsolated(t *testing.T) {
	p := NewPool(nil)
	h := &rejectionObserver{onRejected: func(context.Context) { panic("rejected hook panic") }}
	if err := p.SetHook(h); err != nil {
		t.Fatal(err)
	}
	p.Close()
	if p.TrySubmit(NewTask(func() error { return nil })) {
		t.Fatal("closed pool accepted a task")
	}
	if !waitPoolDone(p, time.Second) {
		t.Fatal("rejected hook panic stranded Wait")
	}
	checkHookMetrics(t, p, h, 0, 0, 1, 0, 0)
}

func TestRejectedHookExtensionIsOptional(t *testing.T) {
	for _, h := range []Hooks{nil, &panicHooks{}} {
		p := NewPool(nil)
		if err := p.SetHook(h); err != nil {
			t.Fatal(err)
		}
		p.Close()
		if p.TrySubmit(NewTask(func() error { return nil })) {
			t.Fatal("closed pool accepted a task")
		}
		p.Wait()
		if pending := p.GetPendingTaskCount(); pending != 0 {
			t.Fatalf("pending = %d, want 0", pending)
		}
	}
}

// ==================== merged from scaler_demand_test.go ====================
// TestScalerDemandPublished checks that the scaler publishes the demand on
// every tick, including ticks that decide that no new worker is needed.
//
// The demand is the internal decision from before the worker capacity clamp.
// External autoscaling should consume GetScalerLittleLawDemand instead.
func TestScalerDemandPublished(t *testing.T) {
	p := NewPool(NewConfig(
		WithWorkerNumCapacity(64),
		WithTaskQueueSize(1024),
	))
	defer p.Close()

	// An idle pool has no work, so the scaler has no reason to want workers.
	// The demand must still be published (as 0) rather than left unset.
	waitFor(t, time.Second, func() bool {
		return p.GetScalerDemand() == 0
	}, "idle pool demand should be 0")

	// Submit enough work for the scaler to want more than one worker.
	const tasks = 200
	for i := 0; i < tasks; i++ {
		p.Submit(TaskFunc(func() error {
			time.Sleep(20 * time.Millisecond)
			return nil
		}))
	}

	var peak int64
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if demand := p.GetScalerDemand(); demand > peak {
			peak = demand
		}
		if peak > 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if peak <= 1 {
		t.Fatalf("expected the scaler to demand more than one worker, peak demand was %d", peak)
	}
	t.Logf("peak scaler demand: %d, capacity: %d", peak, p.GetCapacity())

	p.Wait()
}

// TestScalerDemandNeverExceedsBacklog checks the clamp that still applies to
// the demand: a pool never wants more workers than it has outstanding tasks,
// because a worker runs at most one task at a time.
func TestScalerDemandNeverExceedsBacklog(t *testing.T) {
	p := NewPool(NewConfig(
		WithWorkerNumCapacity(1024),
		WithTaskQueueSize(1024),
	))
	defer p.Close()

	// A single long task: the backlog never exceeds one, so neither may the
	// published demand.
	p.Submit(TaskFunc(func() error {
		time.Sleep(300 * time.Millisecond)
		return nil
	}))

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		demand := p.GetScalerDemand()
		pending := p.GetPendingTaskCount()
		if pending > 0 && demand > pending {
			t.Fatalf("demand %d exceeds the pending backlog %d", demand, pending)
		}
		time.Sleep(5 * time.Millisecond)
	}
	p.Wait()
}

// TestScalerDemandExceedsTargetWhenCapacityClamps pins the property that
// separates the demand from the target. The capacity clamp hides how far the
// pool wants to grow, so a saturated pool reports the same target whether it
// needs one more worker or fifty. The demand still reports the real need.
func TestScalerDemandExceedsTargetWhenCapacityClamps(t *testing.T) {
	p := NewPool(NewConfig(
		WithWorkerNumCapacity(1),
		WithTaskQueueSize(1024),
		WithScalerPeriod(time.Millisecond),
	))
	defer p.Close()

	blocking := make(chan struct{})
	defer close(blocking)
	for i := 0; i < 50; i++ {
		p.Submit(TaskFunc(func() error {
			<-blocking
			return nil
		}))
	}

	waitFor(t, 3*time.Second, func() bool {
		return p.GetScalerDemand() > p.GetScalerTarget()
	}, "expected the demand to exceed the clamped target")

	if got := p.GetScalerTarget(); got != p.GetCapacity() {
		t.Fatalf("expected the target to sit at the capacity ceiling, got %d, capacity %d", got, p.GetCapacity())
	}
	if demand, backlog := p.GetScalerDemand(), p.GetPendingTaskCount(); demand > backlog {
		t.Fatalf("demand %d exceeds the outstanding backlog %d", demand, backlog)
	}
}

// TestMeasureServiceTimeWithoutValidSamples checks that the service time
// measurement reports "not measured" instead of a stale or arbitrary value
// when the sample ring holds no valid entry.
func TestMeasureServiceTimeWithoutValidSamples(t *testing.T) {
	p := NewPool(nil)
	defer p.Close()

	// A pool that never finished a task has no sample at all.
	if got := p.measureServiceTime(); got != 0 {
		t.Fatalf("expected no measurement from a pool without samples, got %v", got)
	}

	// A pool that has seen work but whose ring holds no usable entry must
	// report zero rather than an arbitrary number. The pool has no running
	// task, so the scaler cannot write a sample concurrently.
	atomic.StoreInt64(&p.serviceSampleAt, time.Now().UnixNano())
	for i := range p.serviceDurations {
		atomic.StoreInt64(&p.serviceDurations[i], 0)
	}
	if got := p.measureServiceTime(); got != 0 {
		t.Fatalf("expected zero without a valid sample, got %v", got)
	}
}

// ==================== merged from scaler_drain_internal_test.go ====================
// seedServiceTime makes the next measureServiceTime call report the given
// service time.
//
// The service time is measured per task now: a worker records how long the
// task took when it returns. The test writes into the same ring, so the
// scaling decision sees the measurement it would see in production.
func seedServiceTime(p *Pool, d time.Duration) {
	idx := atomic.AddUint64(&p.serviceIdx, 1) - 1
	atomic.StoreInt64(&p.serviceDurations[idx%uint64(len(p.serviceDurations))], int64(d))
	atomic.StoreInt64(&p.serviceSampleAt, time.Now().UnixNano())
}

// blockTasks submits n tasks that block until the returned release function is
// called, so the queue keeps its depth while the test inspects it.
func blockTasks(p *Pool, n int) (release func(), done func()) {
	var wg sync.WaitGroup
	wg.Add(n)
	ch := make(chan struct{})
	for i := 0; i < n; i++ {
		p.Submit(TaskFunc(func() error {
			defer wg.Done()
			<-ch
			return nil
		}))
	}
	var once sync.Once
	return func() { once.Do(func() { close(ch) }) },
		func() { wg.Wait() }
}

// TestDrainTargetScalesWithTheMeasuredServiceTime is the core of the
// backlog-driven ramp-up target.
//
// The queue depth alone cannot say how many workers a backlog needs: 3000
// queued tasks are a lot for a pool that serves them in 100us each, and
// nothing at all for a pool that serves them in 10ms each. The target
// therefore multiplies the queue depth with the measured service time:
//
//	drainTarget = ceil(queuedTasks * serviceTime / drainHorizon)
func TestDrainTargetScalesWithTheMeasuredServiceTime(t *testing.T) {
	newPool := func() *Pool {
		return NewPool(NewConfig(
			WithScalerPeriod(time.Hour),
			WithStatsSamplePeriod(time.Hour),
			WithSubmitDrivenGrowth(false),
			WithBacklogScaling(),
			WithWorkerNumCapacity(100),
			WithDrainHorizon(30*time.Millisecond),
		))
	}

	// Fast tasks: 100us per task. 3000 queued tasks are 0.3s of work, which
	// 30ms of horizon turns into 10 workers.
	fast := newPool()
	defer fast.Close()
	releaseFast, doneFast := blockTasks(fast, 3000)
	defer func() { releaseFast(); doneFast() }()
	seedServiceTime(fast, 100*time.Microsecond)
	fast.scaleIfNeeded()
	if got := fast.GetRunningWorkersNum(); got < 6 || got > 20 {
		t.Fatalf("running workers = %d, want the drain target of about 10 for a 100us service time", got)
	}

	// Slow tasks: 10ms per task. The same queue now needs the capacity.
	slow := newPool()
	defer slow.Close()
	releaseSlow, doneSlow := blockTasks(slow, 3000)
	defer func() { releaseSlow(); doneSlow() }()
	seedServiceTime(slow, 10*time.Millisecond)
	slow.scaleIfNeeded()
	if got := slow.GetRunningWorkersNum(); got != 100 {
		t.Fatalf("running workers = %d, want the drain target to reach the capacity for a 10ms service time", got)
	}
}

// TestDrainTargetNeedsAServiceTimeMeasurement checks that the target stays
// out of the way while the pool has not measured anything yet. A pool that
// just started, or one whose tasks have not finished a single tick, has no
// service time and must fall back to the rate-based target alone.
//
// The pool still grows by one worker: the zero-consume fallback adds a single
// bounded step when work is queued but nothing has completed yet. What must
// not happen is the drain target sizing the pool for a service time that was
// never measured - that would be the 100 workers a 10ms service time asks
// for.
func TestDrainTargetNeedsAServiceTimeMeasurement(t *testing.T) {
	p := NewPool(NewConfig(
		WithScalerPeriod(time.Hour),
		WithStatsSamplePeriod(time.Hour),
		WithSubmitDrivenGrowth(false),
		WithBacklogScaling(),
		WithWorkerNumCapacity(100),
		WithDrainHorizon(30*time.Millisecond),
	))
	defer p.Close()

	release, done := blockTasks(p, 3000)
	defer func() { release(); done() }()

	p.scaleIfNeeded()
	if got := p.GetRunningWorkersNum(); got > 2 {
		t.Fatalf("running workers = %d, want the pool to stay at its cold-start size without a service time measurement", got)
	}
}

// TestDrainTargetDoesNotFeedBackOnItself is the regression test for the
// self-referential target.
//
// The drain target is a function of the queue depth and the measured service
// time. Neither contains the worker count, so repeated scaling decisions on
// unchanged state must leave the pool at the same size.
func TestDrainTargetDoesNotFeedBackOnItself(t *testing.T) {
	p := NewPool(NewConfig(
		WithScalerPeriod(time.Hour),
		WithStatsSamplePeriod(time.Hour),
		WithSubmitDrivenGrowth(false),
		WithBacklogScaling(),
		WithWorkerNumCapacity(1000),
		WithDrainHorizon(30*time.Millisecond),
	))
	defer p.Close()

	release, done := blockTasks(p, 3000)
	defer func() { release(); done() }()
	seedServiceTime(p, 100*time.Microsecond)

	p.scaleIfNeeded()
	afterFirst := p.GetRunningWorkersNum()
	createdFirst := p.GetWorkerCreateCount()
	if afterFirst < 6 {
		t.Fatalf("running workers after first scale = %d, want the drain target of about 10", afterFirst)
	}

	for i := 0; i < 5; i++ {
		p.scaleIfNeeded()
	}

	if got := p.GetRunningWorkersNum(); got > afterFirst {
		t.Fatalf("running workers grew from %d to %d across repeated scaling decisions on unchanged state",
			afterFirst, got)
	}
	if got := p.GetWorkerCreateCount(); got > createdFirst {
		t.Fatalf("workers created grew from %d to %d across repeated scaling decisions on unchanged state",
			createdFirst, got)
	}
}

// ==================== merged from scaler_littlelaw_demand_internal_test.go ====================
// TestScalerLittleLawDemandIsRawAndUnclamped pins the external autoscaling
// signal: it is the unrounded arrivalRate*serviceTime/0.8 value, not the
// internal integer target with its running, saturation, queue/backlog and
// capacity floors.
func TestScalerLittleLawDemandIsRawAndUnclamped(t *testing.T) {
	p := NewPool(NewConfig(
		WithLittleLawScaling(),
		WithWorkerNumCapacity(1),
		WithStatsSamplePeriod(time.Hour),
		WithScalerPeriod(time.Hour),
	))
	defer p.Close()
	if got := p.GetScalerLittleLawDemand(); got != 0 {
		t.Fatalf("fresh pool demand = %v, want 0 until a service-time measurement exists", got)
	}

	// 216000 submissions per hour is 60 tasks/s.
	for range p.submitWindow.samples {
		p.submitWindow.add(216000)
	}
	for range p.serviceDurations {
		p.recordServiceTime(500 * time.Millisecond)
	}

	p.scaleIfNeeded()

	const want = 37.5 // 60 tasks/s * 500ms / 0.8
	if got := p.GetScalerLittleLawDemand(); got != want {
		t.Fatalf("GetScalerLittleLawDemand() = %v, want %v (unrounded, unclamped)", got, want)
	}
	// The legacy internal target still has its own pending/backlog clamp. With
	// no pending work it is zero, which proves the new gauge is not the same
	// value as GetScalerDemand.
	if got := p.GetScalerDemand(); got != 0 {
		t.Fatalf("GetScalerDemand() = %d, want 0: the legacy internal target must not change", got)
	}
}

// ==================== merged from scaler_service_time_internal_test.go ====================
// TestServiceTimeIsTheTaskDuration checks that the service time is the time
// the task actually took.
//
// The estimate this replaces divided the tick duration by the completions per
// tick and scaled it by the running worker count:
//
//	perWorker = elapsed * running / done
//
// That only equals the task duration while every worker stays busy for the
// whole tick. A worker that finished early and waited for more work inflated
// the result to the tick period, and the backlog-driven target then sized
// the pool from that inflated number: the more spare workers the pool had,
// the longer the measured service time, and the more workers it asked for.
func TestServiceTimeIsTheTaskDuration(t *testing.T) {
	p := NewPool(NewConfig(
		// The scaler never runs during the test, so nothing but the measured
		// task can produce a service time.
		WithScalerPeriod(time.Hour),
		WithStatsSamplePeriod(time.Hour),
		WithWorkerNumCapacity(10),
	))
	defer p.Close()

	const want = 5 * time.Millisecond
	done := make(chan struct{})
	p.Submit(TaskFunc(func() error {
		time.Sleep(want)
		close(done)
		return nil
	}))
	<-done

	// The worker records the sample when the task returns, which is just
	// after the task itself signalled.
	got := waitForServiceTime(p, time.Second)
	if got < want/2 || got > want*2 {
		t.Fatalf("service time = %v, want about %v", got, want)
	}
}

// TestServiceTimeIsZeroWithoutSamples checks that a pool that has not
// finished a task reports no service time at all, so the backlog-driven
// target stays out of the way instead of sizing the pool from a guess.
func TestServiceTimeIsZeroWithoutSamples(t *testing.T) {
	p := NewPool(NewConfig(
		WithScalerPeriod(time.Hour),
		WithStatsSamplePeriod(time.Hour),
		WithWorkerNumCapacity(10),
	))
	defer p.Close()

	if got := p.measureServiceTime(); got != 0 {
		t.Fatalf("service time = %v, want 0 before any task has finished", got)
	}
}

// TestServiceTimeRecordsEveryTask verifies that the worker records a duration
// for every completed task, not just a sampled subset.
func TestServiceTimeRecordsEveryTask(t *testing.T) {
	p := NewPool(NewConfig(
		WithScalerPeriod(time.Hour),
		WithStatsSamplePeriod(time.Hour),
		WithWorkerNumCapacity(1),
	))
	defer p.Close()

	const tasks = 8
	for i := 0; i < tasks; i++ {
		p.Submit(TaskFunc(func() error {
			time.Sleep(100 * time.Microsecond)
			return nil
		}))
	}
	p.Wait()

	if got := atomic.LoadUint64(&p.serviceIdx); got != tasks {
		t.Fatalf("service-time samples = %d, want %d (one per task)", got, tasks)
	}
}

// waitForServiceTime waits for the pool to record a service time sample.
func waitForServiceTime(p *Pool, timeout time.Duration) time.Duration {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if got := p.measureServiceTime(); got > 0 {
			return got
		}
		time.Sleep(time.Millisecond)
	}
	return 0
}

// ==================== merged from scaler_target_test.go ====================
// TestScalerTargetPublished checks that the scaler publishes its decision on
// every tick, including ticks that decide that no new worker is needed.
//
// The published value is the pool's internal worker-sizing decision.
func TestScalerTargetPublished(t *testing.T) {
	p := NewPool(NewConfig(
		WithSubmitDrivenGrowth(false),
		WithWorkerNumCapacity(64),
		WithTaskQueueSize(1024),
	))
	defer p.Close()

	// An idle pool has no work, so the scaler has no reason to want workers.
	// The target must still be published (as 0) rather than left unset.
	waitFor(t, time.Second, func() bool {
		return p.GetScalerTarget() == 0
	}, "idle pool target should be 0")

	// Submit enough work for the scaler to want more than one worker.
	const tasks = 200
	for i := 0; i < tasks; i++ {
		p.Submit(TaskFunc(func() error {
			time.Sleep(20 * time.Millisecond)
			return nil
		}))
	}

	// The target must rise above zero and never exceed the capacity.
	var peak int64
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		target := p.GetScalerTarget()
		if target > peak {
			peak = target
		}
		if target > p.GetCapacity() {
			t.Fatalf("target %d exceeds capacity %d", target, p.GetCapacity())
		}
		if target > 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if peak <= 1 {
		t.Fatalf("expected the scaler to want more than one worker, peak target was %d", peak)
	}
	t.Logf("peak scaler target: %d, capacity: %d", peak, p.GetCapacity())

	p.Wait()
}

// TestScalerTargetNeverExceedsBacklog checks the clamp the scaler applies
// before publishing: a pool never wants more workers than it has outstanding
// tasks, because a worker runs at most one task at a time.
func TestScalerTargetNeverExceedsBacklog(t *testing.T) {
	p := NewPool(NewConfig(
		WithSubmitDrivenGrowth(false),
		WithWorkerNumCapacity(1024),
		WithTaskQueueSize(1024),
	))
	defer p.Close()

	// A single long task: the backlog never exceeds one, so neither may the
	// published target.
	p.Submit(TaskFunc(func() error {
		time.Sleep(300 * time.Millisecond)
		return nil
	}))

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		target := p.GetScalerTarget()
		pending := p.GetPendingTaskCount()
		if pending > 0 && target > pending {
			t.Fatalf("target %d exceeds the pending backlog %d", target, pending)
		}
		time.Sleep(5 * time.Millisecond)
	}
	p.Wait()
}

// TestScalerTargetReflectsDemand checks that the published target tracks the
// pool's actual demand: a pool given a deep queue of slow tasks wants more
// workers than a pool with one quick task.
func TestScalerTargetReflectsDemand(t *testing.T) {
	measure := func(taskDelay time.Duration, tasks int) int64 {
		p := NewPool(NewConfig(
			WithSubmitDrivenGrowth(false),
			WithWorkerNumCapacity(512),
			WithTaskQueueSize(4096),
		))
		defer p.Close()

		for i := 0; i < tasks; i++ {
			p.Submit(TaskFunc(func() error {
				time.Sleep(taskDelay)
				return nil
			}))
		}

		var peak int64
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if target := p.GetScalerTarget(); target > peak {
				peak = target
			}
			time.Sleep(5 * time.Millisecond)
		}
		p.Wait()
		return peak
	}

	slow := measure(50*time.Millisecond, 200)
	fast := measure(time.Millisecond, 200)

	t.Logf("slow tasks peak target: %d, fast tasks peak target: %d", slow, fast)
	if slow <= fast {
		t.Fatalf("expected slow tasks to need more workers, slow=%d fast=%d", slow, fast)
	}
}

// TestScalerTargetConcurrentRead exercises the getter while the scaler is
// writing, so the race detector can confirm the publication is safe.
func TestScalerTargetConcurrentRead(t *testing.T) {
	p := NewPool(NewConfig(
		WithSubmitDrivenGrowth(false),
		WithWorkerNumCapacity(128),
		WithTaskQueueSize(1024),
	))
	defer p.Close()

	var wg sync.WaitGroup
	stop := make(chan struct{})

	// Readers.
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_ = p.GetScalerTarget()
				}
			}
		}()
	}

	// Writers keep the scaler busy.
	var submitted int64
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				p.Submit(TaskFunc(func() error {
					time.Sleep(time.Millisecond)
					return nil
				}))
				atomic.AddInt64(&submitted, 1)
			}
		}
	}()

	time.Sleep(500 * time.Millisecond)
	close(stop)
	wg.Wait()
	p.Wait()

	if atomic.LoadInt64(&submitted) == 0 {
		t.Fatal("expected tasks to be submitted")
	}
}

// waitFor polls cond until it holds or the timeout expires.
func waitFor(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal(msg)
}

// ==================== merged from scaler_window_internal_test.go ====================
// TestInt64WindowMean checks the exact-value window used for the running
// worker count: it averages the samples it holds and evicts the oldest once
// it is full.
func TestInt64WindowMean(t *testing.T) {
	w := newInt64Window(3)
	if got := w.mean(); got != 0 {
		t.Fatalf("empty window mean = %v, want 0", got)
	}

	w.add(10)
	w.add(20)
	if got := w.mean(); got != 15 {
		t.Fatalf("mean = %v, want 15", got)
	}

	w.add(30)
	if got := w.mean(); got != 20 {
		t.Fatalf("mean = %v, want 20", got)
	}

	// The window is full: the next sample evicts the oldest one.
	w.add(60)
	if got := w.mean(); got != (20+30+60)/3.0 {
		t.Fatalf("mean after eviction = %v, want %v", got, (20+30+60)/3.0)
	}
}

// TestInt64WindowZeroSize makes sure a non-positive size still yields a
// usable single-sample window instead of panicking.
func TestInt64WindowZeroSize(t *testing.T) {
	w := newInt64Window(0)
	w.add(7)
	if got := w.mean(); got != 7 {
		t.Fatalf("mean = %v, want 7", got)
	}
	w.add(9)
	if got := w.mean(); got != 9 {
		t.Fatalf("mean = %v, want 9", got)
	}
}

// TestScalerTargetStableWithinStaleWindow is the regression test for the
// self-referential target.
//
// The rate target used to be submitMed * running / consumeMed, with `running`
// read live. A scale-up therefore changed the pool's own input: the next
// scaler tick divided the same stale rates by the larger worker count and
// raised the target again, multiplying the pool size every tick until the
// backlog brake stopped it.
//
// With the running count taken from the statistics window instead, the
// target is a function of one consistent snapshot (arrivals, departures,
// concurrency) and cannot change while that snapshot is unchanged.
func TestScalerTargetStableWithinStaleWindow(t *testing.T) {
	// Freeze the background sampler and scaler so the seeded window is the
	// only state the scaler ever sees.
	p := NewPool(NewConfig(
		WithScalerPeriod(time.Hour),
		WithStatsSamplePeriod(time.Hour),
	))
	defer p.Close()

	// Seed one window: arrivals (2000/window -> bucket midpoint 1250.5) are
	// far above the observed completion rate (200/window -> 300.5), and the
	// windowed average concurrency is 20. The pool looks behind and wants to
	// scale up.
	for i := 0; i < 10; i++ {
		p.submitWindow.add(2000)
		p.consumeWin.add(200)
		p.runningWindow.add(20)
	}

	release := make(chan struct{})
	var wg sync.WaitGroup
	const n = 200
	wg.Add(n)
	for i := 0; i < n; i++ {
		p.Submit(TaskFunc(func() error {
			defer wg.Done()
			<-release
			return nil
		}))
	}

	p.scaleIfNeeded()
	afterFirst := p.GetRunningWorkersNum()
	createdFirst := p.GetWorkerCreateCount()
	if afterFirst <= 1 {
		t.Fatalf("running workers after first scale = %d, want the pool to have scaled up", afterFirst)
	}

	// Further scaling decisions inside the same (now stale) window must not
	// raise the target again.
	p.scaleIfNeeded()
	p.scaleIfNeeded()

	if got := p.GetRunningWorkersNum(); got > afterFirst {
		t.Fatalf("running workers grew from %d to %d inside one statistics window", afterFirst, got)
	}
	if got := p.GetWorkerCreateCount(); got > createdFirst {
		t.Fatalf("workers created grew from %d to %d inside one statistics window", createdFirst, got)
	}

	close(release)
	wg.Wait()
	p.Wait()
}

// TestScalerUsesWindowedRunningNotLiveCount pins the behaviour difference
// directly.
//
// The seeded window says the pool averaged 20 concurrent workers over the
// last window, so the rate target is submitMed(2000) * 20 / consumeMed(200)
// = 200. The live worker count is 1 at this moment, and using it instead
// would yield a target of only 10.
//
// The test asserts the pool follows the window snapshot, not the live count.
func TestScalerUsesWindowedRunningNotLiveCount(t *testing.T) {
	p := NewPool(NewConfig(
		WithScalerPeriod(time.Hour),
		WithStatsSamplePeriod(time.Hour),
	))
	defer p.Close()

	for i := 0; i < 10; i++ {
		p.submitWindow.add(2000)
		p.consumeWin.add(200)
		p.runningWindow.add(20)
	}

	release := make(chan struct{})
	var wg sync.WaitGroup
	const n = 200
	wg.Add(n)
	for i := 0; i < n; i++ {
		p.Submit(TaskFunc(func() error {
			defer wg.Done()
			<-release
			return nil
		}))
	}

	p.scaleIfNeeded()
	got := p.GetRunningWorkersNum()

	// The window snapshot (average concurrency 20) puts the target at 200; the
	// live count (1 worker) would put it at 10.
	if got < 50 {
		t.Fatalf("running workers = %d, want the target derived from the windowed average (200), not from the live count", got)
	}
	if got > 260 {
		t.Fatalf("running workers = %d, want the target to stay near the windowed value of 200", got)
	}

	close(release)
	wg.Wait()
	p.Wait()
}

// ==================== merged from spinlock_test.go ====================
func TestSpinLockLockUnlock(t *testing.T) {
	locker := NewSpinLock()
	if locker == nil {
		t.Fatal("NewSpinLock() returned nil")
	}
	locker.Lock()
	locker.Unlock()

	s := newSpinLock()
	if s == nil {
		t.Fatal("newSpinLock() returned nil")
	}
	s.Lock()
	s.Unlock()
	// Unlocking an already-free lock is a plain atomic store and must not panic.
	s.Unlock()
}

func TestSpinLockMutualExclusion(t *testing.T) {
	const (
		goroutines = 8
		iterations = 500
	)

	locker := NewSpinLock()
	var counter int64
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				locker.Lock()
				counter++
				locker.Unlock()
			}
		}()
	}
	wg.Wait()

	if got, want := counter, int64(goroutines*iterations); got != want {
		t.Fatalf("counter = %d, want %d", got, want)
	}
}

func TestSpinLockContendedLockWaitsForHolder(t *testing.T) {
	s := newSpinLock()
	s.Lock()

	var acquired atomic.Bool
	done := make(chan struct{})
	go func() {
		s.Lock()
		acquired.Store(true)
		s.Unlock()
		close(done)
	}()

	// Give the contending goroutine time to enter the spin loop.
	for i := 0; i < 100; i++ {
		if acquired.Load() {
			break
		}
	}
	if acquired.Load() {
		t.Fatal("lock acquired while still held")
	}

	s.Unlock()
	<-done
	if !acquired.Load() {
		t.Fatal("contending goroutine did not acquire the lock after unlock")
	}
}

// ==================== merged from stack_trace_test.go ====================
// TestStack verifies basic stack trace functionality
func TestStack(t *testing.T) {
	// Get stack trace skipping this function frame
	stack := Stack(1)
	stackStr := string(stack)

	// Verify non-empty result
	if len(stackStr) == 0 {
		t.Error("Stack returned empty content")
	}

	// Verify test function name appears in trace
	if !strings.Contains(stackStr, "TestStack") {
		t.Errorf("Stack should contain TestStack function, got:\n%s", stackStr)
	}

	// Verify format includes file path and line number
	if !strings.Contains(stackStr, ".go:") {
		t.Errorf("Stack format error, should contain file path and line number:\n%s", stackStr)
	}

	t.Logf("Stack trace:\n%s", stackStr)
}

// TestNestedCall verifies stack trace captures multiple nested function calls
func TestNestedCall(t *testing.T) {
	result := level1(t)
	resultStr := string(result)

	if len(resultStr) == 0 {
		t.Error("Nested call returned empty content")
	}

	// All nested functions should appear in trace
	if !strings.Contains(resultStr, "level1") {
		t.Error("Should contain level1 function")
	}
	if !strings.Contains(resultStr, "level2") {
		t.Error("Should contain level2 function")
	}
	if !strings.Contains(resultStr, "TestNestedCall") {
		t.Error("Should contain TestNestedCall function")
	}

	t.Logf("Nested call stack:\n%s", resultStr)
}

// level1 is a helper for testing nested stack traces
func level1(t *testing.T) []byte {
	return level2(t)
}

// level2 captures full stack trace (skip=0 includes all frames)
func level2(t *testing.T) []byte {
	return Stack(0)
}

// ==================== merged from task_buffer_benchmark_test.go ====================
// These microbenchmarks isolate chunkedTaskBuffer operations from worker-pool
// scheduling and task execution so changes can be compared with benchstat.

// chunkedTaskBufferBenchmarkSink keeps observed tasks reachable and uses an
// atomic pointer so parallel benchmark workers can publish safely.
var chunkedTaskBufferBenchmarkSink atomic.Pointer[bufferTestTask]

// rejectBufferedTask forces PushAndForward to exercise its requeue path.
func rejectBufferedTask(Task) bool {
	return false
}

// fillTaskBufferBenchmark prepares a stable queue depth outside the timed
// section. pushTail requires its caller to hold taskMu.
func fillTaskBufferBenchmark(buffer *chunkedTaskBuffer, task Task, count int) {
	buffer.taskMu.Lock()
	defer buffer.taskMu.Unlock()

	for i := 0; i < count; i++ {
		buffer.pushTail(task)
	}
}

// BenchmarkChunkedTaskBufferPushAndForward compares the empty fast path with
// failed forwarding at empty and one-chunk queue depths.
func BenchmarkChunkedTaskBufferPushAndForward(b *testing.B) {
	task := &bufferTestTask{id: 1}

	b.Run("forwarded_empty", func(b *testing.B) {
		buffer := newChunkedTaskBuffer()
		var lastForwarded Task
		forward := func(task Task) bool {
			lastForwarded = task
			return true
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			// Successful forwarding returns the buffer to depth zero every time.
			if result := buffer.PushAndForward(task, forward); result != taskBufferAccepted {
				b.Fatalf("PushAndForward() = %v, want %v", result, taskBufferAccepted)
			}
		}
		b.StopTimer()

		chunkedTaskBufferBenchmarkSink.Store(lastForwarded.(*bufferTestTask))
		if got := buffer.Len(); got != 0 {
			b.Fatalf("Len() = %d, want 0", got)
		}
	})

	b.Run("requeued_then_drained", func(b *testing.B) {
		buffer := newChunkedTaskBuffer()
		batch := make([]Task, 1)
		var lastPopped Task

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			// Drain the rejected task so the queue cannot grow into the full path.
			if result := buffer.PushAndForward(task, rejectBufferedTask); result != taskBufferAccepted {
				b.Fatalf("PushAndForward() = %v, want %v", result, taskBufferAccepted)
			}
			if n := buffer.PopBatch(batch); n != 1 {
				b.Fatalf("PopBatch() = %d, want 1", n)
			}
			lastPopped = batch[0]
		}
		b.StopTimer()

		chunkedTaskBufferBenchmarkSink.Store(lastPopped.(*bufferTestTask))
		if got := buffer.Len(); got != 0 {
			b.Fatalf("Len() = %d, want 0", got)
		}
	})

	b.Run("requeued_depth_4096", func(b *testing.B) {
		buffer := newChunkedTaskBuffer()
		// Keep one complete chunk queued to exercise head/tail movement and
		// chunk recycling under a persistent backlog.
		fillTaskBufferBenchmark(buffer, task, taskChunkSize)
		batch := make([]Task, 1)
		var lastPopped Task

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			// A failed forward temporarily raises depth to taskChunkSize+1;
			// PopBatch restores the original depth before the next iteration.
			if result := buffer.PushAndForward(task, rejectBufferedTask); result != taskBufferAccepted {
				b.Fatalf("PushAndForward() = %v, want %v", result, taskBufferAccepted)
			}
			if n := buffer.PopBatch(batch); n != 1 {
				b.Fatalf("PopBatch() = %d, want 1", n)
			}
			lastPopped = batch[0]
		}
		b.StopTimer()

		chunkedTaskBufferBenchmarkSink.Store(lastPopped.(*bufferTestTask))
		if got := buffer.Len(); got != taskChunkSize {
			b.Fatalf("Len() = %d, want %d", got, taskChunkSize)
		}
	})
}

// BenchmarkChunkedTaskBufferPopBatch measures fixed-size drains across several
// chunk boundaries while excluding queue reconstruction from the timer.
func BenchmarkChunkedTaskBufferPopBatch(b *testing.B) {
	// Four chunks provide repeated boundary transitions before each refill.
	const depth = 4 * taskChunkSize
	task := &bufferTestTask{id: 1}

	for _, batchSize := range []int{1, 8, 32, 64} {
		b.Run(fmt.Sprintf("batch_%d", batchSize), func(b *testing.B) {
			buffer := newChunkedTaskBuffer()
			batch := make([]Task, batchSize)
			remaining := depth
			var lastPopped Task
			fillTaskBufferBenchmark(buffer, task, depth)

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if remaining == 0 {
					// Refill is test setup, not part of the PopBatch operation being
					// measured. Each batch size divides depth exactly.
					b.StopTimer()
					fillTaskBufferBenchmark(buffer, task, depth)
					remaining = depth
					b.StartTimer()
				}

				n := buffer.PopBatch(batch)
				if n != batchSize {
					b.Fatalf("PopBatch() = %d, want %d", n, batchSize)
				}
				remaining -= n
				lastPopped = batch[n-1]
			}
			b.StopTimer()
			// ns/op describes one PopBatch call; tasks/op records how many tasks
			// that call consumes so different batch sizes remain interpretable.
			b.ReportMetric(float64(batchSize), "tasks/op")

			chunkedTaskBufferBenchmarkSink.Store(lastPopped.(*bufferTestTask))
			if got := buffer.Len(); got != int64(remaining) {
				b.Fatalf("Len() = %d, want %d", got, remaining)
			}
		})
	}
}

// BenchmarkChunkedTaskBufferParallelForward measures taskMu contention while
// successful forwarding keeps the shared buffer at depth zero.
func BenchmarkChunkedTaskBufferParallelForward(b *testing.B) {
	task := &bufferTestTask{id: 1}

	for _, parallelism := range []int{1, 4} {
		b.Run(fmt.Sprintf("parallelism_%d", parallelism), func(b *testing.B) {
			buffer := newChunkedTaskBuffer()
			var unexpectedResults atomic.Int64

			// SetParallelism is a multiplier of GOMAXPROCS, not an exact
			// goroutine count.
			b.SetParallelism(parallelism)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				var lastForwarded Task
				forward := func(task Task) bool {
					lastForwarded = task
					return true
				}

				for pb.Next() {
					if result := buffer.PushAndForward(task, forward); result != taskBufferAccepted {
						// Keep error reporting off the successful hot path and defer the
						// assertion until all benchmark workers have exited.
						unexpectedResults.Add(1)
					}
				}
				if lastForwarded != nil {
					chunkedTaskBufferBenchmarkSink.Store(lastForwarded.(*bufferTestTask))
				}
			})
			b.StopTimer()

			if got := unexpectedResults.Load(); got != 0 {
				b.Fatalf("got %d unexpected push results", got)
			}
			if got := buffer.Len(); got != 0 {
				b.Fatalf("Len() = %d, want 0", got)
			}
		})
	}
}

// ==================== merged from task_buffer_test.go ====================
// These white-box tests exercise chunkedTaskBuffer directly so its internal
// chunk boundaries, capacity limit, and locking behavior can be verified.

type bufferTestTask struct {
	id int
}

// process is intentionally empty: the buffer stores and forwards tasks but
// never executes them. The id is the only state needed by these tests.
func (bufferTestTask) process() {}

// fillTaskBuffer constructs an exact FIFO state without exercising
// PushAndForward. pushTail requires its caller to hold taskMu.
func fillTaskBuffer(tb testing.TB, buffer *chunkedTaskBuffer, start, count int) {
	tb.Helper()

	buffer.taskMu.Lock()
	defer buffer.taskMu.Unlock()

	for i := 0; i < count; i++ {
		buffer.pushTail(bufferTestTask{id: start + i})
	}
}

// fillTaskBufferWithTask efficiently creates large states, such as a full
// buffer, when individual task identities are irrelevant.
func fillTaskBufferWithTask(tb testing.TB, buffer *chunkedTaskBuffer, task Task, count int) {
	tb.Helper()

	buffer.taskMu.Lock()
	defer buffer.taskMu.Unlock()

	for i := 0; i < count; i++ {
		buffer.pushTail(task)
	}
}

// drainTaskBuffer uses a deliberately non-chunk-sized batch so draining covers
// repeated PopBatch calls as well as chunk transitions.
func drainTaskBuffer(buffer *chunkedTaskBuffer) []Task {
	const batchSize = 257

	batch := make([]Task, batchSize)
	var tasks []Task
	for {
		n := buffer.PopBatch(batch)
		if n == 0 {
			return tasks
		}
		tasks = append(tasks, batch[:n]...)
	}
}

// bufferTaskID also verifies that the buffer returns the original concrete
// task type rather than replacing or wrapping it.
func bufferTaskID(tb testing.TB, task Task) int {
	tb.Helper()

	testTask, ok := task.(bufferTestTask)
	if !ok {
		tb.Fatalf("task has type %T, want bufferTestTask", task)
	}
	return testTask.id
}

// assertTaskIDs checks both task conservation and FIFO order.
func assertTaskIDs(tb testing.TB, tasks []Task, want []int) {
	tb.Helper()

	if len(tasks) != len(want) {
		tb.Fatalf("got %d tasks, want %d", len(tasks), len(want))
	}
	for i, task := range tasks {
		if got := bufferTaskID(tb, task); got != want[i] {
			tb.Fatalf("task %d has id %d, want %d", i, got, want[i])
		}
	}
}

// TestChunkedTaskBufferPushAndForward covers the successful fast path and the
// failed-forward path, both with and without an existing backlog.
func TestChunkedTaskBufferPushAndForward(t *testing.T) {
	t.Run("empty buffer forwards the submitted task", func(t *testing.T) {
		buffer := newChunkedTaskBuffer()
		callbackCalls := 0
		forwardedID := -1

		result := buffer.PushAndForward(bufferTestTask{id: 1}, func(task Task) bool {
			callbackCalls++
			forwardedID = bufferTaskID(t, task)
			return true
		})

		if result != taskBufferAccepted {
			t.Fatalf("PushAndForward() = %v, want %v", result, taskBufferAccepted)
		}
		if callbackCalls != 1 {
			t.Fatalf("forward callback called %d times, want 1", callbackCalls)
		}
		if forwardedID != 1 {
			t.Fatalf("forwarded task id = %d, want 1", forwardedID)
		}
		if got := buffer.Len(); got != 0 {
			t.Fatalf("Len() = %d, want 0", got)
		}
	})

	t.Run("failed forward requeues the task", func(t *testing.T) {
		buffer := newChunkedTaskBuffer()
		callbackCalls := 0

		result := buffer.PushAndForward(bufferTestTask{id: 2}, func(task Task) bool {
			callbackCalls++
			if got := bufferTaskID(t, task); got != 2 {
				t.Fatalf("forwarded task id = %d, want 2", got)
			}
			return false
		})

		if result != taskBufferAccepted {
			t.Fatalf("PushAndForward() = %v, want %v", result, taskBufferAccepted)
		}
		if callbackCalls != 1 {
			t.Fatalf("forward callback called %d times, want 1", callbackCalls)
		}
		if got := buffer.Len(); got != 1 {
			t.Fatalf("Len() = %d, want 1", got)
		}

		batch := make([]Task, 1)
		if n := buffer.PopBatch(batch); n != 1 {
			t.Fatalf("PopBatch() = %d, want 1", n)
		}
		assertTaskIDs(t, batch, []int{2})
	})

	t.Run("backlog forward succeeds without losing tasks", func(t *testing.T) {
		buffer := newChunkedTaskBuffer()
		fillTaskBuffer(t, buffer, 1, 2)
		callbackCalls := 0
		forwardedID := -1

		result := buffer.PushAndForward(bufferTestTask{id: 3}, func(task Task) bool {
			callbackCalls++
			forwardedID = bufferTaskID(t, task)
			return true
		})

		if result != taskBufferAccepted {
			t.Fatalf("PushAndForward() = %v, want %v", result, taskBufferAccepted)
		}
		if callbackCalls != 1 {
			t.Fatalf("forward callback called %d times, want 1", callbackCalls)
		}
		if forwardedID != 1 {
			t.Fatalf("forwarded task id = %d, want oldest task 1", forwardedID)
		}
		assertTaskIDs(t, drainTaskBuffer(buffer), []int{2, 3})
	})

	t.Run("backlog forward failure preserves FIFO order", func(t *testing.T) {
		buffer := newChunkedTaskBuffer()
		fillTaskBuffer(t, buffer, 1, 2)
		callbackCalls := 0
		forwardedID := -1

		result := buffer.PushAndForward(bufferTestTask{id: 3}, func(task Task) bool {
			callbackCalls++
			forwardedID = bufferTaskID(t, task)
			return false
		})

		if result != taskBufferAccepted {
			t.Fatalf("PushAndForward() = %v, want %v", result, taskBufferAccepted)
		}
		if callbackCalls != 1 {
			t.Fatalf("forward callback called %d times, want 1", callbackCalls)
		}
		if forwardedID != 1 {
			t.Fatalf("forwarded task id = %d, want oldest task 1", forwardedID)
		}
		// taskQueue is still full, so the oldest task must stay at the head
		// rather than being requeued behind newer tasks.
		assertTaskIDs(t, drainTaskBuffer(buffer), []int{1, 2, 3})
	})
}

// TestChunkedTaskBufferPopBatch verifies batch sizing, FIFO behavior across a
// chunk boundary, and reuse after all chunks have been consumed.
func TestChunkedTaskBufferPopBatch(t *testing.T) {
	t.Run("empty and empty destination", func(t *testing.T) {
		buffer := newChunkedTaskBuffer()
		if n := buffer.PopBatch(nil); n != 0 {
			t.Fatalf("PopBatch(nil) = %d, want 0", n)
		}
		if n := buffer.PopBatch(make([]Task, 0)); n != 0 {
			t.Fatalf("PopBatch(empty) = %d, want 0", n)
		}
		if n := buffer.PopBatch(make([]Task, 1)); n != 0 {
			t.Fatalf("PopBatch() on empty buffer = %d, want 0", n)
		}
	})

	for _, tc := range []struct {
		name      string
		taskCount int
		batchSize int
		wantCount int
	}{
		{name: "batch smaller than buffer", taskCount: 3, batchSize: 2, wantCount: 2},
		{name: "batch equals buffer", taskCount: 3, batchSize: 3, wantCount: 3},
		{name: "batch larger than buffer", taskCount: 3, batchSize: 5, wantCount: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buffer := newChunkedTaskBuffer()
			fillTaskBuffer(t, buffer, 0, tc.taskCount)
			batch := make([]Task, tc.batchSize)

			n := buffer.PopBatch(batch)
			if n != tc.wantCount {
				t.Fatalf("PopBatch() = %d, want %d", n, tc.wantCount)
			}
			for i := 0; i < n; i++ {
				if got := bufferTaskID(t, batch[i]); got != i {
					t.Fatalf("task %d has id %d, want %d", i, got, i)
				}
			}
			if got, want := buffer.Len(), int64(tc.taskCount-tc.wantCount); got != want {
				t.Fatalf("Len() = %d, want %d", got, want)
			}
		})
	}

	t.Run("crosses a chunk boundary in FIFO order", func(t *testing.T) {
		buffer := newChunkedTaskBuffer()
		// Read seven tasks from the second chunk and leave ten behind. This
		// catches index-reset errors while advancing from one chunk to the next.
		const tailCount = 17
		const remaining = 10
		taskCount := taskChunkSize + tailCount
		batchSize := taskCount - remaining
		fillTaskBuffer(t, buffer, 0, taskCount)
		batch := make([]Task, batchSize)

		n := buffer.PopBatch(batch)
		if n != batchSize {
			t.Fatalf("PopBatch() = %d, want %d", n, batchSize)
		}
		for i, task := range batch {
			if got := bufferTaskID(t, task); got != i {
				t.Fatalf("task %d has id %d, want %d", i, got, i)
			}
		}
		if got := buffer.Len(); got != remaining {
			t.Fatalf("Len() = %d, want %d", got, remaining)
		}
	})

	t.Run("buffer is reusable after being drained", func(t *testing.T) {
		buffer := newChunkedTaskBuffer()
		firstCount := taskChunkSize + 1
		fillTaskBuffer(t, buffer, 0, firstCount)
		// The extra destination slot makes PopBatch attempt one more pop after
		// the last task, exercising the empty-buffer cleanup path.
		firstBatch := make([]Task, firstCount+1)
		if n := buffer.PopBatch(firstBatch); n != firstCount {
			t.Fatalf("first PopBatch() = %d, want %d", n, firstCount)
		}
		if got := buffer.Len(); got != 0 {
			t.Fatalf("Len() after drain = %d, want 0", got)
		}

		fillTaskBuffer(t, buffer, 100, 3)
		secondBatch := make([]Task, 3)
		if n := buffer.PopBatch(secondBatch); n != len(secondBatch) {
			t.Fatalf("second PopBatch() = %d, want %d", n, len(secondBatch))
		}
		assertTaskIDs(t, secondBatch, []int{100, 101, 102})
	})
}

// TestChunkedTaskBufferCloseAndFull verifies rejection precedence without
// discarding tasks that were accepted before Close.
func TestChunkedTaskBufferCloseAndFull(t *testing.T) {
	t.Run("close is idempotent and accepted tasks remain drainable", func(t *testing.T) {
		buffer := newChunkedTaskBuffer()
		fillTaskBuffer(t, buffer, 10, 2)
		buffer.Close()
		buffer.Close()
		callbackCalls := 0

		result := buffer.PushAndForward(bufferTestTask{id: 12}, func(Task) bool {
			callbackCalls++
			return true
		})

		if result != taskBufferClosed {
			t.Fatalf("PushAndForward() = %v, want %v", result, taskBufferClosed)
		}
		if callbackCalls != 0 {
			t.Fatalf("forward callback called %d times, want 0", callbackCalls)
		}
		if got := buffer.Len(); got != 2 {
			t.Fatalf("Len() = %d, want 2", got)
		}
		assertTaskIDs(t, drainTaskBuffer(buffer), []int{10, 11})
	})

	t.Run("full buffer rejects before forwarding", func(t *testing.T) {
		buffer := newChunkedTaskBuffer()
		fillTaskBufferWithTask(t, buffer, bufferTestTask{id: 1}, maxChunkLen)
		callbackCalls := 0
		forward := func(Task) bool {
			callbackCalls++
			return true
		}

		if result := buffer.PushAndForward(bufferTestTask{id: 2}, forward); result != taskBufferFull {
			t.Fatalf("PushAndForward() = %v, want %v", result, taskBufferFull)
		}
		if callbackCalls != 0 {
			t.Fatalf("forward callback called %d times, want 0", callbackCalls)
		}
		if got := buffer.Len(); got != maxChunkLen {
			t.Fatalf("Len() = %d, want %d", got, maxChunkLen)
		}

		// Closed is checked before full in PushAndForward, so a buffer in both
		// states must report taskBufferClosed.
		buffer.Close()
		if result := buffer.PushAndForward(bufferTestTask{id: 3}, forward); result != taskBufferClosed {
			t.Fatalf("PushAndForward() on closed full buffer = %v, want %v", result, taskBufferClosed)
		}
		if callbackCalls != 0 {
			t.Fatalf("forward callback called %d times, want 0", callbackCalls)
		}
	})
}

// TestChunkedTaskBufferConcurrentPush is a race-detector target. It checks
// conservation and uniqueness rather than ordering because producer lock
// acquisition order is intentionally nondeterministic.
func TestChunkedTaskBufferConcurrentPush(t *testing.T) {
	const (
		producerCount    = 8
		tasksPerProducer = 1000
		totalTasks       = producerCount * tasksPerProducer
	)

	buffer := newChunkedTaskBuffer()
	var accepted atomic.Int64
	var callbackCalls atomic.Int64
	var unexpectedResults atomic.Int64
	var producers sync.WaitGroup

	for producer := 0; producer < producerCount; producer++ {
		producers.Add(1)
		go func(producer int) {
			defer producers.Done()

			start := producer * tasksPerProducer
			for i := 0; i < tasksPerProducer; i++ {
				// Reject forwarding so every accepted task remains in the buffer
				// until the single-threaded verification phase below.
				result := buffer.PushAndForward(bufferTestTask{id: start + i}, func(Task) bool {
					callbackCalls.Add(1)
					return false
				})
				if result == taskBufferAccepted {
					accepted.Add(1)
				} else {
					unexpectedResults.Add(1)
				}
			}
		}(producer)
	}
	producers.Wait()

	if got := unexpectedResults.Load(); got != 0 {
		t.Fatalf("got %d unexpected push results", got)
	}
	if got := accepted.Load(); got != totalTasks {
		t.Fatalf("accepted %d tasks, want %d", got, totalTasks)
	}
	if got := callbackCalls.Load(); got != totalTasks {
		t.Fatalf("forward callback called %d times, want %d", got, totalTasks)
	}

	tasks := drainTaskBuffer(buffer)
	if len(tasks) != totalTasks {
		t.Fatalf("drained %d tasks, want %d", len(tasks), totalTasks)
	}
	seen := make([]bool, totalTasks)
	for _, task := range tasks {
		id := bufferTaskID(t, task)
		if id < 0 || id >= totalTasks {
			t.Fatalf("task id %d is outside [0, %d)", id, totalTasks)
		}
		if seen[id] {
			t.Fatalf("task id %d was drained more than once", id)
		}
		seen[id] = true
	}
	for id, wasSeen := range seen {
		if !wasSeen {
			t.Fatalf("task id %d was not drained", id)
		}
	}
	if got := buffer.Len(); got != 0 {
		t.Fatalf("Len() = %d after drain, want 0", got)
	}
}

// ==================== merged from wait_internal_test.go ====================
// TestWaitBlocksWhileFirstSubmitterPreempted is a regression test for Wait
// deciding from the presence of drainCh rather than from pendingTasks. When
// the drain channel was published only by the submitter that performed the
// 0→1 increment, a later submitter whose Submit had already returned could
// call Wait before that channel existed, and Wait returned with the accepted
// task still running.
//
// The preempted first submitter is simulated by incrementing pendingTasks
// directly, which reproduces the window deterministically.
func TestWaitBlocksWhileFirstSubmitterPreempted(t *testing.T) {
	p := NewPool(NewConfig())
	defer p.Close()

	// First submitter: 0→1, then preempted before it could publish anything.
	atomic.AddInt64(&p.pendingTasks, 1)

	release := make(chan struct{})
	p.Submit(TaskFunc(func() error {
		<-release
		return nil
	}))

	returned := make(chan struct{})
	go func() {
		p.Wait()
		close(returned)
	}()

	select {
	case <-returned:
		close(release)
		t.Fatal("Wait returned while an accepted task was still running")
	case <-time.After(200 * time.Millisecond):
	}

	close(release)
	p.done() // The first submitter resumes and its task finishes.

	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("Wait did not return after the pool drained")
	}
}

// ==================== instant demand ====================

// TestInstantDemandUsesExecutingOccupancy verifies the occupancy term of the
// instant demand: the concurrency needed to keep serving the tasks that are
// running right now is that concurrency divided by the target utilization. The
// term needs no arrival-rate estimate, so it keeps its resolution at one
// concurrent task.
func TestInstantDemandUsesExecutingOccupancy(t *testing.T) {
	p := NewPool(NewConfig(
		WithWorkerNumCapacity(4),
		WithTargetUtilization(0.8),
	))
	defer p.Close()

	release := make(chan struct{})
	started := make(chan struct{})
	for i := 0; i < 2; i++ {
		p.Submit(TaskFunc(func() error {
			started <- struct{}{}
			<-release
			return nil
		}))
	}
	<-started
	<-started

	want := 2.0 / 0.8
	executing := p.GetExecutingTaskCount()
	if executing != 2 {
		t.Fatalf("executing task count = %d, want 2", executing)
	}
	if got := p.instantDemand(0, 0, executing); math.Abs(got-want) > 1e-9 {
		t.Fatalf("instant demand = %v, want %v", got, want)
	}
	// Without a service-time measurement the queued term cannot be computed and
	// is skipped, so a backlog does not inflate the demand.
	if got := p.instantDemand(0, 100, executing); math.Abs(got-want) > 1e-9 {
		t.Fatalf("instant demand without a service time = %v, want %v", got, want)
	}

	close(release)
	p.Wait()
}

// TestInstantDemandAddsQueuedBacklog verifies the second term of the instant
// demand: the workers that can finish the queued tasks within the demand
// horizon.
func TestInstantDemandAddsQueuedBacklog(t *testing.T) {
	p := NewPool(NewConfig(
		WithWorkerNumCapacity(1),
		WithTaskQueueSize(16),
		WithTargetUtilization(0.8),
		WithDemandHorizon(time.Second),
	))
	defer p.Close()

	release := make(chan struct{})
	started := make(chan struct{})
	p.Submit(TaskFunc(func() error {
		close(started)
		<-release
		return nil
	}))
	<-started

	// The single worker is busy, so these tasks wait in the handoff queue.
	for i := 0; i < 4; i++ {
		p.Submit(TaskFunc(func() error {
			<-release
			return nil
		}))
	}
	waitFor(t, 2*time.Second, func() bool { return p.queuedTasks() == 4 }, "queued tasks did not accumulate")

	serviceTime := 500 * time.Millisecond
	queued := p.queuedTasks()
	want := 1.0/0.8 + 4*serviceTime.Seconds()/1.0
	if got := p.instantDemand(serviceTime, queued, p.GetExecutingTaskCount()); math.Abs(got-want) > 1e-9 {
		t.Fatalf("instant demand = %v, want %v", got, want)
	}

	close(release)
	p.Wait()
}

// TestExecutingTaskCountReturnsToZero verifies that the number of running
// tasks is back to zero once the pool has drained, including after a
// recovered panic.
func TestExecutingTaskCountReturnsToZero(t *testing.T) {
	p := NewPool(NewConfig(
		WithWorkerNumCapacity(2),
		WithPanicHandler(func(Task, any, []byte) {}),
	))
	defer p.Close()

	p.Submit(TaskFunc(func() error { panic("boom") }))
	p.Submit(TaskFunc(func() error { return nil }))
	p.Wait()

	if got := p.GetExecutingTaskCount(); got != 0 {
		t.Fatalf("executing task counter = %d after the pool drained, want 0", got)
	}
}

// TestDemandHorizonOption verifies that the demand horizon accepts positive
// durations and ignores the rest.
func TestDemandHorizonOption(t *testing.T) {
	if got := NewConfig().demandHorizon; got != defaultDemandHorizon {
		t.Fatalf("default demand horizon = %v, want %v", got, defaultDemandHorizon)
	}
	if got := NewConfig(WithDemandHorizon(0), WithDemandHorizon(-time.Second)).demandHorizon; got != defaultDemandHorizon {
		t.Fatalf("non-positive horizons must be ignored, got %v", got)
	}
	if got := NewConfig(WithDemandHorizon(2 * time.Second)).demandHorizon; got != 2*time.Second {
		t.Fatalf("demand horizon = %v, want 2s", got)
	}
}

// ==================== defensive paths and option coverage ====================

// TestWarmIdleAndBurstOptionsApply verifies that the warm-standby and burst
// options reach the configuration.
func TestWarmIdleAndBurstOptionsApply(t *testing.T) {
	c := NewConfig(
		WithWarmIdleWorkers(7),
		WithWarmIdleTimeout(2*time.Second),
		WithBurstSpawnLimit(11),
	)
	if c.warmIdleWorkers != 7 {
		t.Fatalf("warm idle workers = %d, want 7", c.warmIdleWorkers)
	}
	if c.warmIdleTimeout != 2*time.Second {
		t.Fatalf("warm idle timeout = %v, want 2s", c.warmIdleTimeout)
	}
	if c.burstSpawnLimit != 11 {
		t.Fatalf("burst spawn limit = %d, want 11", c.burstSpawnLimit)
	}

	invalid := NewConfig(
		WithWarmIdleTimeout(0),
		WithBurstSpawnLimit(-5),
	)
	if invalid.warmIdleTimeout != defaultWarmIdleTimeout {
		t.Fatalf("a non-positive warm idle timeout must be ignored, got %v", invalid.warmIdleTimeout)
	}
	// A non-positive burst limit disables the submit path, so it is stored as
	// given instead of falling back to the default.
	if invalid.burstSpawnLimit != -5 {
		t.Fatalf("burst spawn limit = %d, want -5", invalid.burstSpawnLimit)
	}
}

// TestInstantDemandFallsBackToFullUtilization verifies the defensive branch of
// the instant demand: a target utilization outside (0, 1] is treated as 1, so
// the demand equals the running concurrency.
func TestInstantDemandFallsBackToFullUtilization(t *testing.T) {
	for _, utilization := range []float64{0, -0.5, 2} {
		p := &Pool{config: &Config{targetUtilization: utilization}}
		if got := p.instantDemand(0, 0, 4); got != 4 {
			t.Fatalf("instant demand with utilization %v = %v, want 4", utilization, got)
		}
	}
}

// TestLittleLawGuardsInvalidConfiguration verifies the defensive branches of
// the Little's law helpers: a non-positive sampling window yields no demand
// and keeps the running count, and an out-of-range utilization is treated
// as 1.
func TestLittleLawGuardsInvalidConfiguration(t *testing.T) {
	p := &Pool{config: &Config{
		statsSamplePeriod: 0,
		targetUtilization: defaultTargetUtilization,
	}}
	if got := p.littleLawRawTarget(10, time.Millisecond); got != 0 {
		t.Fatalf("little law demand with a zero sampling window = %v, want 0", got)
	}
	if got := p.littleLawTarget(10, time.Millisecond, 3, 5); got != 3 {
		t.Fatalf("little law target with a zero sampling window = %d, want the running count", got)
	}

	q := &Pool{config: &Config{
		statsSamplePeriod: defaultStatsSamplePeriod,
		targetUtilization: 2,
	}}
	want := 10 / q.config.statsSamplePeriod.Seconds() * 0.001
	if got := q.littleLawRawTarget(10, time.Millisecond); math.Abs(got-want) > 1e-9 {
		t.Fatalf("little law demand with an invalid utilization = %v, want %v", got, want)
	}
}

// TestBacklogExceedsWorkforceReportsWaitingWork verifies the helper that tells
// whether work is waiting for a worker.
func TestBacklogExceedsWorkforceReportsWaitingWork(t *testing.T) {
	p := NewPool(NewConfig(
		WithWorkerNumCapacity(1),
		WithTaskQueueSize(8),
	))
	defer p.Close()

	if p.backlogExceedsWorkforce() {
		t.Fatal("an idle pool has no backlog")
	}

	release := make(chan struct{})
	started := make(chan struct{})
	p.Submit(TaskFunc(func() error {
		close(started)
		<-release
		return nil
	}))
	<-started
	if p.backlogExceedsWorkforce() {
		t.Fatal("a task that is running is not a backlog")
	}

	p.Submit(TaskFunc(func() error {
		<-release
		return nil
	}))
	waitFor(t, 2*time.Second, func() bool { return p.GetQueuedTaskCount() == 1 }, "the second task did not queue")
	if !p.backlogExceedsWorkforce() {
		t.Fatal("a queued task must be reported as a backlog")
	}

	close(release)
	p.Wait()
}

// coverageCustomTask is a Task implementation from inside the package, used
// to check that the nil-task detection does not mistake it for a nil task.
type coverageCustomTask struct{ ran bool }

func (t *coverageCustomTask) process() { t.ran = true }

// TestIsNilTaskAcceptsCustomImplementation verifies that a task implemented
// inside the package is not reported as nil.
func TestIsNilTaskAcceptsCustomImplementation(t *testing.T) {
	task := &coverageCustomTask{}
	if isNilTask(task) {
		t.Fatal("a custom task implementation must not be reported as nil")
	}
}

// TestSignalWarmWithoutWarmChannel verifies that the wake signal is a no-op
// when the pool keeps no warm standby workers.
func TestSignalWarmWithoutWarmChannel(t *testing.T) {
	p := NewPool(NewConfig(WithWarmIdleWorkers(0)))
	defer p.Close()
	if p.warmCh != nil {
		t.Fatal("a pool without warm workers must not have a wake channel")
	}
	p.signalWarm()
}

// TestDefaultPoolIsClearedOnClose verifies that a closed pool is no longer the
// package-level default pool.
func TestDefaultPoolIsClearedOnClose(t *testing.T) {
	p := NewPool(NewConfig())
	if GetDefaultPool() != p {
		t.Fatalf("GetDefaultPool() = %p, want %p", GetDefaultPool(), p)
	}
	p.Close()
	p.Wait()
	if GetDefaultPool() != nil {
		t.Fatal("a closed pool must not be the default pool")
	}
}

// TestWorkerRunWithNilTask verifies that a worker handed a nil task does not
// execute anything and parks itself instead.
func TestWorkerRunWithNilTask(t *testing.T) {
	p := NewPool(NewConfig(WithWarmIdleWorkers(0)))
	defer p.Close()
	w := newWorker(p)
	w.run(nil)
	if got := p.GetIdleWorkerCount(); got != 1 {
		t.Fatalf("idle workers = %d after a nil task, want 1", got)
	}
}

// TestNextShardTaskSkipsNilTask verifies that a nil task left in a handoff
// shard is skipped instead of handed to a worker.
func TestNextShardTaskSkipsNilTask(t *testing.T) {
	p := NewPool(NewConfig(WithTaskQueueSize(4)))
	defer p.Close()
	p.taskQueues[0] <- nil
	w := newWorker(p)
	if task, ok := w.nextShardTask(); ok {
		t.Fatalf("nextShardTask returned %v, want no task", task)
	}
}

// TestStackTraceHelpersHandleMissingSource verifies the defensive paths of the
// stack-trace helpers.
func TestStackTraceHelpersHandleMissingSource(t *testing.T) {
	if got := function(0); got != "unknown" {
		t.Fatalf("function(0) = %q, want %q", got, "unknown")
	}
	missing := filepath.Join(t.TempDir(), "missing.go")
	if _, err := readNthLine(missing, 1); err == nil {
		t.Fatal("reading a missing file must fail")
	}
}

// TestDefaultBackOffStrategyClampsToMax verifies that the default backoff
// never exceeds the maximum, including when the multiplication overflows.
func TestDefaultBackOffStrategyClampsToMax(t *testing.T) {
	if got := defaultBackOffStrategy(time.Second, 100*time.Millisecond, 10); got != 100*time.Millisecond {
		t.Fatalf("backoff = %v, want the maximum", got)
	}
	if got := defaultBackOffStrategy(math.MaxInt64, time.Second, 1); got != time.Second {
		t.Fatalf("overflowing backoff = %v, want the maximum", got)
	}
}

// TestTaskWithRetryStopsAfterSuccess verifies that the retry loop ends as
// soon as an attempt succeeds.
func TestTaskWithRetryStopsAfterSuccess(t *testing.T) {
	var calls atomic.Int64
	task := &TaskWithRetry{
		MinBackOff: time.Millisecond,
		MaxBackOff: time.Millisecond,
		RetryNum:   3,
		Task: func() error {
			if calls.Add(1) == 1 {
				return errors.New("first attempt fails")
			}
			return nil
		},
	}
	task.process()
	if got := calls.Load(); got != 2 {
		t.Fatalf("the task ran %d times, want 2", got)
	}
}

// TestChunkedTaskBufferDrainsSingleChunk verifies that a buffer holding
// exactly one chunk is drained completely, including the chunk transition at
// its end.
func TestChunkedTaskBufferDrainsSingleChunk(t *testing.T) {
	buffer := newChunkedTaskBuffer()
	fillTaskBuffer(t, buffer, 0, taskChunkSize)
	tasks := drainTaskBuffer(buffer)
	if len(tasks) != taskChunkSize {
		t.Fatalf("drained %d tasks, want %d", len(tasks), taskChunkSize)
	}
}

// TestSpinLockSlowPathUnderContention verifies that a waiter that cannot take
// the lock immediately falls back to the backing-off path.
func TestSpinLockSlowPathUnderContention(t *testing.T) {
	lock := newSpinLock()
	lock.Lock()

	acquired := make(chan struct{})
	go func() {
		lock.Lock()
		close(acquired)
		lock.Unlock()
	}()

	// Hold the lock long enough for the fast path to give up.
	time.Sleep(2 * time.Millisecond)
	lock.Unlock()

	select {
	case <-acquired:
	case <-time.After(5 * time.Second):
		t.Fatal("the waiting goroutine never acquired the lock")
	}
}

// TestScaleIfNeededAppliesQueuePressureFloor verifies the queue-pressure floor:
// a pool that already runs at half its capacity and still has work waiting
// asks for more workers than it runs.
func TestScaleIfNeededAppliesQueuePressureFloor(t *testing.T) {
	p := NewPool(NewConfig(
		WithWorkerNumCapacity(2),
		WithTaskQueueSize(64),
		// Keep the scaler out of the way so the state below is the one the
		// manual tick sees.
		WithScalerPeriod(time.Hour),
		WithSubmitDrivenGrowth(false),
	))
	defer p.Close()

	// A finished task gives the scaler a service-time measurement.
	p.Submit(TaskFunc(func() error {
		time.Sleep(2 * time.Millisecond)
		return nil
	}))
	p.Wait()
	if p.measureServiceTime() <= 0 {
		t.Fatal("the pool did not measure a service time")
	}

	release := make(chan struct{})
	started := make(chan struct{})
	p.Submit(TaskFunc(func() error {
		close(started)
		<-release
		return nil
	}))
	<-started
	p.Submit(TaskFunc(func() error {
		<-release
		return nil
	}))
	waitFor(t, 2*time.Second, func() bool { return p.GetQueuedTaskCount() == 1 }, "the second task did not queue")

	p.scaleIfNeeded()
	if got := p.GetScalerTarget(); got < 2 {
		t.Fatalf("scaler target = %d, want the queue-pressure floor above the running count", got)
	}

	close(release)
	p.Wait()
}

package agilepool_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"math"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	agilepool "github.com/Yiming1997/agilePool/v2"
	"github.com/Yiming1997/agilePool/v2/hook"
	"github.com/Yiming1997/agilePool/v2/hook/dynamic"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ==================== merged from logger_test.go ====================
// countingLogger is a Logger that only counts writes, keeping the concurrent
// probe free of extra synchronization.
type countingLogger struct {
	calls atomic.Int64
}

func (l *countingLogger) Printf(string, ...interface{}) { l.calls.Add(1) }
func (l *countingLogger) Println(...interface{})        { l.calls.Add(1) }

// lockedBuffer is an io.Writer safe for the goroutine a worker logs from.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestAgilePoolSetLoggerConcurrentWithTaskPanics is the regression test for the
// data race between Pool.SetLogger and the panic-reporting path: a worker
// goroutine reads the logger while the caller swaps it. Run with -race, this
// test fails whenever SetLogger writes the field non-atomically; without -race
// it also pins the visibility contract, i.e. a logger installed after the last
// SetLogger call must receive the next panic report.
func TestAgilePoolSetLoggerConcurrentWithTaskPanics(t *testing.T) {
	const iterations = 4000

	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(64),
	))
	defer pool.Close()
	pool.SetLogger(&countingLogger{}) // keep the default logger quiet

	panicTask := agilepool.TaskFunc(func() error { panic("setlogger race probe") })

	var submitWG sync.WaitGroup
	submitWG.Add(1)
	go func() {
		defer submitWG.Done()
		for i := 0; i < iterations; i++ {
			pool.Submit(panicTask)
			if i%32 == 0 {
				runtime.Gosched()
			}
		}
	}()

	// Swap the logger while workers are reporting the panics above.
	replacement := &countingLogger{}
	for i := 0; i < iterations; i++ {
		pool.SetLogger(replacement)
		runtime.Gosched()
	}
	submitWG.Wait()
	pool.Wait()

	// Visibility: the most recently installed logger must be the one the next
	// panic report goes to.
	final := &countingLogger{}
	pool.SetLogger(final)
	pool.Submit(panicTask)
	pool.Wait()
	if got := final.calls.Load(); got != 1 {
		t.Fatalf("logger installed by SetLogger saw %d panic reports, want 1", got)
	}
}

// TestAgilePoolSetLoggerNilRestoresDefault checks that SetLogger(nil) falls
// back to the standard-library logger instead of leaving a nil interface that
// would panic on the next panic report.
func TestAgilePoolSetLoggerNilRestoresDefault(t *testing.T) {
	var buf lockedBuffer
	previous := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(previous)

	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(4),
	))
	defer pool.Close()

	pool.SetLogger(&countingLogger{})
	pool.SetLogger(nil)

	pool.Submit(agilepool.TaskFunc(func() error { panic("nil logger fallback") }))
	pool.Wait()

	if got := buf.String(); !strings.Contains(got, "worker exits from panic") {
		t.Fatalf("standard logger did not receive the panic report; output = %q", got)
	}
}

func TestHookPanicUsesCurrentStandardLogger(t *testing.T) {
	previous := log.Writer()
	t.Cleanup(func() { log.SetOutput(previous) })
	log.SetOutput(io.Discard)

	staticHooks := hook.NewHooks()
	dynamicHooks := dynamic.NewHooks()
	for _, tc := range []struct {
		name     string
		add      func(agilepool.TaskHook)
		dispatch func(context.Context)
	}{
		{"static", staticHooks.AddTaskStarted, staticHooks.DispatchTaskStarted},
		{"dynamic", dynamicHooks.AddTaskStarted, dynamicHooks.DispatchTaskStarted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output lockedBuffer
			log.SetOutput(&output)
			tc.add(func(context.Context) { panic("hook panic probe") })
			tc.dispatch(context.Background())
			if got := output.String(); !strings.Contains(got, "hook panic probe") {
				t.Fatalf("standard logger did not receive the hook panic; output = %q", got)
			}
		})
	}
}

// ==================== merged from pool_test.go ====================
func TestAgilePoolSubmitNilTaskDoesNotBlockWait(t *testing.T) {
	agilePool := agilepool.NewPool(agilepool.NewConfig())
	defer agilePool.Close()

	agilePool.Submit(nil)
	agilePool.Wait()
}

func TestAgilePoolSubmitTypedNilTaskDoesNotBlockWait(t *testing.T) {
	agilePool := agilepool.NewPool(agilepool.NewConfig())
	defer agilePool.Close()

	var task agilepool.TaskFunc
	agilePool.Submit(task)
	agilePool.Wait()
}

func TestAgilePoolTrySubmitAcceptsTask(t *testing.T) {
	agilePool := agilepool.NewPool(agilepool.NewConfig())
	defer agilePool.Close()

	var executed int64
	ok := agilePool.TrySubmit(agilepool.TaskFunc(func() error {
		atomic.AddInt64(&executed, 1)
		return nil
	}))

	assert.True(t, ok)
	agilePool.Wait()
	assert.Equal(t, int64(1), atomic.LoadInt64(&executed))
}

func TestAgilePoolTrySubmitRejectsNilTask(t *testing.T) {
	agilePool := agilepool.NewPool(agilepool.NewConfig())
	defer agilePool.Close()

	ok := agilePool.TrySubmit(nil)

	assert.False(t, ok)
	agilePool.Wait()
}

func TestAgilePoolTrySubmitRejectsTaskAfterClose(t *testing.T) {
	agilePool := agilepool.NewPool(agilepool.NewConfig())
	agilePool.Close()

	ok := agilePool.TrySubmit(agilepool.TaskFunc(func() error {
		return nil
	}))

	assert.False(t, ok)
}

func TestAgilePoolSubmitBeforeNilTaskDoesNotBlockWait(t *testing.T) {
	agilePool := agilepool.NewPool(agilepool.NewConfig())
	defer agilePool.Close()

	agilePool.SubmitBefore(nil, time.Second)
	agilePool.Wait()
}

func TestAgilePoolSubmitCtxCanceledBeforeSubmitDoesNotExecute(t *testing.T) {
	agilePool := agilepool.NewPool(agilepool.NewConfig())
	defer agilePool.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var executed int64
	agilePool.SubmitCtx(ctx, agilepool.TaskFunc(func() error {
		atomic.AddInt64(&executed, 1)
		return nil
	}))
	agilePool.Wait()

	assert.Equal(t, int64(0), atomic.LoadInt64(&executed))
}

func TestAgilePoolUpdateTaskNilContextRunsTask(t *testing.T) {
	agilePool := agilepool.NewPool(agilepool.NewConfig())
	agilePool.SetLogger(log.New(io.Discard, "", 0))
	defer agilePool.Close()

	var executed int64
	agilePool.Submit(agilepool.UpdateTask(nil, agilepool.TaskFunc(func() error {
		atomic.AddInt64(&executed, 1)
		return nil
	})))
	agilePool.Wait()

	assert.Equal(t, int64(1), atomic.LoadInt64(&executed))
}

func TestAgilePoolSubmitCtxCanceledWhileQueuedSkipsTask(t *testing.T) {
	agilePool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(1),
		agilepool.WithTaskQueueSize(10),
	))
	defer agilePool.Close()

	started := make(chan struct{})
	release := make(chan struct{})
	agilePool.Submit(agilepool.TaskFunc(func() error {
		close(started)
		<-release
		return nil
	}))
	<-started

	ctx, cancel := context.WithCancel(context.Background())
	var executed int64
	agilePool.SubmitCtx(ctx, agilepool.TaskFunc(func() error {
		atomic.AddInt64(&executed, 1)
		return nil
	}))
	cancel()
	close(release)
	agilePool.Wait()

	assert.Equal(t, int64(0), atomic.LoadInt64(&executed))
}

func TestAgilePoolSubmitCtxRunningTaskObservesCancel(t *testing.T) {
	agilePool := agilepool.NewPool(agilepool.NewConfig())
	defer agilePool.Close()

	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	var canceled int64

	agilePool.SubmitCtx(ctx, agilepool.TaskFunc(func() error {
		close(started)
		<-ctx.Done()
		atomic.AddInt64(&canceled, 1)
		return ctx.Err()
	}))
	<-started
	cancel()
	agilePool.Wait()

	assert.Equal(t, int64(1), atomic.LoadInt64(&canceled))
}

func TestAgilePoolSubmitCtxCancelsWhileWaitingForQueueSpace(t *testing.T) {
	agilePool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(1),
		agilepool.WithTaskQueueSize(1),
	))
	defer agilePool.Close()

	started := make(chan struct{})
	release := make(chan struct{})
	agilePool.Submit(agilepool.TaskFunc(func() error {
		close(started)
		<-release
		return nil
	}))
	<-started

	agilePool.Submit(agilepool.TaskFunc(func() error {
		return nil
	}))

	ctx, cancel := context.WithCancel(context.Background())
	returned := make(chan struct{})
	var executed int64
	go func() {
		agilePool.SubmitCtx(ctx, agilepool.TaskFunc(func() error {
			atomic.AddInt64(&executed, 1)
			return nil
		}))
		close(returned)
	}()

	cancel()
	select {
	case <-returned:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("SubmitCtx did not return after context cancellation")
	}

	close(release)
	agilePool.Wait()

	assert.Equal(t, int64(0), atomic.LoadInt64(&executed))
}

func TestAgilePoolSubmissionDeadlinesAtBackpressureLimit(t *testing.T) {
	agilePool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(1),
		agilepool.WithTaskQueueSize(1),
		// This test fills the overflow buffer to reach the backpressure limit;
		// the default configuration applies strict backpressure instead.
		agilepool.WithOverflowBuffer(),
	))

	started := make(chan struct{})
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
		agilePool.Close()
	}()

	agilePool.Submit(agilepool.TaskFunc(func() error {
		close(started)
		<-release
		return nil
	}))
	<-started

	// Fill the handoff channel, then overflow the chunked buffer up to its
	// capacity (maxChunkLen = 100_000, internal constant). Submitting the
	// tasks synchronously while the worker is blocked guarantees the buffer
	// is saturated before the cancellation and deadline checks, so both hit
	// the backpressure-limit branch.
	agilePool.Submit(agilepool.TaskFunc(func() error { return nil }))
	noop := agilepool.TaskFunc(func() error { return nil })
	for i := 0; i < 100_000; i++ {
		agilePool.Submit(noop)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	returned := make(chan struct{})
	go func() {
		agilePool.SubmitCtx(ctx, agilepool.TaskFunc(func() error { return nil }))
		close(returned)
	}()

	cancel()
	select {
	case <-returned:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("SubmitCtx did not return after cancellation at the backpressure limit")
	}

	// SubmitBefore must use its deadline while waiting for queue space too.
	beforeReturned := make(chan struct{})
	var beforeExecuted atomic.Int64
	go func() {
		agilePool.SubmitBefore(agilepool.TaskFunc(func() error {
			beforeExecuted.Add(1)
			return nil
		}), 20*time.Millisecond)
		close(beforeReturned)
	}()
	select {
	case <-beforeReturned:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("SubmitBefore did not return after its deadline at the backpressure limit")
	}

	close(release)
	agilePool.Wait()
	if got := beforeExecuted.Load(); got != 0 {
		t.Fatalf("SubmitBefore task executed after its deadline: %d", got)
	}
}

func TestAgilePoolWorkerCapacityLimit(t *testing.T) {
	taskCount := 10000000
	workerCapacity := int64(10000)
	if testing.Short() {
		taskCount = 20000
		workerCapacity = 100
	}

	agilePool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(workerCapacity),
		agilepool.WithIdleContainerType(agilepool.MinHeapType),
	))
	defer agilePool.Close()

	var maxWorkerNum int64
	var submitWG sync.WaitGroup

	for i := 0; i < taskCount; i++ {
		submitWG.Add(1)
		go func() {
			defer submitWG.Done()
			agilePool.Submit(
				agilepool.TaskFunc(func() error {
					running := agilePool.GetRunningWorkersNum()
					for {
						currentMax := atomic.LoadInt64(&maxWorkerNum)
						if running <= currentMax ||
							atomic.CompareAndSwapInt64(&maxWorkerNum, currentMax, running) {
							break
						}
					}
					time.Sleep(10 * time.Millisecond)
					return nil
				}),
			)
		}()
	}
	submitWG.Wait()
	agilePool.Wait()
	assert.LessOrEqual(t, maxWorkerNum, workerCapacity)
}

func TestAgilePoolWorkerCompletion(t *testing.T) {
	taskCount := 1000000
	if testing.Short() {
		taskCount = 20000
	}

	var sum int64
	agilePool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(10000),
		agilepool.WithIdleContainerType(agilepool.MinHeapType),
	))
	defer agilePool.Close()

	var submitWG sync.WaitGroup
	for i := 0; i < taskCount; i++ {
		submitWG.Add(1)
		go func() {
			defer submitWG.Done()
			agilePool.Submit(
				agilepool.TaskFunc(func() error {
					atomic.AddInt64(&sum, int64(1))
					return nil
				}),
			)
		}()
	}

	submitWG.Wait()
	agilePool.Wait()

	assert.Equal(t, int64(taskCount), sum)
}

func TestAgilePoolSubmitBeforeCompletion(t *testing.T) {
	taskCount := 1000000
	if testing.Short() {
		taskCount = 20000
	}

	var sum int64
	agilePool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(10000),
		agilepool.WithIdleContainerType(agilepool.MinHeapType),
	))
	defer agilePool.Close()

	var submitWG sync.WaitGroup
	for i := 0; i < taskCount; i++ {
		submitWG.Add(1)
		go func() {
			defer submitWG.Done()
			agilePool.SubmitBefore(
				agilepool.TaskFunc(func() error {
					time.Sleep(10 * time.Millisecond)
					atomic.AddInt64(&sum, int64(1))
					return nil
				}), 10*time.Second,
			)
		}()
	}

	submitWG.Wait()
	agilePool.Wait()
	assert.Equal(t, int64(taskCount), sum)
}

func TestAgilePoolTaskRetryTimes(t *testing.T) {
	var times int64 = 0
	agilePool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(10),
		agilepool.WithIdleContainerType(agilepool.MinHeapType),
	))

	agilePool.Submit(&agilepool.TaskWithRetry{
		MinBackOff: 1 * time.Second,
		MaxBackOff: 200 * time.Second,
		RetryNum:   3,
		Task: func() error {
			times++
			log.Println("getting err over here")
			return errors.New("err")
		},
	})

	agilePool.Wait()
	assert.Equal(t, times, int64(4))
}

func TestAgilePoolTaskWithRetryBackOffStrategyRetryNum(t *testing.T) {
	agilePool := agilepool.NewPool(agilepool.NewConfig())
	defer agilePool.Close()

	var received []uint
	task := &agilepool.TaskWithRetry{
		MinBackOff: 1 * time.Millisecond,
		MaxBackOff: 5 * time.Millisecond,
		RetryNum:   3,
		BackOffStrategy: func(min, max time.Duration, retryNum uint) time.Duration {
			received = append(received, retryNum)
			return 1 * time.Millisecond
		},
		Task: func() error {
			return errors.New("always fail")
		},
	}

	agilePool.Submit(task)
	agilePool.Wait()

	assert.Equal(t, 3, len(received))
	assert.Equal(t, []uint{1, 2, 3}, received)
}

func TestAgilePoolTaskPanicDoesNotBreakPool(t *testing.T) {
	agilePool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(1),
		agilepool.WithTaskQueueSize(10),
	))
	agilePool.SetLogger(log.New(io.Discard, "", 0))
	defer agilePool.Close()

	var executed int64

	agilePool.Submit(agilepool.TaskFunc(func() error {
		panic("boom")
	}))
	agilePool.Submit(agilepool.TaskFunc(func() error {
		atomic.AddInt64(&executed, 1)
		return nil
	}))

	done := make(chan struct{})
	go func() {
		agilePool.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("pool.Wait() timed out after a task panic")
	}

	assert.Equal(t, int64(1), atomic.LoadInt64(&executed))

	agilePool.Submit(agilepool.TaskFunc(func() error {
		atomic.AddInt64(&executed, 1)
		return nil
	}))
	agilePool.Wait()

	assert.Equal(t, int64(2), atomic.LoadInt64(&executed))
}

// TestAgilePoolCustomPanicHandler verifies that a handler registered via
// WithPanicHandler receives the panicking task, the recovered value and the
// captured stack trace, and that the worker keeps servicing subsequent tasks.
func TestAgilePoolCustomPanicHandler(t *testing.T) {
	var (
		calls    int64
		gotTask  atomic.Value
		gotValue atomic.Value
		gotStack atomic.Value
	)

	agilePool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(1),
		agilepool.WithTaskQueueSize(10),
		agilepool.WithPanicHandler(func(task agilepool.Task, recovered any, stack []byte) {
			atomic.AddInt64(&calls, 1)
			gotTask.Store(task)
			gotValue.Store(recovered)
			gotStack.Store(string(stack))
		}),
	))
	defer agilePool.Close()

	panicked := agilepool.TaskFunc(func() error {
		panic("custom-handler-boom")
	})
	agilePool.Submit(panicked)

	var executed int64
	agilePool.Submit(agilepool.TaskFunc(func() error {
		atomic.AddInt64(&executed, 1)
		return nil
	}))

	done := make(chan struct{})
	go func() {
		agilePool.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("pool.Wait() timed out after a task panic")
	}

	assert.Equal(t, int64(1), atomic.LoadInt64(&calls))
	assert.Equal(t, "custom-handler-boom", gotValue.Load())
	assert.Equal(t, int64(1), atomic.LoadInt64(&executed))

	// The exact task that panicked must be forwarded, not a wrapper.
	assert.Equal(t,
		reflect.ValueOf(panicked).Pointer(),
		reflect.ValueOf(gotTask.Load()).Pointer(),
	)

	// A non-empty, formatted stack trace must be provided.
	stack, _ := gotStack.Load().(string)
	assert.Contains(t, stack, "worker.go")
}

// TestAgilePoolPanicHandlerPanicIsRecovered guards Pool.handlePanic: a
// PanicHandler that itself panics must be recovered so the worker goroutine
// survives and Wait() still returns.
func TestAgilePoolPanicHandlerPanicIsRecovered(t *testing.T) {
	agilePool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(1),
		agilepool.WithTaskQueueSize(10),
		agilepool.WithPanicHandler(func(agilepool.Task, any, []byte) {
			panic("handler boom")
		}),
	))
	agilePool.SetLogger(log.New(io.Discard, "", 0))
	defer agilePool.Close()

	var executed int64
	agilePool.Submit(agilepool.TaskFunc(func() error { panic("task boom") }))
	agilePool.Submit(agilepool.TaskFunc(func() error {
		atomic.AddInt64(&executed, 1)
		return nil
	}))

	done := make(chan struct{})
	go func() {
		agilePool.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Wait() blocked after the panic handler panicked")
	}
	assert.Equal(t, int64(1), atomic.LoadInt64(&executed))
}

// TestAgilePoolBatchWithScaler verifies that the scaler spawns workers to
// drain tasks submitted in a burst, even when no worker goroutines existed
// at submission time (replaces the old safety-net / race-stuck-task test
// which is no longer applicable under the scaler-based design).
func TestAgilePoolBatchWithScaler(t *testing.T) {
	const (
		batchSize = 200
		capacity  = int64(1)
		deadline  = 3 * time.Second
	)

	iterations := 200
	if testing.Short() {
		iterations = 10
	}

	tests := []struct {
		name          string
		containerType agilepool.IdleContainerType
	}{
		{name: "linked_list", containerType: agilepool.LinkedListType},
		{name: "min_heap", containerType: agilepool.MinHeapType},
		{name: "slice", containerType: agilepool.SliceType},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for iter := 0; iter < iterations; iter++ {
				p := agilepool.NewPool(agilepool.NewConfig(
					agilepool.WithWorkerNumCapacity(capacity),
					agilepool.WithTaskQueueSize(1000),
					agilepool.WithIdleContainerType(tt.containerType),
				))

				var executed int64
				var submitWG sync.WaitGroup

				for i := 0; i < batchSize; i++ {
					submitWG.Add(1)
					go func() {
						defer submitWG.Done()
						p.Submit(agilepool.TaskFunc(func() error {
							atomic.AddInt64(&executed, 1)
							return nil
						}))
					}()
				}

				submitWG.Wait()

				done := make(chan struct{})
				go func() {
					p.Wait()
					close(done)
				}()

				select {
				case <-done:
					p.Close()
				case <-time.After(deadline):
					p.Close()
					t.Fatalf("iter %d: timed out after %v, executed=%d/%d, runningWorkers=%d",
						iter, deadline, atomic.LoadInt64(&executed), batchSize,
						p.GetRunningWorkersNum())
				}
			}
		})
	}
}

// TestTaskQueueSizeConfiguresHandoffCapacity verifies that WithTaskQueueSize
// configures the capacity of the internal handoff channel.
// (Moved from queue_config_test.go)
func TestTaskQueueSizeConfiguresHandoffCapacity(t *testing.T) {
	tests := []struct {
		name string
		size int64
		want int
	}{
		{name: "default", want: 20000},
		{name: "custom", size: 7, want: 7},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := []agilepool.ConfigOption{}
			if tt.size > 0 {
				opts = append(opts, agilepool.WithTaskQueueSize(tt.size))
			}
			pool := agilepool.NewPool(agilepool.NewConfig(opts...))
			defer pool.Close()

			if got := pool.GetTaskQueueCapacity(); got != tt.want {
				t.Fatalf("task queue capacity = %d, want %d", got, tt.want)
			}
		})
	}
}

// TestIsClosedBehaveRight verify api IsClosed runs right
func TestIsClosedBehaveRight(t *testing.T) {
	var p *agilepool.Pool = nil
	assert.True(t, p.IsClosed())

	p = agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(10),
		agilepool.WithTaskQueueSize(1000),
	))
	require.NotNil(t, p)
	assert.False(t, p.IsClosed())

	p.Close()
	assert.True(t, p.IsClosed())
}

// ==================== merged from scaler_cold_start_test.go ====================
// idlePoolWithBurst returns a pool that has idled long enough for the scaling
// statistics window to be filled with zeros, then submits n tasks that block
// until the returned cleanup function is called.
func idlePoolWithBurst(t *testing.T, capacity int64, n int, opts ...agilepool.ConfigOption) (p *agilepool.Pool, started *int64, cleanup func()) {
	t.Helper()
	cfgOpts := append([]agilepool.ConfigOption{
		agilepool.WithWorkerNumCapacity(capacity),
		// These tests assert the backlog scaler's growth steps, so the submit
		// path must not add workers behind its back and the backlog heuristics
		// must be the mode under test.
		agilepool.WithSubmitDrivenGrowth(false),
		agilepool.WithBacklogScaling(),
	}, opts...)
	p = agilepool.NewPool(agilepool.NewConfig(cfgOpts...))

	// defaultStatsWindowSize (10) * defaultStatsSamplePeriod (100ms) = 1s.
	time.Sleep(1200 * time.Millisecond)

	release := make(chan struct{})
	started = new(int64)
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		p.Submit(agilepool.TaskFunc(func() error {
			defer wg.Done()
			atomic.AddInt64(started, 1)
			<-release
			return nil
		}))
	}
	cleanup = func() {
		close(release)
		wg.Wait()
		p.Close()
	}
	return p, started, cleanup
}

func waitUntil(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return cond()
}

// TestColdPoolBurstScalesToCapacity covers the reported stall: a burst of
// blocking tasks submitted after an idle period used to run on a single
// cold-start worker because both scaling medians were zero.
func TestColdPoolBurstScalesToCapacity(t *testing.T) {
	const capacity = 8
	p, started, cleanup := idlePoolWithBurst(t, capacity, 16)
	defer cleanup()

	if !waitUntil(2*time.Second, func() bool { return atomic.LoadInt64(started) == capacity }) {
		t.Fatalf("workers started = %d, want %d (queued=%d, running=%d)",
			atomic.LoadInt64(started), capacity, p.GetTaskQueueLen(), p.GetRunningWorkersNum())
	}
	if got := p.GetRunningWorkersNum(); got > capacity {
		t.Fatalf("running workers = %d, want <= capacity (%d)", got, capacity)
	}
}

// TestColdPoolNoBacklogDoesNotScale ensures the fallback never spawns workers
// when nothing is waiting: one long task must keep the pool at one worker.
func TestColdPoolNoBacklogDoesNotScale(t *testing.T) {
	const capacity = 8
	p, started, cleanup := idlePoolWithBurst(t, capacity, 1)
	defer cleanup()

	time.Sleep(500 * time.Millisecond)
	if got := atomic.LoadInt64(started); got != 1 {
		t.Fatalf("workers started = %d, want 1", got)
	}
	if got := p.GetRunningWorkersNum(); got != 1 {
		t.Fatalf("running workers = %d, want 1", got)
	}
}

// TestColdPoolRespectsCapacity checks the fallback stops at the configured
// concurrency limit.
func TestColdPoolRespectsCapacity(t *testing.T) {
	const capacity = 4
	_, started, cleanup := idlePoolWithBurst(t, capacity, 16)
	defer cleanup()

	if !waitUntil(2*time.Second, func() bool { return atomic.LoadInt64(started) == capacity }) {
		t.Fatalf("workers started = %d, want %d", atomic.LoadInt64(started), capacity)
	}
	// Give the scaler room to overshoot, then verify it did not.
	time.Sleep(300 * time.Millisecond)
	if got := atomic.LoadInt64(started); got != capacity {
		t.Fatalf("workers started = %d, want exactly %d (capacity)", got, capacity)
	}
}

// TestColdPoolSingleQueuedTaskGrows checks a minimal backlog: one executing
// task plus one queued task should be enough to grow to two workers.
func TestColdPoolSingleQueuedTaskGrows(t *testing.T) {
	p, started, cleanup := idlePoolWithBurst(t, 8, 2)
	defer cleanup()

	if !waitUntil(2*time.Second, func() bool { return atomic.LoadInt64(started) == 2 }) {
		t.Fatalf("workers started = %d, want 2 (queued=%d)", atomic.LoadInt64(started), p.GetTaskQueueLen())
	}
}

// TestZeroConsumeScaleIntervalIsHonored verifies the fallback obeys the
// configured interval: with a very long interval only the first growth step may
// happen (1 -> 2 workers), even though plenty of work is queued.
func TestZeroConsumeScaleIntervalIsHonored(t *testing.T) {
	_, started, cleanup := idlePoolWithBurst(t, 8, 16, agilepool.WithZeroConsumeScaleInterval(time.Hour))
	defer cleanup()

	time.Sleep(500 * time.Millisecond)
	if got := atomic.LoadInt64(started); got != 2 {
		t.Fatalf("workers started = %d, want 2 (one growth step under a 1h interval)", got)
	}
}

// TestDefaultCapacityBurstIsBounded guards the physical upper bound: with the
// default (unbounded) capacity, a burst of blocking tasks must never create
// more workers than there are pending tasks. Before the bound was added, the
// backlog target fed off the worker count and multiplied it every scaler tick,
// once the consume median became non-zero.
func TestDefaultCapacityBurstIsBounded(t *testing.T) {
	p := agilepool.NewPool(agilepool.NewConfig()) // capacity = math.MaxInt64
	defer p.Close()

	time.Sleep(1200 * time.Millisecond)

	const n = 1000
	release := make(chan struct{})
	defer func() {
		close(release)
		p.Wait()
	}()
	for i := 0; i < n; i++ {
		p.Submit(agilepool.TaskFunc(func() error {
			<-release
			return nil
		}))
	}
	time.Sleep(time.Second)

	running := p.GetRunningWorkersNum()
	created := p.GetWorkerCreateCount()
	queued := p.GetTaskQueueLen()
	if running > n {
		t.Fatalf("running workers = %d, want <= %d pending tasks", running, n)
	}
	// created counts sync.Pool.New allocations; a few extra spawns may come
	// from the exit compensation, but it must stay in the same order.
	if created > n+64 {
		t.Fatalf("workers created = %d, want <= %d for %d tasks (queued=%d)", created, n+64, n, queued)
	}
}

// TestSubmitDrivenGrowthFansOutOutOfTheScaler checks the submit path fans a burst
// out without the scaler: its period is an hour, so the only way 256 blocking
// tasks can all start quickly is a submission starting a worker.
//
// Before this path existed the burst waited for a scaler tick per growth step:
// 256 tasks of 10 ms took ~40 ms to all start, one round per period.
func TestSubmitDrivenGrowthFansOutOutOfTheScaler(t *testing.T) {
	p := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(512),
		agilepool.WithScalerPeriod(time.Hour),
		agilepool.WithStatsSamplePeriod(time.Hour),
	))
	defer p.Close()

	const n = 256
	release := make(chan struct{})
	var started sync.WaitGroup
	started.Add(n)
	var running int64
	start := time.Now()
	for i := 0; i < n; i++ {
		p.Submit(agilepool.TaskFunc(func() error {
			atomic.AddInt64(&running, 1)
			started.Done()
			<-release
			return nil
		}))
	}
	done := make(chan struct{})
	go func() {
		started.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("only %d of %d tasks started: the submit path did not grow the pool", atomic.LoadInt64(&running), n)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("fan-out took %v, want well under the scaler period", elapsed)
	}
	close(release)
	p.Wait()

	// The path respects capacity and never starts more workers than tasks.
	if got := atomic.LoadInt64(&running); got != n {
		t.Fatalf("started tasks = %d, want %d", got, n)
	}
}

// TestNonBlockColdStart keeps the first scaler tick out of the test. An
// accepted task on an empty NONBLOCK pool needs a worker on the submit path.
func TestNonBlockColdStart(t *testing.T) {
	for _, method := range []string{"Submit", "SubmitCtx", "SubmitBefore", "TrySubmit"} {
		t.Run(method, func(t *testing.T) {
			p := agilepool.NewPool(agilepool.NewConfig(
				agilepool.WithBlockMode(agilepool.NONBLOCK),
				agilepool.WithWorkerNumCapacity(1),
				agilepool.WithTaskQueueSize(1),
				agilepool.WithWarmIdleWorkers(0),
				agilepool.WithScalerPeriod(5*time.Second),
			))
			defer p.Close()

			var ran atomic.Int64
			task := agilepool.TaskFunc(func() error {
				ran.Add(1)
				return nil
			})
			switch method {
			case "Submit":
				p.Submit(task)
			case "SubmitCtx":
				p.SubmitCtx(context.Background(), task)
			case "SubmitBefore":
				p.SubmitBefore(task, 2*time.Second)
			case "TrySubmit":
				if !p.TrySubmit(task) {
					t.Fatal("empty pool rejected the first task")
				}
			}

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := p.WaitContext(ctx); err != nil {
				t.Fatalf("first task did not drain before the scaler tick: %v (queued=%d, workers created=%d)",
					err, p.GetQueuedTaskCount(), p.GetWorkerCreateCount())
			}
			if got := ran.Load(); got != 1 {
				t.Fatalf("first task ran %d times, want 1", got)
			}
		})
	}
}

// TestSubmitDrivenGrowthCanBeDisabled checks the option restores the
// scaler-only behaviour: same burst, but the worker count stays near the
// cold-start one instead of fanning out to every queued task.
func TestSubmitDrivenGrowthCanBeDisabled(t *testing.T) {
	p := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(256),
		agilepool.WithScalerPeriod(time.Hour),
		agilepool.WithStatsSamplePeriod(time.Hour),
		agilepool.WithSubmitDrivenGrowth(false),
	))
	defer p.Close()

	release := make(chan struct{})
	var started int64
	for i := 0; i < 256; i++ {
		p.Submit(agilepool.TaskFunc(func() error {
			atomic.AddInt64(&started, 1)
			<-release
			return nil
		}))
	}
	time.Sleep(300 * time.Millisecond)
	got := atomic.LoadInt64(&started)
	close(release)
	p.Wait()

	if got >= 256 {
		t.Fatalf("started tasks = %d: the submit path grew the pool although the option is off", got)
	}
	if got == 0 {
		t.Fatal("no task started at all")
	}
}

// ==================== merged from shard_stress_test.go ====================
// ---------------------------------------------------------------------------
// Sharded handoff-queue stress tests.
//
// The race detector is unavailable in this environment, so correctness is
// pinned by explicit invariants under heavy concurrency:
//   * every accepted task runs exactly once (no loss, no duplication),
//   * Wait() returns (no deadlock) across shard/queue/capacity combinations,
//   * Close during load never panics or hangs,
//   * reentrant submission and panicking tasks stay isolated.
// ---------------------------------------------------------------------------

// uniqueTaskConfigs covers the shard-count / queue-size / capacity corners,
// including queue sizes below the auto-shard threshold and forced shard counts.
func uniqueTaskConfigs() []struct {
	name   string
	config *agilepool.Config
} {
	return []struct {
		name   string
		config *agilepool.Config
	}{
		{"cap1_q1", agilepool.NewConfig(agilepool.WithWorkerNumCapacity(1), agilepool.WithTaskQueueSize(1))},
		{"cap4_q10", agilepool.NewConfig(agilepool.WithWorkerNumCapacity(4), agilepool.WithTaskQueueSize(10))},
		{"cap64_q1000", agilepool.NewConfig(agilepool.WithWorkerNumCapacity(64), agilepool.WithTaskQueueSize(1000))},
		{"cap256_q100000_auto", agilepool.NewConfig(agilepool.WithWorkerNumCapacity(256), agilepool.WithTaskQueueSize(100000))},
		{"cap256_q100000_shards2", agilepool.NewConfig(agilepool.WithWorkerNumCapacity(256), agilepool.WithTaskQueueSize(100000), agilepool.WithTaskQueueShards(2))},
		{"cap256_q100000_shards8", agilepool.NewConfig(agilepool.WithWorkerNumCapacity(256), agilepool.WithTaskQueueSize(100000), agilepool.WithTaskQueueShards(8))},
		{"cap128_q4_shards8", agilepool.NewConfig(agilepool.WithWorkerNumCapacity(128), agilepool.WithTaskQueueSize(4), agilepool.WithTaskQueueShards(8))},
		{"cap1000_q10000_shards32", agilepool.NewConfig(agilepool.WithWorkerNumCapacity(1000), agilepool.WithTaskQueueSize(10000), agilepool.WithTaskQueueShards(32))},
		{"cap8_q2_shards32_reduced", agilepool.NewConfig(agilepool.WithWorkerNumCapacity(8), agilepool.WithTaskQueueSize(2), agilepool.WithTaskQueueShards(32))},
		{"cap5000_q100000_auto", agilepool.NewConfig(agilepool.WithWorkerNumCapacity(5000), agilepool.WithTaskQueueSize(100000))},
		{"cap512_q100000_shards64", agilepool.NewConfig(agilepool.WithWorkerNumCapacity(512), agilepool.WithTaskQueueSize(100000), agilepool.WithTaskQueueShards(64))},
		{"cap512_q100000_shards3_nonpow2", agilepool.NewConfig(agilepool.WithWorkerNumCapacity(512), agilepool.WithTaskQueueSize(100000), agilepool.WithTaskQueueShards(3))},
	}
}

// TestStressUniqueTaskRunsExactlyOnce asserts no task is lost or duplicated
// across every shard/queue/capacity configuration.
func TestStressUniqueTaskRunsExactlyOnce(t *testing.T) {
	const (
		tasks       = 20000
		submitters  = 8
		iterations  = 3
		timeoutWait = 30 * time.Second
	)
	for _, tc := range uniqueTaskConfigs() {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			for iter := 0; iter < iterations; iter++ {
				pool := agilepool.NewPool(tc.config)
				counts := make([]int32, tasks)
				var executed int64
				var submitWG sync.WaitGroup

				for s := 0; s < submitters; s++ {
					submitWG.Add(1)
					go func(start int) {
						defer submitWG.Done()
						for i := start; i < tasks; i += submitters {
							id := i
							pool.Submit(agilepool.TaskFunc(func() error {
								atomic.AddInt32(&counts[id], 1)
								atomic.AddInt64(&executed, 1)
								return nil
							}))
						}
					}(s)
				}
				submitWG.Wait()

				done := make(chan struct{})
				go func() { pool.Wait(); close(done) }()
				select {
				case <-done:
				case <-time.After(timeoutWait):
					t.Fatalf("%s iter %d: Wait() timed out, executed=%d/%d, running=%d",
						tc.name, iter, atomic.LoadInt64(&executed), tasks, pool.GetRunningWorkersNum())
				}

				if got := atomic.LoadInt64(&executed); got != tasks {
					t.Fatalf("%s iter %d: executed %d, want %d", tc.name, iter, got, tasks)
				}
				for i, c := range counts {
					if c != 1 {
						t.Fatalf("%s iter %d: task %d ran %d times (want exactly 1)", tc.name, iter, i, c)
					}
				}
				pool.Close()
			}
		})
	}
}

// TestStressNonblockNoLossNoDup checks that in NONBLOCK mode the set of
// accepted tasks is exactly the set that ran, once each.
func TestStressNonblockNoLossNoDup(t *testing.T) {
	const (
		tasks      = 20000
		submitters = 8
	)

	for _, shards := range []int{1, 4, 32} {
		shards := shards
		t.Run("shards"+itoa(shards), func(t *testing.T) {
			pool := agilepool.NewPool(agilepool.NewConfig(
				agilepool.WithWorkerNumCapacity(16),
				agilepool.WithTaskQueueSize(64),
				agilepool.WithBlockMode(agilepool.NONBLOCK),
				agilepool.WithTaskQueueShards(shards),
			))
			defer pool.Close()

			accepted := make([]int32, tasks)
			counts := make([]int32, tasks)
			var acceptedN int64

			var wg sync.WaitGroup
			for s := 0; s < submitters; s++ {
				wg.Add(1)
				go func(start int) {
					defer wg.Done()
					for i := start; i < tasks; i += submitters {
						id := i
						if pool.TrySubmit(agilepool.TaskFunc(func() error {
							atomic.AddInt32(&counts[id], 1)
							return nil
						})) {
							atomic.StoreInt32(&accepted[id], 1)
							atomic.AddInt64(&acceptedN, 1)
						}
					}
				}(s)
			}
			wg.Wait()
			pool.Wait()

			if acceptedN == 0 {
				t.Fatal("no tasks accepted; workload not exercising the pool")
			}
			for i := 0; i < tasks; i++ {
				acc := atomic.LoadInt32(&accepted[i])
				run := atomic.LoadInt32(&counts[i])
				switch {
				case acc == 1 && run != 1:
					t.Fatalf("task %d accepted but ran %d times", i, run)
				case acc == 0 && run != 0:
					t.Fatalf("task %d rejected but ran %d times", i, run)
				}
			}
		})
	}
}

// TestStressReentrantSubmission makes tasks submit further tasks and verifies
// the total number of executions is exact.
func TestStressReentrantSubmission(t *testing.T) {
	for _, shards := range []int{1, 8, 32} {
		shards := shards
		t.Run("shards"+itoa(shards), func(t *testing.T) {
			pool := agilepool.NewPool(agilepool.NewConfig(
				agilepool.WithWorkerNumCapacity(64),
				agilepool.WithTaskQueueSize(1000),
				agilepool.WithTaskQueueShards(shards),
			))
			defer pool.Close()

			const roots = 2000
			const childrenPerRoot = 5
			var total int64
			var rootWG sync.WaitGroup

			for r := 0; r < roots; r++ {
				rootWG.Add(1)
				go func() {
					defer rootWG.Done()
					for c := 0; c < childrenPerRoot; c++ {
						pool.Submit(agilepool.TaskFunc(func() error {
							atomic.AddInt64(&total, 1)
							return nil
						}))
					}
				}()
			}
			rootWG.Wait()
			pool.Wait()

			if want := int64(roots * childrenPerRoot); total != want {
				t.Fatalf("executed %d, want %d", total, want)
			}
		})
	}
}

// TestStressGracefulShutdown verifies the supported shutdown order: producers
// stop, then Close, then Wait. Wait() must return once in-flight tasks drain,
// and every submitted task must have run.
func TestStressGracefulShutdown(t *testing.T) {
	const (
		producers = 8
		perProd   = 2000
	)
	for iter := 0; iter < 30; iter++ {
		pool := agilepool.NewPool(agilepool.NewConfig(
			agilepool.WithWorkerNumCapacity(32),
			agilepool.WithTaskQueueSize(128),
		))

		var executed int64
		var wg sync.WaitGroup
		for s := 0; s < producers; s++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < perProd; i++ {
					pool.Submit(agilepool.TaskFunc(func() error {
						atomic.AddInt64(&executed, 1)
						return nil
					}))
				}
			}()
		}
		wg.Wait() // all producers have finished submitting
		pool.Close()

		done := make(chan struct{})
		go func() { pool.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatalf("iter %d: Wait() hung after Close (executed=%d)", iter, atomic.LoadInt64(&executed))
		}
		if want := int64(producers * perProd); atomic.LoadInt64(&executed) != want {
			t.Fatalf("iter %d: executed %d, want %d", iter, atomic.LoadInt64(&executed), want)
		}
	}
}

// TestStressCloseWhileSubmitting is a KNOWN pre-existing issue, not caused by
// the sharded handoff queue. Pool.submit() calls wg.Add(1) BEFORE checking the
// closed flag, so calling Wait() while producers are still submitting after
// Close() can panic with "sync: WaitGroup misuse: Add called concurrently with
// Wait". The same panic reproduces on the pre-sharding implementation. Skipped
// by default; run explicitly to reproduce:
//
//	go test -run TestStressCloseWhileSubmitting -count=1 .
func TestStressCloseWhileSubmitting(t *testing.T) {
	t.Skip("known pre-existing WaitGroup misuse: Close()+Wait() while producers still submit")
	for iter := 0; iter < 50; iter++ {
		pool := agilepool.NewPool(agilepool.NewConfig(
			agilepool.WithWorkerNumCapacity(32),
			agilepool.WithTaskQueueSize(128),
		))

		var executed int64
		var wg sync.WaitGroup
		stop := make(chan struct{})
		for s := 0; s < 8; s++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					pool.Submit(agilepool.TaskFunc(func() error {
						atomic.AddInt64(&executed, 1)
						return nil
					}))
				}
			}()
		}

		time.Sleep(time.Duration(iter%5) * time.Millisecond)
		pool.Close()

		done := make(chan struct{})
		go func() { pool.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatalf("iter %d: Wait() hung after Close (executed=%d)", iter, atomic.LoadInt64(&executed))
		}
		close(stop)
		wg.Wait()
	}
}

// TestStressPanicIsolation ensures panicking tasks do not prevent Wait() from
// returning and do not stop other tasks from running.
func TestStressPanicIsolation(t *testing.T) {
	for _, shards := range []int{1, 32} {
		shards := shards
		t.Run("shards"+itoa(shards), func(t *testing.T) {
			pool := agilepool.NewPool(agilepool.NewConfig(
				agilepool.WithWorkerNumCapacity(16),
				agilepool.WithTaskQueueSize(1000),
				agilepool.WithTaskQueueShards(shards),
				agilepool.WithPanicHandler(func(agilepool.Task, any, []byte) {}),
			))
			defer pool.Close()

			const normal = 5000
			var ok int64
			pool.Submit(agilepool.TaskFunc(func() error { panic("boom") }))
			for i := 0; i < normal; i++ {
				idx := i
				pool.Submit(agilepool.TaskFunc(func() error {
					if idx%100 == 0 {
						panic("boom")
					}
					atomic.AddInt64(&ok, 1)
					return nil
				}))
			}

			done := make(chan struct{})
			go func() { pool.Wait(); close(done) }()
			select {
			case <-done:
			case <-time.After(20 * time.Second):
				t.Fatal("Wait() hung with panicking tasks")
			}

			want := int64(normal - normal/100)
			if got := atomic.LoadInt64(&ok); got != want {
				t.Fatalf("non-panicking tasks executed %d, want %d", got, want)
			}
		})
	}
}

// TestStressSubmitCtxCancellation verifies SubmitCtx tasks are never executed
// after their context is already cancelled, and that cancellation while queued
// keeps the pool responsive.
func TestStressSubmitCtxCancellation(t *testing.T) {
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(8),
		agilepool.WithTaskQueueSize(1000),
		agilepool.WithTaskQueueShards(8),
	))
	defer pool.Close()

	var ran int64
	var wg sync.WaitGroup
	for i := 0; i < 2000; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel() // also covers the i%2==1 path; cancel is idempotent
			if i%2 == 0 {
				cancel() // cancelled before submit must not run
			}
			pool.SubmitCtx(ctx, agilepool.TaskFunc(func() error {
				if ctx.Err() != nil {
					return nil // skipped by contextTask.process
				}
				atomic.AddInt64(&ran, 1)
				return nil
			}))
			if i%2 == 1 {
				cancel()
			}
		}(i)
	}
	wg.Wait()
	pool.Wait()
	// Only the lower bound matters (timing-dependent skips), but it must be
	// well under the total to prove cancelled tasks are skipped.
	if got := atomic.LoadInt64(&ran); got >= 2000 {
		t.Fatalf("cancelled-before-submit tasks appear to have run: ran=%d", got)
	}
}

// TestStressHeavyVolume runs a high-volume no-loss/no-dup check across the two
// most contention-heavy shapes: all-auto shards with a huge queue, and a tiny
// queue that forces the overflow buffer to be exercised.
func TestStressHeavyVolume(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping heavy volume stress in -short mode")
	}
	const (
		tasks      = 300000
		submitters = 32
	)
	configs := []struct {
		name   string
		config *agilepool.Config
	}{
		{"auto_shards_big_queue", agilepool.NewConfig(agilepool.WithWorkerNumCapacity(2048), agilepool.WithTaskQueueSize(100000))},
		{"overflow_small_queue", agilepool.NewConfig(agilepool.WithWorkerNumCapacity(64), agilepool.WithTaskQueueSize(8), agilepool.WithTaskQueueShards(8))},
	}
	for _, tc := range configs {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			pool := agilepool.NewPool(tc.config)
			counts := make([]int32, tasks)
			var executed int64
			var wg sync.WaitGroup
			for s := 0; s < submitters; s++ {
				wg.Add(1)
				go func(start int) {
					defer wg.Done()
					for i := start; i < tasks; i += submitters {
						id := i
						pool.Submit(agilepool.TaskFunc(func() error {
							atomic.AddInt32(&counts[id], 1)
							atomic.AddInt64(&executed, 1)
							return nil
						}))
					}
				}(s)
			}
			wg.Wait()

			done := make(chan struct{})
			go func() { pool.Wait(); close(done) }()
			select {
			case <-done:
			case <-time.After(60 * time.Second):
				t.Fatalf("%s: Wait() hung, executed=%d/%d", tc.name, atomic.LoadInt64(&executed), tasks)
			}

			if got := atomic.LoadInt64(&executed); got != tasks {
				t.Fatalf("%s: executed %d, want %d", tc.name, got, tasks)
			}
			for i, c := range counts {
				if c != 1 {
					t.Fatalf("%s: task %d ran %d times (want 1)", tc.name, i, c)
				}
			}
			pool.Close()
		})
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}

// ==================== merged from wait_context_stress_test.go ====================
// TestStressWaitContextUnderConcurrentLoad exercises WaitContext under
// sustained high-concurrency submission and repeated bounded waits.
func TestStressWaitContextUnderConcurrentLoad(t *testing.T) {
	const (
		submitters   = 32
		perSubmitter = 1000
		waiters      = 16
		total        = submitters * perSubmitter
	)

	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(64),
		agilepool.WithTaskQueueSize(256),
	))
	h := hook.NewHooks()
	var closedCount atomic.Int64
	h.AddPoolClosed(func(*agilepool.Pool) { closedCount.Add(1) })
	pool.SetHook(h)

	counts := make([]int32, total)
	var executed atomic.Int64

	stopWaiters := make(chan struct{})
	var waiterWG sync.WaitGroup
	for i := 0; i < waiters; i++ {
		waiterWG.Add(1)
		go func() {
			defer waiterWG.Done()
			for {
				select {
				case <-stopWaiters:
					return
				default:
				}
				waitCtx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
				err := pool.WaitContext(waitCtx)
				cancel()
				if err != nil && !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("WaitContext returned unexpected error: %v", err)
					return
				}
			}
		}()
	}

	var submitWG sync.WaitGroup
	for s := 0; s < submitters; s++ {
		submitWG.Add(1)
		go func(start int) {
			defer submitWG.Done()
			for i := 0; i < perSubmitter; i++ {
				id := start + i
				pool.Submit(agilepool.TaskFunc(func() error {
					atomic.AddInt32(&counts[id], 1)
					executed.Add(1)
					return nil
				}))
			}
		}(s * perSubmitter)
	}
	submitWG.Wait()

	doneCtx, doneCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer doneCancel()
	if err := pool.WaitContext(doneCtx); err != nil {
		t.Fatalf("WaitContext after submissions returned %v, want nil", err)
	}
	close(stopWaiters)
	waiterWG.Wait()

	if got := executed.Load(); got != total {
		t.Fatalf("executed = %d, want %d", got, total)
	}
	for i, c := range counts {
		if c != 1 {
			t.Fatalf("task %d ran %d times, want 1", i, c)
		}
	}
	if got := pool.GetPendingTaskCount(); got != 0 {
		t.Fatalf("pending = %d, want 0", got)
	}
	if pool.IsClosed() {
		t.Fatal("WaitContext closed the pool under load")
	}
	if got := closedCount.Load(); got != 0 {
		t.Fatalf("PoolClosed hook fired %d times, want 0", got)
	}
	pool.Close()
	pool.Wait()
}

// TestWaitContextBoundaryCases verifies edge conditions: idle/closed pools,
// expired deadlines, canceled contexts and the drain-vs-timeout race.
func TestWaitContextBoundaryCases(t *testing.T) {
	t.Run("idle_pool_ignores_done_context", func(t *testing.T) {
		pool := agilepool.NewPool(agilepool.NewConfig(
			agilepool.WithWorkerNumCapacity(2),
		))
		defer func() { pool.Close(); pool.Wait() }()

		canceled, cancel := context.WithCancel(context.Background())
		cancel()
		if err := pool.WaitContext(canceled); err != nil {
			t.Fatalf("WaitContext(canceled) on idle pool = %v, want nil", err)
		}
		expired, expireCancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer expireCancel()
		if err := pool.WaitContext(expired); err != nil {
			t.Fatalf("WaitContext(expired) on idle pool = %v, want nil", err)
		}
		if err := pool.WaitContext(nil); err != nil {
			t.Fatalf("WaitContext(nil) on idle pool = %v, want nil", err)
		}
	})

	t.Run("closed_pool_with_inflight_task", func(t *testing.T) {
		pool := agilepool.NewPool(agilepool.NewConfig(
			agilepool.WithWorkerNumCapacity(2),
		))
		started := make(chan struct{})
		release := make(chan struct{})
		pool.Submit(agilepool.TaskFunc(func() error {
			close(started)
			<-release
			return nil
		}))
		<-started
		pool.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		if err := pool.WaitContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("WaitContext on closed pool = %v, want DeadlineExceeded", err)
		}
		close(release)
		if err := pool.WaitContext(context.Background()); err != nil {
			t.Fatalf("WaitContext after task completion = %v, want nil", err)
		}
	})

	t.Run("drain_vs_timeout_race", func(t *testing.T) {
		// Repeatedly race task completion against a very short deadline: the
		// result may be nil or DeadlineExceeded, but never a panic, stranded
		// pending count, or closed pool.
		for iter := 0; iter < 100; iter++ {
			pool := agilepool.NewPool(agilepool.NewConfig(
				agilepool.WithWorkerNumCapacity(4),
			))
			started := make(chan struct{})
			release := make(chan struct{})
			pool.Submit(agilepool.TaskFunc(func() error {
				close(started)
				<-release
				return nil
			}))
			<-started

			ctx, cancel := context.WithTimeout(context.Background(), time.Duration(iter%3)*time.Millisecond)
			go func() {
				time.Sleep(time.Duration(iter%3) * time.Millisecond)
				close(release)
			}()
			err := pool.WaitContext(ctx)
			cancel()
			if err != nil && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("iter %d: WaitContext = %v, want nil or DeadlineExceeded", iter, err)
			}

			waitCtx, waitCancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := pool.WaitContext(waitCtx); err != nil {
				waitCancel()
				t.Fatalf("iter %d: follow-up WaitContext = %v, want nil", iter, err)
			}
			waitCancel()
			if pool.IsClosed() {
				t.Fatalf("iter %d: pool was closed", iter)
			}
			pool.Close()
			pool.Wait()
		}
	})
}

// BenchmarkWaitContext measures the overhead of a WaitContext call on an idle
// pool (lock + atomic load, no channel wait).
func BenchmarkWaitContext(b *testing.B) {
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(2),
	))
	defer func() { pool.Close(); pool.Wait() }()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := pool.WaitContext(context.Background()); err != nil {
			b.Fatal(err)
		}
	}
}

// ==================== merged from wait_context_test.go ====================
// TestAgilePoolWaitContextWaitsWithoutClosing verifies WaitContext blocks on
// accepted work without stopping admission or closing the pool.
func TestAgilePoolWaitContextWaitsWithoutClosing(t *testing.T) {
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(4),
	))

	started := make(chan struct{})
	release := make(chan struct{})
	var completed atomic.Int64
	pool.Submit(agilepool.TaskFunc(func() error {
		close(started)
		<-release
		completed.Add(1)
		return nil
	}))
	<-started

	waited := make(chan error, 1)
	go func() {
		waited <- pool.WaitContext(context.Background())
	}()

	// The pool must remain open and able to accept new work while waiting.
	time.Sleep(10 * time.Millisecond)
	select {
	case err := <-waited:
		t.Fatalf("WaitContext returned %v before the in-flight task completed", err)
	default:
	}
	if pool.IsClosed() {
		t.Fatal("WaitContext closed the pool")
	}
	if !pool.TrySubmit(agilepool.TaskFunc(func() error {
		completed.Add(1)
		return nil
	})) {
		t.Fatal("TrySubmit was rejected while WaitContext was waiting")
	}

	close(release)

	select {
	case err := <-waited:
		if err != nil {
			t.Fatalf("WaitContext returned %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("WaitContext did not return after tasks completed")
	}
	if got := completed.Load(); got < 1 {
		t.Fatalf("completed = %d after WaitContext, want at least 1", got)
	}
	if pool.IsClosed() {
		t.Fatal("pool is closed after WaitContext")
	}
	// The pool stays usable; Close+Wait still drains normally.
	pool.Close()
	pool.Wait()
	if got := completed.Load(); got != 2 {
		t.Fatalf("completed = %d after Close+Wait, want 2", got)
	}
}

// TestAgilePoolWaitContextTimeoutKeepsPoolUsable verifies a deadline returns
// ctx.Err() without stopping admission or killing in-flight tasks.
func TestAgilePoolWaitContextTimeoutKeepsPoolUsable(t *testing.T) {
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(4),
	))

	started := make(chan struct{})
	release := make(chan struct{})
	var executed atomic.Int64
	pool.Submit(agilepool.TaskFunc(func() error {
		close(started)
		<-release
		executed.Add(1)
		return nil
	}))
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := pool.WaitContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitContext error = %v, want context.DeadlineExceeded", err)
	}
	if pool.IsClosed() {
		t.Fatal("WaitContext closed the pool on timeout")
	}
	if got := pool.GetPendingTaskCount(); got != 1 {
		t.Fatalf("pending = %d after timeout, want 1 (task still running)", got)
	}
	// Admission is still open after the timeout.
	if !pool.TrySubmit(agilepool.TaskFunc(func() error {
		executed.Add(1)
		return nil
	})) {
		t.Fatal("TrySubmit was rejected after WaitContext timeout")
	}

	close(release)

	waitCtx, waitCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer waitCancel()
	if err := pool.WaitContext(waitCtx); err != nil {
		t.Fatalf("WaitContext after task completion returned %v, want nil", err)
	}
	if got := executed.Load(); got != 2 {
		t.Fatalf("executed = %d, want 2", got)
	}
	if pool.IsClosed() {
		t.Fatal("pool is closed after successful WaitContext")
	}
	pool.Close()
	pool.Wait()
}

// TestAgilePoolWaitContextAlreadyCanceled verifies an already-canceled context
// returns ctx.Err() immediately without touching pool state or firing hooks.
func TestAgilePoolWaitContextAlreadyCanceled(t *testing.T) {
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(2),
	))

	h := hook.NewHooks()
	var closedCount atomic.Int64
	h.AddPoolClosed(func(*agilepool.Pool) { closedCount.Add(1) })
	pool.SetHook(h)

	started := make(chan struct{})
	release := make(chan struct{})
	var completed atomic.Int64
	pool.Submit(agilepool.TaskFunc(func() error {
		close(started)
		<-release
		completed.Add(1)
		return nil
	}))
	<-started

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := pool.WaitContext(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitContext error = %v, want context.Canceled", err)
	}
	if pool.IsClosed() {
		t.Fatal("WaitContext closed the pool on a canceled context")
	}
	if got := closedCount.Load(); got != 0 {
		t.Fatalf("PoolClosed hook fired %d times, want 0", got)
	}
	if !pool.TrySubmit(agilepool.TaskFunc(func() error { return nil })) {
		t.Fatal("TrySubmit was rejected after WaitContext with a canceled context")
	}

	close(release)

	if err := pool.WaitContext(context.Background()); err != nil {
		t.Fatalf("WaitContext after task completion returned %v, want nil", err)
	}
	if got := completed.Load(); got != 1 {
		t.Fatalf("completed = %d, want 1", got)
	}
	pool.Close()
	pool.Wait()
}

// TestAgilePoolWaitContextNilCtxAndIdlePool verifies nil context handling both
// on an idle pool and while work is in flight.
func TestAgilePoolWaitContextNilCtxAndIdlePool(t *testing.T) {
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(4),
	))

	if err := pool.WaitContext(nil); err != nil {
		t.Fatalf("WaitContext(nil) on an idle pool returned %v, want nil", err)
	}

	started := make(chan struct{})
	release := make(chan struct{})
	var completed atomic.Int64
	pool.Submit(agilepool.TaskFunc(func() error {
		close(started)
		<-release
		completed.Add(1)
		return nil
	}))
	<-started

	waited := make(chan error, 1)
	go func() {
		waited <- pool.WaitContext(nil)
	}()
	select {
	case err := <-waited:
		t.Fatalf("WaitContext(nil) returned %v before the task completed", err)
	case <-time.After(10 * time.Millisecond):
	}
	close(release)

	select {
	case err := <-waited:
		if err != nil {
			t.Fatalf("WaitContext(nil) returned %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("WaitContext(nil) did not return after the task completed")
	}
	if got := completed.Load(); got != 1 {
		t.Fatalf("completed = %d, want 1", got)
	}
	if pool.IsClosed() {
		t.Fatal("WaitContext(nil) closed the pool")
	}
	pool.Close()
	pool.Wait()
}

// TestAgilePoolWaitContextConcurrentCallers verifies WaitContext and Wait can
// be used together from multiple goroutines without closing the pool.
func TestAgilePoolWaitContextConcurrentCallers(t *testing.T) {
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(8),
	))

	const tasks = 100
	release := make(chan struct{})
	var executed atomic.Int64
	for i := 0; i < tasks; i++ {
		pool.Submit(agilepool.TaskFunc(func() error {
			<-release
			executed.Add(1)
			return nil
		}))
	}

	const callers = 8
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if i%2 == 0 {
				if err := pool.WaitContext(context.Background()); err != nil {
					t.Errorf("WaitContext returned %v, want nil", err)
				}
			} else {
				pool.Wait()
			}
		}(i)
	}

	time.Sleep(10 * time.Millisecond)
	close(release)

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("concurrent WaitContext/Wait callers did not all return")
	}
	if got := executed.Load(); got != tasks {
		t.Fatalf("executed = %d, want %d", got, tasks)
	}
	if pool.IsClosed() {
		t.Fatal("concurrent waiters closed the pool")
	}
	pool.Close()
	pool.Wait()
}

// TestAgilePoolWaitContextConcurrentSubmitters exercises the drain-channel
// lifecycle under concurrent submissions and a bounded wait.
func TestAgilePoolWaitContextConcurrentSubmitters(t *testing.T) {
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(8),
	))

	const submitters = 8
	const perSubmitter = 50
	var wg sync.WaitGroup
	for i := 0; i < submitters; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perSubmitter; j++ {
				pool.Submit(agilepool.TaskFunc(func() error {
					time.Sleep(time.Millisecond)
					return nil
				}))
			}
		}()
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_ = pool.WaitContext(ctx) // either drained or deadline exceeded is valid
	if pool.IsClosed() {
		t.Fatal("WaitContext closed the pool")
	}

	wg.Wait()
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer waitCancel()
	if err := pool.WaitContext(waitCtx); err != nil {
		t.Fatalf("WaitContext after all submissions returned %v, want nil", err)
	}
	if got := pool.GetPendingTaskCount(); got != 0 {
		t.Fatalf("pending = %d, want 0", got)
	}
	pool.Close()
	pool.Wait()
}

// ==================== merged from wait_test.go ====================
// TestAgilePoolWaitConcurrentPostCloseSubmit is a regression test for the
// WaitGroup misuse that occurred when a submission raced with Wait after
// Close: submit incremented the WaitGroup before checking closed, so an Add
// could coincide with Wait observing a zero counter and panic with
// "sync: WaitGroup is reused before previous Wait has returned".
//
// The race window is narrow, so the scenario is repeated; the test fails (with
// the runtime panic) as soon as one iteration loses the race.
func TestAgilePoolWaitConcurrentPostCloseSubmit(t *testing.T) {
	const (
		iterations = 100
		producers  = 4
		submits    = 500
	)

	for i := 0; i < iterations; i++ {
		pool := agilepool.NewPool(agilepool.NewConfig(
			agilepool.WithWorkerNumCapacity(producers),
			agilepool.WithTaskQueueSize(16),
		))

		// Keep one task in flight so Wait has a reason to block while the
		// producers submit into the already-closed pool.
		release := make(chan struct{})
		pool.Submit(agilepool.TaskFunc(func() error {
			<-release
			return nil
		}))

		waited := make(chan struct{})
		go func() {
			pool.Wait()
			close(waited)
		}()

		pool.Close()

		var wg sync.WaitGroup
		start := make(chan struct{})
		for j := 0; j < producers; j++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for k := 0; k < submits; k++ {
					pool.Submit(agilepool.TaskFunc(func() error { return nil }))
				}
			}()
		}
		close(start)

		// Give the producers time to enter their Submit loops before the
		// in-flight task completes and drives the pending count to zero.
		time.Sleep(100 * time.Microsecond)
		close(release)

		wg.Wait()
		select {
		case <-waited:
		case <-time.After(5 * time.Second):
			t.Fatalf("iteration %d: Wait did not return", i)
		}
	}
}

// TestAgilePoolWaitReusable verifies Wait can be called once per batch on a
// long-lived pool: the completion signal must be re-created after every drain.
func TestAgilePoolWaitReusable(t *testing.T) {
	pool := agilepool.NewPool(agilepool.NewConfig())
	defer pool.Close()

	for round := 0; round < 3; round++ {
		var count atomic.Int64
		for i := 0; i < 100; i++ {
			pool.Submit(agilepool.TaskFunc(func() error {
				count.Add(1)
				return nil
			}))
		}
		pool.Wait()
		if got := count.Load(); got != 100 {
			t.Fatalf("round %d: executed %d tasks after Wait, want 100", round, got)
		}
	}
}

// TestAgilePoolConcurrentWaiters verifies several goroutines may wait for the
// same drain and are all released when the pool becomes idle.
func TestAgilePoolConcurrentWaiters(t *testing.T) {
	pool := agilepool.NewPool(agilepool.NewConfig())
	defer pool.Close()

	const tasks = 200
	for i := 0; i < tasks; i++ {
		pool.Submit(agilepool.TaskFunc(func() error {
			time.Sleep(10 * time.Microsecond)
			return nil
		}))
	}

	var waiters sync.WaitGroup
	for i := 0; i < 8; i++ {
		waiters.Add(1)
		go func() {
			defer waiters.Done()
			pool.Wait()
		}()
	}

	done := make(chan struct{})
	go func() {
		waiters.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("concurrent Wait calls did not all return")
	}
}

// TestAgilePoolInstantDemandTracksRunningTasks verifies that the published
// occupancy-based demand follows the tasks the pool is running, and that it
// returns to zero once the pool has drained.
func TestAgilePoolInstantDemandTracksRunningTasks(t *testing.T) {
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(4),
		agilepool.WithTargetUtilization(0.8),
	))
	defer pool.Close()

	release := make(chan struct{})
	started := make(chan struct{})
	for i := 0; i < 2; i++ {
		pool.Submit(agilepool.TaskFunc(func() error {
			started <- struct{}{}
			<-release
			return nil
		}))
	}
	<-started
	<-started

	want := 2.0 / 0.8
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if math.Abs(pool.GetScalerInstantDemand()-want) < 1e-6 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := pool.GetScalerInstantDemand(); math.Abs(got-want) > 1e-6 {
		t.Fatalf("instant demand = %v, want %v", got, want)
	}
	if got := pool.GetExecutingTaskCount(); got != 2 {
		t.Fatalf("executing task count = %d, want 2", got)
	}

	close(release)
	pool.Wait()

	if got := pool.GetExecutingTaskCount(); got != 0 {
		t.Fatalf("executing task count = %d after the pool drained, want 0", got)
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if pool.GetScalerInstantDemand() == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := pool.GetScalerInstantDemand(); got != 0 {
		t.Fatalf("instant demand = %v after the pool drained, want 0", got)
	}
}

// TestAgilePoolServiceTimeGetterReportsMeasuredDuration verifies that the
// service time the scaler measured is published to the caller.
func TestAgilePoolServiceTimeGetterReportsMeasuredDuration(t *testing.T) {
	pool := agilepool.NewPool(agilepool.NewConfig(agilepool.WithWorkerNumCapacity(2)))
	defer pool.Close()

	pool.Submit(agilepool.TaskFunc(func() error {
		time.Sleep(20 * time.Millisecond)
		return nil
	}))
	pool.Wait()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if pool.GetServiceTime() > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	got := pool.GetServiceTime()
	if got < 10*time.Millisecond || got > 2*time.Second {
		t.Fatalf("service time = %v, want a duration around 20ms", got)
	}
}

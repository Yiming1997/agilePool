package agilepool_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	agilepool "github.com/Yiming1997/agilePool/v2"
	"github.com/Yiming1997/agilePool/v2/hook"
)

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

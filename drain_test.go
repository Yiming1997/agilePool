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

func waitClosed(t *testing.T, pool *agilepool.Pool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !pool.IsClosed() {
		if time.Now().After(deadline) {
			t.Fatal("pool was not closed")
		}
		time.Sleep(time.Millisecond)
	}
}

// TestAgilePoolDrainWaitsForInFlightTasks verifies Drain closes the pool
// immediately, rejects new submissions, and only returns after accepted tasks
// have completed.
func TestAgilePoolDrainWaitsForInFlightTasks(t *testing.T) {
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

	drained := make(chan struct{})
	go func() {
		pool.Drain()
		close(drained)
	}()

	waitClosed(t, pool)
	if !pool.IsClosed() {
		t.Fatal("pool is not closed after Drain began")
	}
	if pool.TrySubmit(agilepool.TaskFunc(func() error { return nil })) {
		t.Fatal("TrySubmit accepted a task after Drain")
	}
	select {
	case <-drained:
		t.Fatal("Drain returned before the in-flight task completed")
	default:
	}

	close(release)

	select {
	case <-drained:
	case <-time.After(5 * time.Second):
		t.Fatal("Drain did not return after the in-flight task completed")
	}
	if got := completed.Load(); got != 1 {
		t.Fatalf("completed = %d after Drain, want 1", got)
	}
	if got := pool.GetPendingTaskCount(); got != 0 {
		t.Fatalf("pending = %d after Drain, want 0", got)
	}
}

// TestAgilePoolDrainConcurrentAndRepeated verifies concurrent Drain callers
// all return once the pool is drained, PoolClosed fires once, and a later
// Drain call on the drained pool returns immediately.
func TestAgilePoolDrainConcurrentAndRepeated(t *testing.T) {
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(8),
	))

	h := hook.NewHooks()
	var closedCount atomic.Int64
	h.AddPoolClosed(func(*agilepool.Pool) { closedCount.Add(1) })
	pool.SetHook(h)

	const tasks = 200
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
		go func() {
			defer wg.Done()
			pool.Drain()
		}()
	}

	waitClosed(t, pool)
	time.Sleep(10 * time.Millisecond) // give the callers time to block on the drain
	close(release)

	allDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(allDone)
	}()
	select {
	case <-allDone:
	case <-time.After(5 * time.Second):
		t.Fatal("concurrent Drain calls did not all return")
	}

	if got := executed.Load(); got != tasks {
		t.Fatalf("executed = %d after Drain, want %d", got, tasks)
	}
	if got := closedCount.Load(); got != 1 {
		t.Fatalf("PoolClosed hook fired %d times, want 1", got)
	}

	repeated := make(chan struct{})
	go func() {
		pool.Drain()
		close(repeated)
	}()
	select {
	case <-repeated:
	case <-time.After(5 * time.Second):
		t.Fatal("Drain on an already drained pool blocked")
	}
}

// TestAgilePoolDrainReleasesBlockedSubmitter verifies a submitter already
// blocked on a full handoff queue is rejected by Drain, so Drain can finish
// without waiting for that submitter forever.
func TestAgilePoolDrainReleasesBlockedSubmitter(t *testing.T) {
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(1),
		agilepool.WithTaskQueueSize(1),
		agilepool.WithTaskQueueShards(1),
	))

	started := make(chan struct{})
	release := make(chan struct{})
	var executed atomic.Int64
	blocking := agilepool.TaskFunc(func() error {
		<-release
		executed.Add(1)
		return nil
	})

	pool.Submit(agilepool.TaskFunc(func() error {
		close(started)
		<-release
		executed.Add(1)
		return nil
	}))
	<-started

	// Fill the single queue slot; the worker is busy with the task above.
	pool.Submit(blocking)

	aboutToSubmit := make(chan struct{})
	submitReturned := make(chan struct{})
	go func() {
		close(aboutToSubmit)
		pool.Submit(agilepool.TaskFunc(func() error {
			executed.Add(1)
			return nil
		}))
		close(submitReturned)
	}()
	<-aboutToSubmit
	time.Sleep(20 * time.Millisecond) // let the submitter block on the full queue

	drained := make(chan struct{})
	go func() {
		pool.Drain()
		close(drained)
	}()

	waitClosed(t, pool)
	select {
	case <-submitReturned:
	case <-time.After(5 * time.Second):
		t.Fatal("blocked submitter was not released by Drain")
	}
	select {
	case <-drained:
		t.Fatal("Drain returned while accepted tasks were still blocked")
	default:
	}

	close(release)

	select {
	case <-drained:
	case <-time.After(5 * time.Second):
		t.Fatal("Drain did not return after accepted tasks completed")
	}
	// Only the two accepted tasks ran; the blocked submitter's task was dropped.
	if got := executed.Load(); got != 2 {
		t.Fatalf("executed = %d after Drain, want 2", got)
	}
}

// TestAgilePoolDrainContextTimeout verifies DrainContext closes the pool but
// returns ctx.Err() when tasks outlive the context, and that the pool can
// still be drained afterwards.
func TestAgilePoolDrainContextTimeout(t *testing.T) {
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

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := pool.DrainContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("DrainContext error = %v, want context.DeadlineExceeded", err)
	}
	if !pool.IsClosed() {
		t.Fatal("pool is not closed after DrainContext timed out")
	}
	if got := pool.GetPendingTaskCount(); got != 1 {
		t.Fatalf("pending = %d after timeout, want 1 (task still running)", got)
	}
	if pool.TrySubmit(agilepool.TaskFunc(func() error { return nil })) {
		t.Fatal("TrySubmit accepted a task after DrainContext timed out")
	}

	close(release)

	drained := make(chan struct{})
	go func() {
		pool.Drain()
		close(drained)
	}()
	select {
	case <-drained:
	case <-time.After(5 * time.Second):
		t.Fatal("Drain did not return after the task finished")
	}
}

// TestAgilePoolDrainContextAlreadyCanceled verifies DrainContext still closes
// the pool when ctx is already done, returns ctx.Err(), and leaves accepted
// tasks running to completion.
func TestAgilePoolDrainContextAlreadyCanceled(t *testing.T) {
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(2),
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

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := pool.DrainContext(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("DrainContext error = %v, want context.Canceled", err)
	}
	if !pool.IsClosed() {
		t.Fatal("pool is not closed after DrainContext with a canceled context")
	}
	if pool.TrySubmit(agilepool.TaskFunc(func() error { return nil })) {
		t.Fatal("TrySubmit accepted a task after DrainContext")
	}

	close(release)

	waitCtx, waitCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer waitCancel()
	if err := pool.DrainContext(waitCtx); err != nil {
		t.Fatalf("DrainContext after task completion returned %v, want nil", err)
	}
	if got := completed.Load(); got != 1 {
		t.Fatalf("completed = %d, want 1", got)
	}
}

// TestAgilePoolDrainContextCompletes verifies the success path and nil context
// handling of DrainContext.
func TestAgilePoolDrainContextCompletes(t *testing.T) {
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(8),
	))

	const tasks = 100
	var executed atomic.Int64
	for i := 0; i < tasks; i++ {
		pool.Submit(agilepool.TaskFunc(func() error {
			executed.Add(1)
			return nil
		}))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := pool.DrainContext(ctx); err != nil {
		t.Fatalf("DrainContext returned %v, want nil", err)
	}
	if got := executed.Load(); got != tasks {
		t.Fatalf("executed = %d after DrainContext, want %d", got, tasks)
	}
	if !pool.IsClosed() {
		t.Fatal("pool is not closed after DrainContext")
	}
	if err := pool.DrainContext(nil); err != nil {
		t.Fatalf("DrainContext(nil) on drained pool returned %v, want nil", err)
	}
}

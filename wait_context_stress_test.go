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

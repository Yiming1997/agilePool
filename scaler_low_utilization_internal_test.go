package agilepool

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestSlowTasksSampledEveryTaskAtLowUtilization reproduces the fleet shape
// from the KEDA experiment: eight worker slots, about twelve requests per
// second and 500ms tasks. Each worker sees fewer than two tasks per second, so
// its eighth-task stride is several seconds apart. Once the scaler has
// classified the workload as slow, every task must be sampled so the
// service-time measurement cannot expire.
func TestSlowTasksSampledEveryTaskAtLowUtilization(t *testing.T) {
	const (
		rate         = 12
		taskDuration = 500 * time.Millisecond
		phaseTasks   = 24
	)
	p := NewPool(NewConfig(
		WithWorkerNumCapacity(8),
		WithTaskQueueSize(10000),
	))
	defer p.Close()
	if got := p.GetCapacity(); got != 8 {
		t.Fatalf("capacity = %d, want 8", got)
	}

	stop := make(chan struct{})
	stopped := false
	loadWG := sync.WaitGroup{}
	loadWG.Add(1)
	go func() {
		defer loadWG.Done()
		ticker := time.NewTicker(time.Second / rate)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				p.Submit(TaskFunc(func() error {
					time.Sleep(taskDuration)
					return nil
				}))
			}
		}
	}()
	stopLoad := func() {
		if stopped {
			return
		}
		stopped = true
		close(stop)
		loadWG.Wait()
	}
	defer stopLoad()

	// Wait until the scaler has observed the slow workload and enabled
	// every-task sampling. Its normal warm-up path must get there without the
	// test asking it to.
	deadline := time.Now().Add(10 * time.Second)
	for p.serviceSampleFlags.Load()&serviceSampleFlagEveryTask == 0 {
		if time.Now().After(deadline) {
			t.Fatal("slow-task sampling did not engage within 10s")
		}
		time.Sleep(20 * time.Millisecond)
	}

	stopLoad()
	p.Wait()

	// A second, fixed-sized phase isolates the sample count from the warm-up.
	samplesBefore := atomic.LoadUint64(&p.serviceIdx)
	ticker := time.NewTicker(time.Second / rate)
	for i := 0; i < phaseTasks; i++ {
		<-ticker.C
		p.Submit(TaskFunc(func() error {
			time.Sleep(taskDuration)
			return nil
		}))
	}
	ticker.Stop()
	p.Wait()

	samples := atomic.LoadUint64(&p.serviceIdx) - samplesBefore
	if samples < phaseTasks {
		t.Fatalf("low-utilization slow tasks: %d service-time samples for %d tasks, want every task sampled", samples, phaseTasks)
	}
}

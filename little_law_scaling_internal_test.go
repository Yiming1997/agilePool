package agilepool

import (
	"testing"
	"time"
)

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

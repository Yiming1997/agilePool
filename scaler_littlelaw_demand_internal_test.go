package agilepool

import (
	"testing"
	"time"
)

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

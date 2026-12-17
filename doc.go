// Package agilepool provides a high-performance goroutine pool with adaptive
// worker scaling, bounded concurrency, idle-worker reuse and an optional
// overflow task buffer.
//
// Create a pool with NewPool and submit work through Submit, TrySubmit,
// SubmitCtx or SubmitBefore:
//
//	p := agilepool.NewPool(agilepool.NewConfig(
//		agilepool.WithWorkerNumCapacity(64),
//	))
//	defer p.Close()
//	p.Submit(agilepool.NewTask(func() error { return nil }))
//	p.Wait()
//
// The defaults are strict backpressure (a submitter that finds the handoff
// queue full waits for room; WithOverflowBuffer opts into buffering instead)
// and Little's law sizing (the scaler targets the workers the measured arrival
// rate and service time occupy; WithBacklogScaling opts into the backlog
// heuristics). GetScalerTarget and GetScalerDemand publish the internal worker
// decision, while GetScalerLittleLawDemand publishes the raw, unrounded
// per-pod arrivalRate*serviceTime/targetUtilization value for an external
// autoscaler. The metrics subpackage exposes them in Prometheus text format.
//
// Tasks can be wrapped with NewTask, TaskFunc, TaskWithRetry or UpdateTask,
// and lifecycle callbacks can be registered through Pool.SetHook. See the
// README for a complete feature overview.
package agilepool

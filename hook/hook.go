// Package hook provides the bundled lifecycle callback dispatcher for
// agilePool. Create one with NewHooks, register callbacks, and hand it to
// Pool.SetHook before submitting tasks:
//
//	h := hook.NewHooks()
//	h.AddTaskStarted(func(ctx context.Context) { ... })
//	pool.SetHook(h)
//
// Every callback runs in the goroutine that triggers the event: the
// submitting goroutine for Submitted/Enqueued/Rejected, a worker for Started/
// Completed, and the Close caller for PoolClosed. A panicking callback is
// recovered and logged, and does not affect the remaining callbacks of the
// same event.
package hook

import (
	"context"
	"log"
	"sync"

	agilepool "github.com/Yiming1997/agilePool/v2"
)

// Hooks stores and dispatches lifecycle callbacks. It implements the
// agilepool.Hooks interface and its optional rejection extension.
//
// Registration is mutex-guarded, but the Dispatch methods read the callback
// slices without taking that lock, so every Add* call must complete before the
// dispatcher is published to a pool that is already processing tasks. Use
// hook/dynamic for registration while tasks are in flight.
type Hooks struct {
	mu            sync.RWMutex
	taskSubmitted []agilepool.TaskHook
	taskEnqueued  []agilepool.TaskHook
	taskRejected  []agilepool.TaskHook
	taskStarted   []agilepool.TaskHook
	taskCompleted []agilepool.TaskCompleteHook
	poolClosed    []agilepool.PoolHook
	logger        *log.Logger
}

var _ agilepool.RejectedHooks = (*Hooks)(nil)

// NewHooks returns an empty dispatcher that logs recovered callback panics
// through the standard logger.
func NewHooks() *Hooks {
	return &Hooks{}
}

// AddTaskSubmitted registers a callback for task submission.
func (h *Hooks) AddTaskSubmitted(fn agilepool.TaskHook) {
	h.mu.Lock()
	h.taskSubmitted = append(h.taskSubmitted, fn)
	h.mu.Unlock()
}

// AddTaskEnqueued registers a callback for task enqueue.
func (h *Hooks) AddTaskEnqueued(fn agilepool.TaskHook) {
	h.mu.Lock()
	h.taskEnqueued = append(h.taskEnqueued, fn)
	h.mu.Unlock()
}

// AddTaskRejected registers a callback for a non-nil task refused before
// acceptance. Like the other callbacks, register it before submitting tasks.
func (h *Hooks) AddTaskRejected(fn agilepool.TaskHook) {
	h.mu.Lock()
	h.taskRejected = append(h.taskRejected, fn)
	h.mu.Unlock()
}

// AddTaskStarted registers a callback for task start.
func (h *Hooks) AddTaskStarted(fn agilepool.TaskHook) {
	h.mu.Lock()
	h.taskStarted = append(h.taskStarted, fn)
	h.mu.Unlock()
}

// AddTaskCompleted registers a callback for task completion. The callback
// receives the value a panicking task panicked with, or nil on normal exit.
func (h *Hooks) AddTaskCompleted(fn agilepool.TaskCompleteHook) {
	h.mu.Lock()
	h.taskCompleted = append(h.taskCompleted, fn)
	h.mu.Unlock()
}

// AddPoolClosed registers a callback for pool close.
func (h *Hooks) AddPoolClosed(fn agilepool.PoolHook) {
	h.mu.Lock()
	h.poolClosed = append(h.poolClosed, fn)
	h.mu.Unlock()
}

// DispatchTaskSubmitted dispatches submission callbacks. It must only be
// called by the pool submission path.
func (h *Hooks) DispatchTaskSubmitted(ctx context.Context) {
	for _, fn := range h.taskSubmitted {
		h.invoke(func() { fn(ctx) }, "OnTaskSubmitted")
	}
}

// DispatchTaskEnqueued dispatches enqueue callbacks. It must only be called
// by the pool enqueue path.
func (h *Hooks) DispatchTaskEnqueued(ctx context.Context) {
	for _, fn := range h.taskEnqueued {
		h.invoke(func() { fn(ctx) }, "OnTaskEnqueued")
	}
}

// DispatchTaskRejected implements the optional rejection hook extension.
// It must only be called by the pool rejection path.
func (h *Hooks) DispatchTaskRejected(ctx context.Context) {
	for _, fn := range h.taskRejected {
		h.invoke(func() { fn(ctx) }, "OnTaskRejected")
	}
}

// DispatchTaskStarted dispatches start callbacks. It must only be called by
// the worker execution path.
func (h *Hooks) DispatchTaskStarted(ctx context.Context) {
	for _, fn := range h.taskStarted {
		h.invoke(func() { fn(ctx) }, "OnTaskStarted")
	}
}

// DispatchTaskCompleted dispatches completion callbacks. It must only be
// called by the worker completion path.
func (h *Hooks) DispatchTaskCompleted(ctx context.Context, recovered any) {
	for _, fn := range h.taskCompleted {
		h.invoke(func() { fn(ctx, recovered) }, "OnTaskCompleted")
	}
}

// DispatchPoolClosed dispatches pool-close callbacks. It must only be called
// by Pool.Close.
func (h *Hooks) DispatchPoolClosed(pool *agilepool.Pool) {
	if pool == nil {
		h.getLogger().Println("[ERROR] DispatchPoolClosed: received nil pointer")
		return
	}
	for _, fn := range h.poolClosed {
		h.invoke(func() { fn(pool) }, "OnPoolClosed")
	}
}

func (h *Hooks) getLogger() *log.Logger {
	if h.logger != nil {
		return h.logger
	}
	return log.Default()
}

func (h *Hooks) invoke(fn func(), name string) {
	defer func() {
		if recovered := recover(); recovered != nil {
			h.getLogger().Printf("hook %s panicked: %v\n%s \n", name, recovered, agilepool.Stack(2))
		}
	}()
	fn()
}

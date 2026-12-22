package lifecycle

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

// hookMiddleware runs Hook on the lifecycle events of modules.
type hookMiddleware struct {
	mockMiddlewareModule
	Hook func(event types.ModuleLifecycleEvent) types.ModuleLifecycleEvent
}

func (m *hookMiddleware) OnModuleLifecycle(_ context.Context, event types.ModuleLifecycleEvent) types.ModuleLifecycleEvent {
	return m.Hook(event)
}

func newHookMiddleware(name string, hook func(types.ModuleLifecycleEvent) types.ModuleLifecycleEvent) *hookMiddleware {
	return &hookMiddleware{mockMiddlewareModule: mockMiddlewareModule{mockModule: mockModule{name: name}}, Hook: hook}
}

// TestStop_BoundsMiddlewareHooks: a hook that blocks on module.stopping held
// Stop for good, before the module's own Stop had been called.
func TestStop_BoundsMiddlewareHooks(t *testing.T) {
	hang := NewHangingStop(t)
	blocking := newHookMiddleware("blocking", func(event types.ModuleLifecycleEvent) types.ModuleLifecycleEvent {
		if event.Type != types.ModuleStoppingEvent {
			return event
		}
		_ = hang.Stop(context.Background())
		// Written when the others have long gone on (seen by -race).
		event.Metadata["late"] = true
		return event
	})
	var seen atomic.Int32
	next := newHookMiddleware("next", func(event types.ModuleLifecycleEvent) types.ModuleLifecycleEvent {
		if event.Type == types.ModuleStoppingEvent || event.Type == types.ModuleStoppedEvent {
			event.Metadata["next"] = true
			seen.Add(1)
		}
		return event
	})
	first, second := &mockModule{name: "first"}, &mockModule{name: "second"}

	lm, logger := newBoundaryManager(t, false, blocking, next, first, second)
	if err := lm.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	err := stopWithin(t, lm, 100*time.Millisecond, 5*time.Second)
	if !errors.Is(err, monoerrors.ErrStopAbandoned) || !strings.Contains(err.Error(), "module.stopping hook of middleware module blocking") {
		t.Errorf("Stop = %v, want ErrStopAbandoned naming the hook", err)
	}
	if !first.stopCalled || !second.stopCalled {
		t.Errorf("modules stopped: first %v, second %v, want both", first.stopCalled, second.stopCalled)
	}
	if got := seen.Load(); got != 4 {
		t.Errorf("the middleware after it saw %d events, want 4", got)
	}
	if got := hang.Calls.Load(); got != 1 {
		t.Errorf("blocking hook called %d times, want 1: it is skipped while it is still running", got)
	}
	if !logger.hasEntryContaining("Middleware hook skipped") {
		t.Error("the skipped hooks were not logged")
	}
	if got := lm.AbandonedStops(); len(got) != 1 {
		t.Errorf("AbandonedStops = %v, want the hook", got)
	}
	close(hang.Release)
	deadline := time.Now().Add(5 * time.Second)
	for len(lm.AbandonedStops()) > 0 {
		if time.Now().After(deadline) {
			t.Fatal("the returned hook still counts as abandoned")
		}
		time.Sleep(time.Millisecond)
	}
}

// TestRollback_BoundsMiddlewareHooks: the rollback of a failed Start stops
// modules the same way.
func TestRollback_BoundsMiddlewareHooks(t *testing.T) {
	hang := NewHangingStop(t)
	blocking := newHookMiddleware("blocking", func(event types.ModuleLifecycleEvent) types.ModuleLifecycleEvent {
		if event.Type == types.ModuleStoppingEvent {
			_ = hang.Stop(context.Background())
		}
		return event
	})
	first := &mockModule{name: "first"}
	failing := &mockModule{name: "failing", startErr: errors.New("start failed")}
	lm, _ := newBoundaryManager(t, false, blocking, first, failing)

	ctx := WithRollbackBudget(context.Background(), &RollbackBudget{Timeout: 100 * time.Millisecond})
	done := make(chan error, 1)
	go func() { done <- lm.Start(ctx) }()
	select {
	case err := <-done:
		if !errors.Is(err, failing.startErr) {
			t.Errorf("Start = %v, want the module's error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the rollback is held by the hook")
	}
	if !first.stopCalled {
		t.Error("the started module was not stopped")
	}
}

// TestStop_HookPanic: a panic in a hook crashed the process during Stop.
func TestStop_HookPanic(t *testing.T) {
	bad := newHookMiddleware("bad", func(event types.ModuleLifecycleEvent) types.ModuleLifecycleEvent {
		if event.Type == types.ModuleStoppingEvent {
			panic("hook boom")
		}
		return event
	})
	module := &mockModule{name: "order"}
	// Two modules: the hook fails for each, and the sentinel must be found
	// through the aggregated error.
	lm, _ := newBoundaryManager(t, false, bad, module, &mockModule{name: "billing"})
	if err := lm.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := lm.Stop(context.Background()); !errors.Is(err, monoerrors.ErrModulePanic) || !strings.Contains(err.Error(), "hook boom") {
		t.Errorf("Stop = %v, want ErrModulePanic", err)
	}
	if !module.stopCalled {
		t.Error("the module was not stopped")
	}
}

// TestStop_HooksPassTheEventOn: each middleware still gets the event as the
// one before it returned it.
func TestStop_HooksPassTheEventOn(t *testing.T) {
	var got atomic.Value
	first := newHookMiddleware("first", func(event types.ModuleLifecycleEvent) types.ModuleLifecycleEvent {
		event.Metadata["from"] = "first"
		return event
	})
	second := newHookMiddleware("second", func(event types.ModuleLifecycleEvent) types.ModuleLifecycleEvent {
		if event.Type == types.ModuleStoppingEvent {
			got.Store(event.Metadata["from"])
		}
		return event
	})
	lm, _ := newBoundaryManager(t, false, first, second, &mockModule{name: "order"})
	if err := lm.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := lm.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got.Load() != "first" {
		t.Errorf("second middleware got %v, want the first one's change", got.Load())
	}
}

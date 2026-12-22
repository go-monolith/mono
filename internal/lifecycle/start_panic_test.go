package lifecycle

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/go-monolith/mono/internal/registry"
	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

// panickingMiddleware panics in Start while enabled.
type panickingMiddleware struct {
	mockMiddlewareModule
	enabled bool
}

func (m *panickingMiddleware) Start(ctx context.Context) error {
	if m.enabled {
		panic("middleware boom")
	}
	return m.mockMiddlewareModule.Start(ctx)
}

// panickingEmitter panics in EmitEvents while enabled.
type panickingEmitter struct {
	mockEventBusAwareModule
	enabled bool
}

func (m *panickingEmitter) EmitEvents() []types.BaseEventDefinition {
	if m.enabled {
		panic("emit boom")
	}
	return nil
}

// panickingDependencies panics in Dependencies while enabled.
type panickingDependencies struct {
	mockModule
	enabled bool
}

func (m *panickingDependencies) Dependencies() []string {
	if m.enabled {
		panic("dependencies boom")
	}
	return nil
}

// TestStart_PanicRollsBack: a panic in a middleware's Start, in EmitEvents or
// in Dependencies used to escape Start, past the rollback: the plugins and the
// middleware started before it were never stopped.
func TestStart_PanicRollsBack(t *testing.T) {
	mw := &panickingMiddleware{mockMiddlewareModule: mockMiddlewareModule{mockModule: mockModule{name: "bad"}}}
	emitter := &panickingEmitter{mockEventBusAwareModule: mockEventBusAwareModule{mockModule: mockModule{name: "bad"}}}
	deps := &panickingDependencies{mockModule: mockModule{name: "bad"}}
	tests := []struct {
		name    string
		module  types.Module
		enabled *bool
		message string
	}{
		{"middleware Start", mw, &mw.enabled, "middleware boom"},
		{"EmitEvents", emitter, &emitter.enabled, "emit boom"},
		{"Dependencies", deps, &deps.enabled, "dependencies boom"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lm, _, reg := newBareManager(t, newMockEventBus())
			var stopped []string
			if err := lm.pluginRegistry.Register(&mockPluginModule{name: "store", stopOrder: &stopped}, "store"); err != nil {
				t.Fatal(err)
			}
			first := &mockMiddlewareModule{mockModule: mockModule{name: "first"}, stopOrder: &stopped}
			for _, m := range []types.Module{first, tt.module} {
				if err := reg.Register(m); err != nil {
					t.Fatal(err)
				}
			}

			*tt.enabled = true
			err := lm.Start(context.Background())
			if !errors.Is(err, monoerrors.ErrModulePanic) || !strings.Contains(err.Error(), tt.message) {
				t.Fatalf("Start = %v, want ErrModulePanic with %q", err, tt.message)
			}
			if want := []string{"first", "store"}; !slices.Equal(stopped, want) {
				t.Errorf("stopped = %v, want %v", stopped, want)
			}

			*tt.enabled = false
			if err := lm.Start(context.Background()); err != nil {
				t.Fatalf("retried Start: %v", err)
			}
			if err := lm.Stop(context.Background()); err != nil {
				t.Fatalf("Stop: %v", err)
			}
		})
	}
}

// namelessConsumerMiddleware drops the module of an event consumer while
// enabled, on which the subscription setup panics.
type namelessConsumerMiddleware struct {
	mockMiddlewareModule
	enabled bool
}

func (m *namelessConsumerMiddleware) OnEventConsumerRegistration(_ context.Context, entry types.EventConsumerEntry) types.EventConsumerEntry {
	if m.enabled {
		entry.Module = nil
	}
	return entry
}

// consumingProvider is a provider that consumes an event too.
type consumingProvider struct{ *mockModuleWithServices }

func (m consumingProvider) RegisterEventConsumers(r types.EventRegistry) error {
	return r.RegisterEventConsumer(types.BaseEventDefinition{ModuleName: "x", Name: "Y", Version: "v1", Subject: "events.x.v1.y"},
		func(context.Context, *types.Msg) error { return nil }, m)
}

// TestStart_PanicInSubscriptionSetupUndoesIt: the services subscribed before
// the panic must not go on answering for stopped modules, nor be subscribed a
// second time by a retry.
func TestStart_PanicInSubscriptionSetupUndoesIt(t *testing.T) {
	mw := &namelessConsumerMiddleware{mockMiddlewareModule: mockMiddlewareModule{mockModule: mockModule{name: "mw"}}, enabled: true}
	lm, _, reg := newBareManager(t, newMockEventBus())
	for _, m := range []types.Module{mw, consumingProvider{newProvider("inventory")}} {
		if err := reg.Register(m); err != nil {
			t.Fatal(err)
		}
	}
	if err := lm.Start(context.Background()); !errors.Is(err, monoerrors.ErrModulePanic) {
		t.Fatalf("Start = %v, want ErrModulePanic", err)
	}
	if subs, pools := len(lm.subscriptions), len(lm.pools); subs+pools+len(lm.subRecords) != 0 {
		t.Errorf("left after the failed Start: %d subscription owners, %d pool owners, %d records", subs, pools, len(lm.subRecords))
	}
	mw.enabled = false
	if err := lm.Start(context.Background()); err != nil {
		t.Fatalf("retried Start: %v", err)
	}
	if got := len(lm.SubscriptionStats()); got != 3 {
		t.Errorf("%d subscriptions after the retry, want 3", got)
	}
	if err := lm.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// TestStart_StartedHookPanicStopsTheModule: a panic in a module.started hook
// failed Start, but the module that had just started was not stopped.
func TestStart_StartedHookPanicStopsTheModule(t *testing.T) {
	bad := newHookMiddleware("bad", func(event types.ModuleLifecycleEvent) types.ModuleLifecycleEvent {
		if event.Type == types.ModuleStartedEvent && event.ModuleName == "second" {
			panic("started boom")
		}
		return event
	})
	first, second := &mockModule{name: "first"}, &mockModule{name: "second"}
	lm, _ := newBoundaryManager(t, false, bad, first, second)
	err := lm.Start(context.Background())
	if !errors.Is(err, monoerrors.ErrModulePanic) || !strings.Contains(err.Error(), "started boom") {
		t.Fatalf("Start = %v, want ErrModulePanic", err)
	}
	if !first.stopCalled || !second.stopCalled {
		t.Errorf("stopped: first %v, second %v, want both", first.stopCalled, second.stopCalled)
	}
}

// panickingRegistry panics when the lifecycle reads the event stream consumers,
// after every module has started.
type panickingRegistry struct{ types.EventRegistry }

func (panickingRegistry) StreamConsumerEntries() []types.EventStreamConsumerEntry {
	panic("setup boom")
}

// TestStart_LatePanicStopsTheModules: a panic after modules started, in code
// no step recovers itself, stops those modules too.
func TestStart_LatePanicStopsTheModules(t *testing.T) {
	lm, _, reg := newBareManager(t, newMockEventBus())
	lm.eventRegistry = panickingRegistry{registry.NewEventRegistry(lm.logger)}
	module := &mockModule{name: "order"}
	if err := reg.Register(module); err != nil {
		t.Fatal(err)
	}
	if err := lm.Start(context.Background()); !errors.Is(err, monoerrors.ErrModulePanic) {
		t.Fatalf("Start = %v, want ErrModulePanic", err)
	}
	if !module.stopCalled {
		t.Error("the started module was not stopped")
	}
}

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

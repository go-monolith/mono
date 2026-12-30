package lifecycle

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

// selectableModule is a module of the module selection tests: it registers a
// channel service and a request-reply service on demand, declares its
// dependencies and may look up a channel service of one of them.
type selectableModule struct {
	mockModule
	channel    string // name of its channel service, "" for none
	lookUp     string // "module/service" to look up while it is wired
	lookedUp   error
	registered bool
}

func (m *selectableModule) Dependencies() []string { return m.dependencies }

func (m *selectableModule) SetDependencyServiceContainer(name string, c types.ServiceContainer) {
	if module, service, ok := strings.Cut(m.lookUp, "/"); ok && module == name {
		_, _, m.lookedUp = c.GetChannelService(service, m.name)
	}
}

func (m *selectableModule) RegisterServices(c types.ServiceContainer) error {
	m.registered = true
	if m.channel == "" {
		return nil
	}
	return c.RegisterChannelService(m.channel, make(chan *types.Msg, 1), make(chan *types.Msg, 1))
}

func selectable(name string, dependencies ...string) *selectableModule {
	return &selectableModule{mockModule: mockModule{name: name, dependencies: dependencies}}
}

// startSelection starts modules under sel and returns the manager and the
// error of Start. A started manager is stopped by the test's cleanup.
func startSelection(t *testing.T, sel types.ModuleSelection, modules ...types.Module) (*lifecycleManager, error) {
	t.Helper()
	lm, _, reg := newBareManager(t, newMockEventBus())
	lm.SetModuleSelection(sel)
	for _, m := range modules {
		if err := reg.Register(m); err != nil {
			t.Fatal(err)
		}
	}
	err := lm.Start(context.Background())
	if err == nil {
		t.Cleanup(func() {
			if err := lm.Stop(context.Background()); err != nil {
				t.Errorf("Stop: %v", err)
			}
		})
	}
	return lm, err
}

func only(names ...string) types.ModuleSelection   { return types.ModuleSelection{Only: names} }
func except(names ...string) types.ModuleSelection { return types.ModuleSelection{Except: names} }

// TestStart_ModuleSelection: every module is prepared, so that the services of
// an idle one are known, and only the active ones are started and stopped.
func TestStart_ModuleSelection(t *testing.T) {
	for name, sel := range map[string]types.ModuleSelection{
		"only": only("image"), "except": except("users", "orders"),
	} {
		t.Run(name, func(t *testing.T) {
			var stopped []string
			audit := &mockMiddlewareModule{mockModule: mockModule{name: "audit"}, stopOrder: &stopped}
			users, image, orders := selectable("users"), selectable("image", "users"), selectable("orders", "image")
			for _, m := range []*selectableModule{users, image, orders} {
				m.stopOrder = &stopped
			}
			lm, _, reg := newBareManager(t, newMockEventBus())
			lm.SetModuleSelection(sel)
			for _, m := range []types.Module{audit, users, image, orders} {
				if err := reg.Register(m); err != nil {
					t.Fatal(err)
				}
			}
			if err := lm.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			for _, m := range []*selectableModule{users, image, orders} {
				if want := m == image; m.startCalled != want {
					t.Errorf("%s started = %v, want %v", m.name, m.startCalled, want)
				}
				if !m.registered {
					t.Errorf("%s did not register its services", m.name)
				}
			}
			if !audit.startCalled {
				t.Error("the middleware module must always start")
			}
			if err := lm.Stop(context.Background()); err != nil {
				t.Fatal(err)
			}
			if want := []string{"image", "audit"}; !slices.Equal(stopped, want) {
				t.Errorf("stopped = %v, want %v", stopped, want)
			}
		})
	}
}

func TestStart_ModuleSelectionInvalid(t *testing.T) {
	tests := []struct {
		name    string
		sel     types.ModuleSelection
		message string
	}{
		{"unknown module", only("image", "imagee"), "not registered: imagee (registered: audit, users, image)"},
		{"unknown module left out", except("pdf"), "not registered: pdf"},
		{"both lists", types.ModuleSelection{Only: []string{"image"}, Except: []string{"users"}}, "not both"},
		{"nothing left", except("users", "image"), "no module to run"},
		{"middleware alone", only("audit"), "no module to run"},
		{"middleware left out", except("audit"), "leaves out audit, a middleware module"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			audit := &mockMiddlewareModule{mockModule: mockModule{name: "audit"}}
			users, image := selectable("users"), selectable("image")
			_, err := startSelection(t, tt.sel, audit, users, image)
			if !errors.Is(err, monoerrors.ErrInvalidConfiguration) || !strings.Contains(err.Error(), tt.message) {
				t.Fatalf("Start = %v, want ErrInvalidConfiguration with %q", err, tt.message)
			}
			if users.startCalled || image.startCalled {
				t.Error("a module was started")
			}
		})
	}
}

// TestStart_ModuleSelectionChannelServices: modules connected by a channel
// service, directly or through a third one, are all active or all idle.
func TestStart_ModuleSelectionChannelServices(t *testing.T) {
	tests := []struct {
		name string
		sel  types.ModuleSelection
		want []string // parts of the error, nil for a start that works
	}{
		{"no selection", types.ModuleSelection{}, nil},
		{"all of them", only("image", "pdf", "thumbs"), nil},
		{"all of them and another", only("image", "pdf", "thumbs", "users"), nil},
		{"none of them", except("image", "pdf", "thumbs"), nil},
		{"consumer without its provider", only("image", "pdf"), []string{
			"image, pdf selected without thumbs", "image uses the channel service thumbs/render",
			"pdf depends on thumbs, which offers the channel service thumbs/render", "select all of them or none"}},
		{"provider without its consumers", only("thumbs"), []string{"thumbs selected without image, pdf"}},
		{"one consumer left out", except("pdf"), []string{"image, thumbs selected without pdf"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			thumbs := selectable("thumbs")
			thumbs.channel = "render"
			image := selectable("image", "thumbs", "users")
			image.lookUp = "thumbs/render"
			pdf := selectable("pdf", "thumbs")
			// image depends on users too, but not over a channel service.
			users := selectable("users")
			modules := []*selectableModule{thumbs, image, pdf, users}
			_, err := startSelection(t, tt.sel, thumbs, image, pdf, users)
			if tt.want == nil {
				if err != nil {
					t.Fatalf("Start = %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, monoerrors.ErrChannelServiceSplit) {
				t.Fatalf("Start = %v, want ErrChannelServiceSplit", err)
			}
			for _, part := range tt.want {
				if !strings.Contains(err.Error(), part) {
					t.Errorf("error %q does not contain %q", err.Error(), part)
				}
			}
			for _, m := range modules {
				if m.startCalled {
					t.Errorf("%s was started before the check", m.name)
				}
			}
		})
	}
}

// TestStart_ModuleSelectionMiddlewareChannel: a middleware module runs in every
// process, so its channel service connects nobody.
func TestStart_ModuleSelectionMiddlewareChannel(t *testing.T) {
	audit := &channelMiddleware{mockMiddlewareModule: mockMiddlewareModule{mockModule: mockModule{name: "audit"}}}
	image, pdf := selectable("image", "audit"), selectable("pdf", "audit")
	if _, err := startSelection(t, only("image"), audit, image, pdf); err != nil {
		t.Fatalf("Start = %v, want nil", err)
	}
}

type channelMiddleware struct{ mockMiddlewareModule }

func (m *channelMiddleware) RegisterServices(c types.ServiceContainer) error {
	return c.RegisterChannelService("entries", make(chan *types.Msg, 1), make(chan *types.Msg, 1))
}

// TestStart_ModuleSelectionIdleChannel: the host program can't look up a channel
// service of an idle module either.
func TestStart_ModuleSelectionIdleChannel(t *testing.T) {
	thumbs, users := selectable("thumbs"), selectable("users")
	thumbs.channel = "render"
	lm, err := startSelection(t, only("users"), thumbs, users)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := lm.containers["thumbs"].GetChannelService("render", "main"); !errors.Is(err, monoerrors.ErrChannelServiceSplit) {
		t.Errorf("err = %v, want ErrChannelServiceSplit", err)
	}
}

// TestStart_ModuleSelectionFailedStart: a module that fails or panics in Start
// rolls back the ones started before it.
func TestStart_ModuleSelectionFailedStart(t *testing.T) {
	for name, fail := range map[string]func(*selectableModule){
		"error": func(m *selectableModule) { m.startErr = errors.New("boom") },
		"panic": func(m *selectableModule) { m.startPanic = "boom" },
	} {
		t.Run(name, func(t *testing.T) {
			users, image, orders := selectable("users"), selectable("image", "users"), selectable("orders")
			fail(image)
			_, err := startSelection(t, except("orders"), users, image, orders)
			if err == nil || !strings.Contains(err.Error(), "boom") {
				t.Fatalf("Start = %v, want the failure of image", err)
			}
			if !users.stopCalled || orders.startCalled || orders.stopCalled {
				t.Errorf("users stopped = %v, orders started = %v, stopped = %v; want only users rolled back",
					users.stopCalled, orders.startCalled, orders.stopCalled)
			}
		})
	}
}

// TestSharedStreamConfig: the settings of a stream shared by several
// registrations are the same in every process of a split application, those of
// the last registration, whichever of them this process sets up.
func TestSharedStreamConfig(t *testing.T) {
	first := planService("billing", "audit", "APP", "app.orders")
	first.StreamConsumerConfig.Stream.MaxMsgs = 1000
	last := planService("reports", "sum", "APP", "app.returns")
	last.StreamConsumerConfig.Stream.MaxMsgs = 5000
	alone := planService("billing", "own", "OWN", "own.>")
	plan, err := NewStreamPlan(StreamRegistrations([]*types.ServiceEntry{first, last, alone}, nil))
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		sel  types.ModuleSelection
		own  types.StreamConfig
		want int64
	}{
		{"without a selection its own", types.ModuleSelection{}, first.StreamConsumerConfig.Stream, 1000},
		{"with one the last registration's", only("billing"), first.StreamConsumerConfig.Stream, 5000},
		{"the same in the other process", except("billing"), last.StreamConsumerConfig.Stream, 5000},
		{"a stream of its own", only("billing"), alone.StreamConsumerConfig.Stream, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lm, _, _ := newBareManager(t, newMockEventBus())
			lm.SetModuleSelection(tt.sel)
			lm.streamPlan = plan
			if got := lm.sharedStreamConfig(tt.own); got.MaxMsgs != tt.want || got.Name != tt.own.Name {
				t.Errorf("stream %s with MaxMsgs %d, want %s with %d", got.Name, got.MaxMsgs, tt.own.Name, tt.want)
			}
		})
	}
}

// TestWithoutIdleStreams: a stream that also has a consumer of an idle module is
// not marked as migrated by this process, which can't migrate that consumer.
func TestWithoutIdleStreams(t *testing.T) {
	lm, _, reg := newBareManager(t, newMockEventBus())
	billing, reports := selectable("billing"), selectable("reports")
	for _, m := range []types.Module{billing, reports} {
		if err := reg.Register(m); err != nil {
			t.Fatal(err)
		}
	}
	entry := func(m types.Module, stream string) types.EventStreamConsumerEntry {
		return types.EventStreamConsumerEntry{Module: m, Config: types.StreamConsumerConfig{Stream: types.StreamConfig{Name: stream}}}
	}
	entries := []types.EventStreamConsumerEntry{entry(billing, "SHARED"), entry(reports, "SHARED"), entry(billing, "OWN")}
	durables := make([]eventStreamDurable, len(entries))

	for _, d := range lm.withoutIdleStreams(entries, durables) {
		if d.migrated {
			t.Error("without a selection nothing changes")
		}
	}
	lm.SetModuleSelection(only("billing"))
	got := lm.withoutIdleStreams(entries, durables)
	if !got[0].migrated || !got[1].migrated || got[2].migrated {
		t.Errorf("left alone = %v, %v, %v; want the shared stream only", got[0].migrated, got[1].migrated, got[2].migrated)
	}
	if durables[0].migrated {
		t.Error("the caller's durables were changed")
	}
}

package lifecycle

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/go-monolith/mono/internal/eventbus"
	"github.com/go-monolith/mono/pkg/types"
)

// TestRestoreIdleStreams runs against a real server: a stream whose consumers
// are all idle gets the subjects of the plan back, only once each consumer
// exists with its own filter, and nothing else of it changes.
func TestRestoreIdleStreams(t *testing.T) {
	s, err := server.NewServer(&server.Options{JetStream: true, Port: -1, StoreDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	go s.Start()
	if !s.ReadyForConnections(5 * time.Second) {
		t.Fatal("NATS server not ready")
	}
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	bus, err := eventbus.NewEventBus(nc, &mockLogger{})
	if err != nil {
		t.Fatal(err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}

	service := func(module, name, subject string) *types.ServiceEntry {
		return &types.ServiceEntry{Name: name, ModuleName: module, Type: types.ServiceTypeStreamConsumer, StreamConsumerConfig: &types.StreamConsumerConfig{
			Stream: types.StreamConfig{Name: "SHARED", Subjects: []string{subject}, MaxMsgs: 5},
		}}
	}
	services := []*types.ServiceEntry{service("image", "old", "jobs.old"), service("image", "new", "jobs.new")}
	filtered := map[string]string{"image-old": "jobs.old", "image-new": "jobs.new"}

	tests := []struct {
		name      string
		except    []string
		subjects  []string // of the existing stream; nil for no stream
		consumers map[string]string
		want      []string
		log       string // part of the only warning; "" for none
	}{
		{"missing subject", []string{"image"}, []string{"jobs.old"}, filtered, []string{"jobs.new", "jobs.old"}, "Restored subjects"},
		{"subject of another version is kept", []string{"image"}, []string{"jobs.old", "jobs.gone"}, filtered, []string{"jobs.gone", "jobs.new", "jobs.old"}, "Restored subjects"},
		{"nothing missing", []string{"image"}, []string{"jobs.>"}, filtered, []string{"jobs.>"}, ""},
		{"new consumer not there yet", []string{"image"}, []string{"jobs.old"}, map[string]string{"image-old": "jobs.old"}, []string{"jobs.old"}, "does not store all subjects"},
		{"old consumer without a filter", []string{"image"}, []string{"jobs.old"}, map[string]string{"image-old": "", "image-new": "jobs.new"}, []string{"jobs.old"}, "does not store all subjects"},
		{"no stream", []string{"image"}, nil, nil, nil, ""},
		{"active module", []string{"other"}, []string{"jobs.old"}, filtered, []string{"jobs.old"}, ""},
		{"no selection", nil, []string{"jobs.old"}, filtered, []string{"jobs.old"}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			lm, logger, reg := newBareManager(t, bus)
			for _, name := range []string{"image", "other"} {
				if err := reg.Register(selectable(name)); err != nil {
					t.Fatal(err)
				}
			}
			lm.SetModuleSelection(types.ModuleSelection{Except: tt.except})
			if lm.streamPlan, err = NewStreamPlan(StreamRegistrations(services, nil)); err != nil {
				t.Fatal(err)
			}
			if tt.subjects != nil {
				if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "SHARED", Subjects: tt.subjects, MaxMsgs: 7, Description: "kept"}); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := js.DeleteStream(ctx, "SHARED"); err != nil {
						t.Error(err)
					}
				})
			}
			for name, filter := range tt.consumers {
				if _, err := js.CreateConsumer(ctx, "SHARED", jetstream.ConsumerConfig{Durable: name, FilterSubject: filter, AckPolicy: jetstream.AckExplicitPolicy}); err != nil {
					t.Fatal(err)
				}
			}
			logger.entries = nil

			lm.restoreIdleStreams(ctx, services, nil)

			warnings := slices.DeleteFunc(slices.Clone(logger.entries), func(e string) bool { return !strings.HasPrefix(e, "WARN") })
			if got := strings.Join(warnings, "\n"); (tt.log == "") != (got == "") || !strings.Contains(got, tt.log) {
				t.Errorf("log = %q, want %q", got, tt.log)
			}
			stream, err := js.Stream(ctx, "SHARED")
			if tt.subjects == nil {
				if err == nil {
					t.Error("the stream was created")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			cfg := stream.CachedInfo().Config
			slices.Sort(cfg.Subjects)
			if !slices.Equal(cfg.Subjects, tt.want) || cfg.MaxMsgs != 7 || cfg.Description != "kept" {
				t.Errorf("stream = %v, MaxMsgs %d, %q; want %v and the other settings unchanged", cfg.Subjects, cfg.MaxMsgs, cfg.Description, tt.want)
			}
		})
	}
}

// lostLookup is a JetStream that never answers the first stream lookup.
type lostLookup struct {
	*eventbus.NatsJetStream
	lookups int
}

func (l *lostLookup) Stream(ctx context.Context, name string) (jetstream.Stream, error) {
	if l.lookups++; l.lookups == 1 {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return nil, jetstream.ErrStreamNotFound
}

// lostLookupBus is an event bus with that JetStream.
type lostLookupBus struct {
	types.EventBus
	js *lostLookup
}

func (b *lostLookupBus) EventStream() (types.EventStream, error) { return b.js, nil }

// TestRestoreIdleStreams_LostRequest: a request that gets lost while the routes
// come up is sent again soon, and does not use up the time for the step.
func TestRestoreIdleStreams_LostRequest(t *testing.T) {
	js := &lostLookup{NatsJetStream: &eventbus.NatsJetStream{}}
	lm, logger, reg := newBareManager(t, &lostLookupBus{newMockEventBus(), js})
	if err := reg.Register(selectable("image")); err != nil {
		t.Fatal(err)
	}
	lm.SetModuleSelection(types.ModuleSelection{Except: []string{"image"}})
	services := []*types.ServiceEntry{{Name: "render", ModuleName: "image", Type: types.ServiceTypeStreamConsumer,
		StreamConsumerConfig: &types.StreamConsumerConfig{Stream: types.StreamConfig{Name: "JOBS", Subjects: []string{"jobs"}}}}}
	var err error
	if lm.streamPlan, err = NewStreamPlan(StreamRegistrations(services, nil)); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	lm.restoreIdleStreams(context.Background(), services, nil)
	if took := time.Since(start); js.lookups != 2 || took > idleStreamTimeout/2 {
		t.Errorf("%d lookups in %v, want a second one soon", js.lookups, took)
	}
	if log := strings.Join(logger.entries, "\n"); strings.Contains(log, "Cannot check") {
		t.Errorf("log = %s", log)
	}
}

// TestIdleStreams: a stream is idle when no active module has a registration
// on it, whichever comes first.
func TestIdleStreams(t *testing.T) {
	lm, _, reg := newBareManager(t, newMockEventBus())
	for _, name := range []string{"image", "orders"} {
		if err := reg.Register(selectable(name)); err != nil {
			t.Fatal(err)
		}
	}
	event := func(module, stream string) types.EventStreamConsumerEntry {
		return types.EventStreamConsumerEntry{Module: selectable(module), Config: types.StreamConsumerConfig{Stream: types.StreamConfig{Name: stream}}}
	}
	service := &types.ServiceEntry{ModuleName: "image", Type: types.ServiceTypeStreamConsumer,
		StreamConsumerConfig: &types.StreamConsumerConfig{Stream: types.StreamConfig{Name: "SERVICE"}}}
	events := []types.EventStreamConsumerEntry{
		event("image", "IDLE"), event("image", "IDLE"), event("orders", "ACTIVE"),
		event("image", "MIXED"), event("orders", "MIXED"), event("orders", "MIXED-2"), event("image", "MIXED-2"),
	}
	lm.SetModuleSelection(types.ModuleSelection{Except: []string{"image"}})
	if got, want := lm.idleStreams([]*types.ServiceEntry{service}, events), []string{"IDLE", "SERVICE"}; !slices.Equal(got, want) {
		t.Errorf("idle streams = %v, want %v", got, want)
	}
}

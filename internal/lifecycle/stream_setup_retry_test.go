package lifecycle

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/go-monolith/mono/internal/eventbus"
	"github.com/go-monolith/mono/pkg/types"
)

// TestRetryStreamSetup: only this variant retries a missing stream, and other
// errors are treated as by retryJetStream.
func TestRetryStreamSetup(t *testing.T) {
	missing := apiErr(jetstream.JSErrCodeStreamNotFound)
	tests := []struct {
		name  string
		errs  []error // of successive attempts
		want  error
		calls int
	}{
		{"missing stream", []error{missing, missing, nil}, nil, 3},
		{"missing stream and a transient error", []error{nats.ErrTimeout, missing, nil}, nil, 3},
		{"missing consumer", []error{jetstream.ErrConsumerNotFound}, jetstream.ErrConsumerNotFound, 1},
		{"other error after a missing stream", []error{missing, jetstream.ErrConsumerNotFound}, jetstream.ErrConsumerNotFound, 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lm, _ := newReadyTestManager(nil)
			calls := 0
			err := lm.retryStreamSetup(context.Background(), "step", func(context.Context) error {
				calls++
				return tt.errs[calls-1]
			})
			if !errors.Is(err, tt.want) || calls != tt.calls {
				t.Errorf("err = %v after %d calls, want %v after %d", err, calls, tt.want, tt.calls)
			}
		})
	}
}

// TestRetryStreamSetup_GivesUp: a stream that stays missing fails the step long
// before the JetStream ready timeout.
func TestRetryStreamSetup_GivesUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lm, _ := newReadyTestManager(nil)
		start := time.Now()
		err := lm.retryStreamSetup(context.Background(), "step", func(context.Context) error {
			return jetstream.ErrStreamNotFound
		})
		if took := time.Since(start); !errors.Is(err, jetstream.ErrStreamNotFound) || took < writtenStreamTimeout || took > writtenStreamTimeout+jetStreamRetryMaxBackoff {
			t.Errorf("err = %v after %s, want the error after about %s", err, took, writtenStreamTimeout)
		}
	})
}

// staleJetStream answers the first use of each stream after its first write
// with "stream not found", as a server of a forming cluster can.
type staleJetStream struct {
	*eventbus.NatsJetStream
	mu      sync.Mutex
	written map[string]bool
	stale   []string // streams reported missing, in order
}

func (s *staleJetStream) use(stream string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.written[stream] || slices.Contains(s.stale, stream) {
		return nil
	}
	s.stale = append(s.stale, stream)
	return jetstream.ErrStreamNotFound
}

func (s *staleJetStream) CreateOrUpdateStream(ctx context.Context, cfg types.StreamConfig) (jetstream.Stream, error) {
	stream, err := s.NatsJetStream.CreateOrUpdateStream(ctx, cfg)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.written[cfg.Name] = err == nil
	return stream, err
}

func (s *staleJetStream) CreateOrUpdateConsumer(ctx context.Context, stream string, cfg types.ConsumerConfig) (jetstream.Consumer, error) {
	if err := s.use(stream); err != nil {
		return nil, err
	}
	return s.NatsJetStream.CreateOrUpdateConsumer(ctx, stream, cfg)
}

func (s *staleJetStream) ConsumerInfo(ctx context.Context, stream, consumer string) (*jetstream.ConsumerInfo, error) {
	if err := s.use(stream); err != nil {
		return nil, err
	}
	return s.NatsJetStream.ConsumerInfo(ctx, stream, consumer)
}

type staleBus struct {
	types.EventBus
	js *staleJetStream
}

func (b *staleBus) EventStream() (types.EventStream, error) { return b.js, nil }

// streamKindsModule registers one of each kind of registration with a stream.
type streamKindsModule struct{ mockModule }

func (m *streamKindsModule) RegisterServices(c types.ServiceContainer) error {
	return errors.Join(
		c.RegisterStreamConsumerService("jobs", types.StreamConsumerConfig{Stream: types.StreamConfig{Name: "JOBS"}},
			func(context.Context, []*types.Msg) error { return nil }),
		c.RegisterCronService("tick", types.CronServiceConfig{Schedule: "@every 1h"},
			func(context.Context, *types.Msg) error { return nil }))
}

func (m *streamKindsModule) RegisterEventConsumers(r types.EventRegistry) error {
	def := types.BaseEventDefinition{ModuleName: "kinds", Name: "Done", Version: "v1", Subject: "events.kinds.v1.done"}
	return r.RegisterEventStreamConsumer(def, types.StreamConsumerConfig{Stream: types.StreamConfig{Name: "EVENTS", Subjects: []string{def.Subject}}},
		func(context.Context, []*types.Msg) error { return nil }, m)
}

// TestStart_StreamNotFoundAfterWrite: Start succeeds when each stream is
// reported missing once right after it was created (issue #128).
func TestStart_StreamNotFoundAfterWrite(t *testing.T) {
	s, err := server.NewServer(&server.Options{JetStream: true, Port: -1, StoreDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	go s.Start()
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
	if !s.ReadyForConnections(5 * time.Second) {
		t.Fatal("NATS server not ready")
	}
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	bus, err := eventbus.NewEventBus(nc, &mockLogger{})
	if err != nil {
		t.Fatal(err)
	}
	es, err := bus.EventStream()
	if err != nil {
		t.Fatal(err)
	}
	js := &staleJetStream{NatsJetStream: es.(*eventbus.NatsJetStream), written: map[string]bool{}}
	lm, _, reg := newBareManager(t, &staleBus{bus, js})
	if err := reg.Register(&streamKindsModule{mockModule{name: "kinds"}}); err != nil {
		t.Fatal(err)
	}
	if err := lm.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		if err := lm.Stop(context.Background()); err != nil {
			t.Errorf("Stop: %v", err)
		}
	})
	slices.Sort(js.stale)
	if want := []string{"EVENTS", "JOBS", types.CronStreamName("kinds", "tick")}; !slices.Equal(js.stale, want) {
		t.Errorf("streams reported missing = %v, want %v", js.stale, want)
	}
}

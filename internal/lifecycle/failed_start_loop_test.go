package lifecycle

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-monolith/mono/pkg/types"
	"github.com/nats-io/nats.go/jetstream"
)

// blockingFetchConsumer returns one message from Fetch once Release is closed.
type blockingFetchConsumer struct {
	mockJetStreamConsumer
	Fetching chan struct{}
	Release  chan struct{}
}

func (c *blockingFetchConsumer) Fetch(int, ...jetstream.FetchOpt) (jetstream.MessageBatch, error) {
	close(c.Fetching)
	<-c.Release
	return &mockMessageBatch{messages: []jetstream.Msg{&mockJetStreamMsg{data: []byte("m")}}}, nil
}

// TestFetchLoop_OfAFailedStartHandlesNothing: a loop blocked in Fetch while a
// failed Start was torn down handed the batch it then got to the handler of a
// module that had been stopped, because the retry's fetch context was live.
func TestFetchLoop_OfAFailedStartHandlesNothing(t *testing.T) {
	var handled atomic.Int32
	handler := func(context.Context, []*types.Msg) error { handled.Add(1); return nil }
	config := types.StreamConsumerConfig{Fetch: types.FetchConfig{BatchSize: 1, Timeout: time.Second}}
	loops := map[string]func(*lifecycleManager, context.Context, jetstream.Consumer){
		"stream consumer": func(lm *lifecycleManager, ctx context.Context, c jetstream.Consumer) {
			lm.runStreamConsumerLoop(ctx, c, &types.ServiceEntry{Name: "jobs", StreamConsumerConfig: &config, StreamConsumerHandler: handler}, &ConsumerRecord{})
		},
		"event stream consumer": func(lm *lifecycleManager, ctx context.Context, c jetstream.Consumer) {
			lm.runEventStreamConsumerLoop(ctx, c, types.EventStreamConsumerEntry{Config: config, Handler: handler}, &ConsumerRecord{})
		},
	}
	for name, run := range loops {
		t.Run(name, func(t *testing.T) {
			handled.Store(0)
			lm, _, _ := newBareManager(t, newMockEventBus())
			consumer := &blockingFetchConsumer{Fetching: make(chan struct{}), Release: make(chan struct{})}
			ctx, cancel := lm.newLoopContext()
			defer cancel()
			done := make(chan struct{})
			go func() { defer close(done); run(lm, ctx, consumer) }()
			<-consumer.Fetching

			// What Start does when its subscription setup fails.
			if err := lm.teardownNATSSubscriptions(context.Background()); err != nil {
				t.Fatal(err)
			}
			lm.resetSubscriptionState()
			close(consumer.Release)

			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("the loop did not end")
			}
			if n := handled.Load(); n != 0 {
				t.Errorf("handler called %d times after the teardown, want 0", n)
			}
		})
	}
}

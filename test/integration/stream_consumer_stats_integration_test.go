//go:build integration
// +build integration

package integration_test

import (
	"context"
	"errors"
	"testing"

	"github.com/go-monolith/mono"
	"github.com/go-monolith/mono/pkg/types"
)

func consumerStats(t *testing.T, app mono.MonoApplication, name string) types.StreamConsumerStats {
	t.Helper()
	for _, s := range app.StreamConsumerStats(context.Background()) {
		if s.Name == name {
			return s
		}
	}
	t.Fatalf("no stats for %s", name)
	return types.StreamConsumerStats{}
}

// A handler slower than the publisher shows as a growing backlog, a failing
// one as redeliveries and then given-up messages, and a deleted consumer as
// gone.
func TestIntegration_StreamConsumerStats(t *testing.T) {
	fw := newWorkerPoolApp(t, mono.WithJetStreamStorageDir(t.TempDir()))
	release := make(chan struct{})
	m := &testModule{name: "orders"}
	m.registerServicesFunc = func(c mono.ServiceContainer) error {
		slow := deadLetterConfig("SLOW", types.WorkQueuePolicy, nil)
		slow.Fetch.BatchSize = 1
		if err := c.RegisterStreamConsumerService("slow", slow, func(_ context.Context, msgs []*mono.Msg) error {
			<-release
			return msgs[0].Ack()
		}); err != nil {
			return err
		}
		failing := deadLetterConfig("FAILING", types.WorkQueuePolicy, &types.DeadLetterConfig{})
		failing.Consumer.MaxDeliver = 5
		if err := c.RegisterStreamConsumerService("failing", failing, poisonHandler); err != nil {
			return err
		}
		return c.RegisterCronService("tick", types.CronServiceConfig{Schedule: "@every 1h", Payload: []byte("x")},
			func(context.Context, *mono.Msg) error { panic("tick failed") })
	}
	if err := fw.Register(m); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if got := fw.StreamConsumerStats(context.Background()); got != nil {
		t.Errorf("before Start: %v, want nil", got)
	}
	startWorkerPoolApp(t, fw)
	defer close(release)

	previous := uint64(0)
	for range 2 {
		for range 5 {
			publishDurably(t, fw, &mono.Msg{Subject: "services.orders.slow", Data: []byte("x")})
		}
		eventually(t, "a growing backlog", func() bool { return consumerStats(t, fw, "slow").NumPending > previous })
		previous = consumerStats(t, fw, "slow").NumPending
	}
	if s := consumerStats(t, fw, "slow"); s.Kind != "stream_consumer" || s.Module != "orders" || s.Stream != "SLOW" || s.Consumer != "orders-slow" || s.Error != "" || s.Gone {
		t.Errorf("slow = %+v", s)
	}

	publishDurably(t, fw, &mono.Msg{Subject: "services.orders.failing", Data: []byte("poison")})
	eventually(t, "a redelivery", func() bool { return consumerStats(t, fw, "failing").NumRedelivered == 1 })
	eventually(t, "the dead letter", func() bool {
		s := consumerStats(t, fw, "failing")
		return s.GivenUp == 1 && s.DeadLettered == 1 && s.HandlerErrors == 5 && s.HandlerPanics == 0 && s.NumAckPending == 0
	})

	publishDurably(t, fw, &mono.Msg{Subject: "services.orders.tick", Data: []byte("x")})
	eventually(t, "the cron handler's panic", func() bool {
		s := consumerStats(t, fw, "tick")
		return s.Kind == "cron" && s.HandlerPanics > 0
	})

	health := fw.StreamHealth(context.Background())
	if len(health) != 3 {
		t.Fatalf("%d streams, want 3: %+v", len(health), health)
	}
	if h := health[2]; h.Name != "SLOW" || h.Msgs != 10 || h.Bytes == 0 || h.Consumers != 1 || h.Error != "" || h.LostMsgs != 0 {
		t.Errorf("SLOW = %+v", h)
	}

	if err := conflictStream(t, fw, "FAILING").DeleteConsumer(context.Background(), "orders-failing"); err != nil {
		t.Fatalf("DeleteConsumer: %v", err)
	}
	if s := consumerStats(t, fw, "failing"); !s.Gone || s.Error == "" {
		t.Errorf("deleted consumer = %+v, want gone", s)
	}
	eventually(t, "failed fetches", func() bool { return consumerStats(t, fw, "failing").FetchFailures > 0 })
	if err := conflictEventStream(t, fw).DeleteStream(context.Background(), "FAILING"); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("DeleteStream: %v", err)
	}
	if s := consumerStats(t, fw, "failing"); !s.Gone {
		t.Errorf("deleted stream = %+v, want gone", s)
	}
}

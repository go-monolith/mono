package container

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

type delayedStream struct {
	types.EventStream
	published *types.Msg
	err       error
}

func (s *delayedStream) PublishMsg(_ context.Context, msg *types.Msg) (types.MsgPubAck, error) {
	s.published = msg
	return nil, s.err
}

func TestPublishDelayed(t *testing.T) {
	es := &delayedStream{}
	client := &streamConsumerClient{subject: "services.orders.process", eventPublisher: es, serviceName: "process", moduleName: "orders", stream: "ORDERS", delayed: true}
	at := time.Date(2026, 1, 2, 3, 4, 5, 600_000_000, time.FixedZone("", 3600))
	msg := &types.Msg{Data: []byte("x"), Header: types.Header{"Trace": {"abc"}}}
	if _, err := client.PublishDelayed(t.Context(), msg, at, "id-1"); err != nil {
		t.Fatal(err)
	}
	if es.published.Subject != "mono.delayed.orders.process.id-1" {
		t.Errorf("subject %q", es.published.Subject)
	}
	for key, want := range map[string]string{
		types.HeaderNatsSchedule:       "@at 2026-01-02T02:04:05.6Z",
		types.HeaderNatsScheduleTarget: "services.orders.process",
		"Trace":                        "abc",
	} {
		if got := es.published.Header.Get(key); got != want {
			t.Errorf("%s = %q, want %q", key, got, want)
		}
	}
	if len(msg.Header) != 1 || msg.Subject != "" {
		t.Errorf("the caller's message was modified: %+v", msg)
	}

	es.err = &jetstream.APIError{ErrorCode: schedulesDisabled}
	if _, err := client.PublishDelayed(t.Context(), msg, at, "id-1"); !errors.Is(err, monoerrors.ErrDelayedPublishNotEnabled) {
		t.Errorf("stream without schedules: %v", err)
	}

	es.published = nil
	for _, id := range []string{"", "*", ">", "a.b", "a b"} {
		if _, err := client.PublishDelayed(t.Context(), msg, at, id); !errors.Is(err, monoerrors.ErrInvalidConfiguration) {
			t.Errorf("publish with id %q: %v", id, err)
		}
		if err := client.CancelDelayed(t.Context(), id); !errors.Is(err, monoerrors.ErrInvalidConfiguration) {
			t.Errorf("cancel of id %q: %v", id, err)
		}
	}
	client.delayed = false
	if _, err := client.PublishDelayed(t.Context(), msg, at, "id"); !errors.Is(err, monoerrors.ErrDelayedPublishNotEnabled) {
		t.Errorf("service without DelayedPublish: %v", err)
	}
	if err := client.CancelDelayed(t.Context(), "id"); !errors.Is(err, monoerrors.ErrDelayedPublishNotEnabled) {
		t.Errorf("cancel without DelayedPublish: %v", err)
	}
	if es.published != nil {
		t.Error("a rejected publish was sent")
	}
}

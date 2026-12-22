package helper

import (
	"context"
	"errors"
	"testing"
	"time"

	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

type batchBus struct {
	types.EventBus
	msgs []*types.Msg
}

func (b *batchBus) PublishBatch(_ context.Context, msgs []*types.Msg) (types.BatchPubAck, error) {
	b.msgs = msgs
	return nil, nil
}

func TestPublishBatch(t *testing.T) {
	type payload struct {
		ID int `json:"id"`
	}
	created := EventDefinition[payload]("order", "OrderCreated", "v1")
	ship := StreamConsumerService[payload]("shipping", "ship")
	raw := &types.Msg{Subject: "raw", Data: []byte("x")}
	bus := &batchBus{}
	if _, err := PublishBatch(t.Context(), bus,
		BatchEvent(created, payload{1}, WithMsgID("a")), BatchService(ship, payload{2}), BatchMsg(raw)); err != nil {
		t.Fatal(err)
	}
	want := []struct{ subject, data, id string }{
		{created.Subject, `{"id":1}`, "a"}, {"services.shipping.ship", `{"id":2}`, ""}, {"raw", "x", ""},
	}
	if len(bus.msgs) != len(want) {
		t.Fatalf("%d messages, want %d", len(bus.msgs), len(want))
	}
	for i, w := range want {
		if m := bus.msgs[i]; m.Subject != w.subject || string(m.Data) != w.data || m.Header.Get(MsgIDHeader) != w.id {
			t.Errorf("message %d = %+v, want %+v", i+1, m, w)
		}
	}

	bus.msgs = nil
	for name, tc := range map[string]struct {
		item BatchItem
		want error
	}{
		"delay":               {BatchEvent(created, payload{1}, WithDelay(time.Minute)), ErrDelayInBatch},
		"empty message ID":    {BatchService(ship, payload{1}, WithMsgID("")), ErrEmptyMsgID},
		"nil item":            {nil, monoerrors.ErrInvalidConfiguration},
		"zero-value contract": {BatchService(StreamConsumerDefinition[payload]{}, payload{1}), nil},
		"zero-value event":    {BatchEvent(types.EventDefinition[payload]{}, payload{1}), nil},
	} {
		_, err := PublishBatch(t.Context(), bus, BatchMsg(raw), tc.item)
		if err == nil || tc.want != nil && !errors.Is(err, tc.want) {
			t.Errorf("%s: %v, want %v", name, err, tc.want)
		}
	}
	if bus.msgs != nil {
		t.Error("a batch with an invalid item was published")
	}
	if _, err := PublishBatch(t.Context(), struct{ types.EventBus }{}, BatchMsg(raw)); !errors.Is(err, monoerrors.ErrJetStreamNotEnabled) {
		t.Errorf("bus without batches: %v", err)
	}
}

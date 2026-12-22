package helper

import (
	"errors"
	"testing"
	"time"

	"github.com/go-monolith/mono/pkg/types"
)

func TestDelayOptions(t *testing.T) {
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	o, err := buildPublishOptions([]PublishOption{WithDelay(time.Hour), WithDeliverAt(at)})
	if err != nil || !o.delayed || !o.deliverAt.Equal(at) {
		t.Errorf("options %+v, err %v; want the last one to count", o, err)
	}
	before := time.Now()
	o, err = buildPublishOptions([]PublishOption{WithDelay(time.Hour)})
	if err != nil || o.deliverAt.Before(before.Add(time.Hour)) || o.deliverAt.After(time.Now().Add(time.Hour)) {
		t.Errorf("deliverAt = %v, err %v", o.deliverAt, err)
	}
	if _, err = buildPublishOptions([]PublishOption{WithDeliverAt(time.Time{})}); !errors.Is(err, ErrZeroDeliverAt) {
		t.Errorf("zero time: err = %v", err)
	}
}

func TestDelayedID(t *testing.T) {
	if DelayedID(delayedPubAck{id: "x"}) != "x" || DelayedID(nil) != "" {
		t.Error("DelayedID of an acknowledgement")
	}
	if a, b := DelayedIDForMsgID("order 1.*"), DelayedIDForMsgID("order 2"); a == b || a != DelayedIDForMsgID("order 1.*") {
		t.Errorf("ids %q and %q must differ and be stable", a, b)
	}
	header := func(scheduler string) *types.Msg {
		return &types.Msg{Header: types.Header{types.HeaderNatsScheduler: {scheduler}}}
	}
	if id, ok := types.DelayedID(header(types.DelayedSubject("orders", "process", "x"))); !ok || id != "x" {
		t.Errorf("delayed message: %q %v", id, ok)
	}
	for _, msg := range []*types.Msg{nil, {}, header("services.jobs.tick.schedule")} {
		if id, ok := types.DelayedID(msg); ok {
			t.Errorf("%+v reported as delayed (%q)", msg, id)
		}
	}
}

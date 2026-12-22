package lifecycle_test

import (
	"errors"
	"testing"
	"time"

	"github.com/go-monolith/mono/internal/lifecycle"
	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

func TestCheckPinnedDelivery(t *testing.T) {
	fetch := types.FetchConfig{BatchSize: 10, Timeout: 5 * time.Second}
	for name, tc := range map[string]struct {
		cfg types.StreamConsumerConfig
		ok  bool
	}{
		"shared":                       {types.StreamConsumerConfig{Fetch: fetch}, true},
		"pinned":                       {types.StreamConsumerConfig{Fetch: fetch, Delivery: types.DeliveryPinned}, true},
		"pinned, same MaxAckPending":   {types.StreamConsumerConfig{Fetch: fetch, Delivery: types.DeliveryPinned, Consumer: types.ConsumerConfig{MaxAckPending: 10}}, true},
		"pinned, shortest TTL":         {types.StreamConsumerConfig{Fetch: fetch, Delivery: types.DeliveryPinned, Consumer: types.ConsumerConfig{PinnedTTL: 6 * time.Second}}, true},
		"pinned, TTL too short":        {types.StreamConsumerConfig{Fetch: fetch, Delivery: types.DeliveryPinned, Consumer: types.ConsumerConfig{PinnedTTL: 5 * time.Second}}, false},
		"pinned, other MaxAckPending":  {types.StreamConsumerConfig{Fetch: fetch, Delivery: types.DeliveryPinned, Consumer: types.ConsumerConfig{MaxAckPending: 1000}}, false},
		"pinned, no acknowledgements":  {types.StreamConsumerConfig{Fetch: fetch, Delivery: types.DeliveryPinned, Consumer: types.ConsumerConfig{AckPolicy: types.AckNonePolicy}}, false},
		"pinned, MaxRequestBatch":      {types.StreamConsumerConfig{Fetch: fetch, Delivery: types.DeliveryPinned, Consumer: types.ConsumerConfig{MaxRequestBatch: 10}}, false},
		"shared with a PinnedTTL":      {types.StreamConsumerConfig{Fetch: fetch, Consumer: types.ConsumerConfig{PinnedTTL: time.Minute}}, false},
		"group set by the application": {types.StreamConsumerConfig{Fetch: fetch, Delivery: types.DeliveryPinned, Consumer: types.ConsumerConfig{PinnedGroup: "x"}}, false},
		"unknown mode":                 {types.StreamConsumerConfig{Fetch: fetch, Delivery: 7}, false},
	} {
		t.Run(name, func(t *testing.T) {
			entry := &types.ServiceEntry{Type: types.ServiceTypeStreamConsumer, ModuleName: "m", Name: "s", StreamConsumerConfig: &tc.cfg}
			for kind, err := range map[string]error{
				"service": lifecycle.CheckPinnedDelivery([]*types.ServiceEntry{entry}, nil),
				"event":   lifecycle.CheckPinnedDelivery(nil, []types.EventStreamConsumerEntry{{Config: tc.cfg}}),
			} {
				if tc.ok && err != nil {
					t.Errorf("%s: %v", kind, err)
				}
				if !tc.ok && !errors.Is(err, monoerrors.ErrInvalidConfiguration) {
					t.Errorf("%s: err = %v, want ErrInvalidConfiguration", kind, err)
				}
			}
		})
	}
}

func TestPinConsumer(t *testing.T) {
	if got := lifecycle.PinConsumer(types.ConsumerConfig{MaxAckPending: 7}, types.StreamConsumerConfig{}); got.PinnedGroup != "" || got.PinnedTTL != 0 || got.MaxAckPending != 7 {
		t.Errorf("shared consumer changed: %+v", got)
	}
	for timeout, want := range map[time.Duration]time.Duration{5 * time.Second: 30 * time.Second, time.Minute: 2 * time.Minute} {
		got := lifecycle.PinConsumer(types.ConsumerConfig{}, types.StreamConsumerConfig{Delivery: types.DeliveryPinned, Fetch: types.FetchConfig{BatchSize: 3, Timeout: timeout}})
		if got.PinnedGroup != lifecycle.PinnedGroup || got.MaxAckPending != 3 || got.PinnedTTL != want {
			t.Errorf("fetch timeout %v: %+v, want PinnedTTL %v", timeout, got, want)
		}
	}
}

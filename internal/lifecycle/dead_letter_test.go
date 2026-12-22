package lifecycle_test

import (
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/go-monolith/mono/internal/lifecycle"
	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

func TestCheckDeadLetterSubjects(t *testing.T) {
	service := func(subject string, filter string) *types.ServiceEntry {
		return &types.ServiceEntry{
			Type: types.ServiceTypeStreamConsumer, ModuleName: "orders", Name: "process",
			StreamConsumerConfig: &types.StreamConsumerConfig{
				Stream:     types.StreamConfig{Name: "ORDERS", Subjects: []string{"orders.>"}},
				Consumer:   types.ConsumerConfig{FilterSubject: filter},
				DeadLetter: &types.DeadLetterConfig{Subject: subject},
			},
		}
	}
	cron := func(subject string) *types.ServiceEntry {
		return &types.ServiceEntry{
			Type: types.ServiceTypeCron, ModuleName: "jobs", Name: "tick", Subject: "services.jobs.tick",
			CronConfig: &types.CronServiceConfig{SourceSubject: "readings", DeadLetter: &types.DeadLetterConfig{Subject: subject}},
		}
	}
	for name, tc := range map[string]struct {
		entry *types.ServiceEntry
		ok    bool
	}{
		"default":                  {service("", ""), true},
		"another subject":          {service("failed.orders", ""), true},
		"own subject":              {service("orders.failed", ""), false},
		"own stream, filtered out": {service("orders.failed", "orders.new"), true},
		"wildcard":                 {service("failed.*", ""), false},
		"empty token":              {service("failed..orders", ""), false},
		"space":                    {service("failed orders", ""), false},
		"cron, another subject":    {cron("failed.jobs"), true},
		"cron, own subject":        {cron("services.jobs.tick"), false},
		"cron, its schedule":       {cron("services.jobs.tick.schedule"), false},
		"cron, its source":         {cron("readings"), false},
		"default, consuming the dead-letter stream": {&types.ServiceEntry{
			Type: types.ServiceTypeStreamConsumer, ModuleName: "ops", Name: "failed",
			StreamConsumerConfig: &types.StreamConsumerConfig{
				Stream:     types.StreamConfig{Name: types.DeadLetterStreamName, Subjects: []string{"mono.dead-letter.>"}},
				DeadLetter: &types.DeadLetterConfig{},
			},
		}, false},
		"no dead-letter config (nil)": {&types.ServiceEntry{CronConfig: &types.CronServiceConfig{}}, true},
	} {
		t.Run(name, func(t *testing.T) {
			err := lifecycle.CheckDeadLetterSubjects([]*types.ServiceEntry{tc.entry}, nil)
			if tc.ok && err != nil {
				t.Errorf("err = %v", err)
			}
			if !tc.ok && !errors.Is(err, monoerrors.ErrInvalidConfiguration) {
				t.Errorf("err = %v, want ErrInvalidConfiguration", err)
			}
		})
	}
}

func TestConsumerNeedsMessage(t *testing.T) {
	info := func(floor, pending uint64, ackPending int, filters ...string) *jetstream.ConsumerInfo {
		return &jetstream.ConsumerInfo{
			AckFloor: jetstream.SequenceInfo{Stream: floor}, NumPending: pending, NumAckPending: ackPending,
			Config: jetstream.ConsumerConfig{FilterSubjects: filters},
		}
	}
	for name, tc := range map[string]struct {
		info *jetstream.ConsumerInfo
		want bool
	}{
		"not delivered yet":            {info(4, 1, 0), true},
		"awaiting acknowledgement":     {info(4, 0, 1), true},
		"past it":                      {info(5, 3, 1), false},
		"nothing pending, floor stale": {info(0, 0, 0), false},
		"other subject":                {info(0, 9, 9, "b.>"), false},
		"one of its subjects":          {info(0, 9, 9, "b.>", "a.*"), true},
	} {
		if got := lifecycle.ConsumerNeedsMessage(tc.info, "a.x", 5); got != tc.want {
			t.Errorf("%s: %v, want %v", name, got, tc.want)
		}
	}
}

func TestDeadLetterHeaders_DropsServerHeaders(t *testing.T) {
	record := lifecycle.NewConsumerRecord("stream_consumer", "orders", "process", "ORDERS", "orders-process", nil)
	original := &types.Msg{Subject: "orders.new", Header: types.Header{
		"Nats-Msg-Id": {"id-1"}, "Nats-Rollup": {"sub"}, "Nats-Schedule": {"@every 1m"}, "Traceparent": {"00-1"},
	}}
	got := lifecycle.DeadLetterHeaders(record, original, time.Unix(0, 5), 7, 3, types.DeadLetterReasonMaxDeliver)
	for key, want := range map[string]string{
		"Nats-Msg-Id":                  "dead-letter.ORDERS.orders-process.5.7",
		"Nats-Rollup":                  "",
		"Nats-Schedule":                "",
		"Traceparent":                  "00-1",
		types.HeaderDeadLetterMsgID:    "id-1",
		types.HeaderDeadLetterSequence: "7",
	} {
		if got.Get(key) != want {
			t.Errorf("%s = %q, want %q", key, got.Get(key), want)
		}
	}
	if original.Header.Get("Nats-Msg-Id") != "id-1" {
		t.Error("the original's headers were modified")
	}
}

func TestDeadLetterRetryDelay(t *testing.T) {
	for attempts, want := range map[uint64]time.Duration{
		0: time.Second, 1: time.Second, 2: 2 * time.Second, 5: 16 * time.Second, 10: 5 * time.Minute, 1 << 40: 5 * time.Minute,
	} {
		if got := lifecycle.DeadLetterRetryDelay(attempts); got != want {
			t.Errorf("after %d attempts: %v, want %v", attempts, got, want)
		}
	}
}

func TestDeadLetterDurable_KeepsPairsApart(t *testing.T) {
	if a, b := lifecycle.DeadLetterDurable("a-b", "c"), lifecycle.DeadLetterDurable("a", "b-c"); a == b {
		t.Errorf("both are %q", a)
	}
}

func TestStreamHolds(t *testing.T) {
	state := jetstream.StreamState{Msgs: 3, FirstSeq: 5, LastSeq: 9, Deleted: []uint64{6, 8}}
	for seq, want := range map[uint64]bool{4: false, 5: true, 6: false, 7: true, 8: false, 9: true, 10: false} {
		if got := lifecycle.StreamHolds(state, seq); got != want {
			t.Errorf("sequence %d: %v, want %v", seq, got, want)
		}
	}
	if lifecycle.StreamHolds(jetstream.StreamState{FirstSeq: 5, LastSeq: 5}, 5) {
		t.Error("an empty stream holds nothing")
	}
}

func TestHandledUpTo(t *testing.T) {
	info := func(floor, pending uint64, ackPending int) *jetstream.ConsumerInfo {
		return &jetstream.ConsumerInfo{AckFloor: jetstream.SequenceInfo{Stream: floor}, NumPending: pending, NumAckPending: ackPending}
	}
	for name, tc := range map[string]struct {
		info *jetstream.ConsumerInfo
		want bool
	}{
		"busy with later ones": {info(10, 5, 5), true},
		"idle":                 {info(3, 0, 0), true},
		"not delivered":        {info(3, 1, 0), false},
		"waiting for a retry":  {info(3, 0, 1), false},
	} {
		if got := lifecycle.HandledUpTo(tc.info, 10); got != tc.want {
			t.Errorf("%s: %v, want %v", name, got, tc.want)
		}
	}
}

func TestIsTooLarge(t *testing.T) {
	for _, err := range []error{nats.ErrMaxPayload, &jetstream.APIError{ErrorCode: 10054}, &jetstream.APIError{ErrorCode: 10097}} {
		if !lifecycle.IsTooLarge(err) {
			t.Errorf("%v is too large", err)
		}
	}
	if lifecycle.IsTooLarge(nats.ErrTimeout) || lifecycle.IsTooLarge(&jetstream.APIError{ErrorCode: 10077}) {
		t.Error("other errors are not")
	}
}

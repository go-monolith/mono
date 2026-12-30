package lifecycle

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/nats-io/nats.go/jetstream"

	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

// oldServerStream answers a stream write as a server that does (schedules) or
// does not know message schedules. The first rejected writes fail with err.
type oldServerStream struct {
	immutableTestEventStream
	schedules bool
	err       error
	rejected  int
	writes    int
}

func (e *oldServerStream) CreateOrUpdateStream(_ context.Context, cfg types.StreamConfig) (jetstream.Stream, error) {
	e.writes++
	if e.writes <= e.rejected {
		return nil, e.err
	}
	return &immutableTestStream{info: &jetstream.StreamInfo{Config: jetstream.StreamConfig{
		Name: cfg.Name, AllowMsgSchedules: cfg.AllowMsgSchedules && e.schedules,
	}}}, nil
}

// TestStreamWrite_MsgSchedulesNotSupported: a server that ignores message
// schedules fails the setup of cron services and delayed messages.
func TestStreamWrite_MsgSchedulesNotSupported(t *testing.T) {
	ttlStream := &immutableTestStream{info: &jetstream.StreamInfo{Config: jetstream.StreamConfig{AllowMsgTTL: true}}}
	tests := []struct {
		name      string
		wanted    bool // the configuration enables schedules
		schedules bool // the server knows them
		rejected  int  // writes rejected first
		want      error
	}{
		{"old server", true, false, 0, monoerrors.ErrMessageSchedulesNotSupported},
		{"current server", true, true, 0, nil},
		{"not used", false, false, 0, nil},
		{"old server, repeated write", true, false, 1, monoerrors.ErrMessageSchedulesNotSupported},
		{"current server, repeated write", true, true, 1, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := types.StreamConfig{Name: "S", AllowMsgSchedules: tt.wanted}
			lm, _ := newReadyTestManager(nil)
			es := &oldServerStream{schedules: tt.schedules, rejected: tt.rejected, err: invalidConfigErr("message TTL status can not be disabled")}
			es.stream = ttlStream
			if err := lm.WriteCronStream(context.Background(), es, cfg); !errors.Is(err, tt.want) {
				t.Errorf("WriteCronStream: %v, want %v", err, tt.want)
			}
			if tt.rejected > 0 {
				return
			}
			es = &oldServerStream{schedules: tt.schedules}
			if _, err := lm.WriteStream(context.Background(), es, cfg, "service"); !errors.Is(err, tt.want) {
				t.Errorf("WriteStream: %v, want %v", err, tt.want)
			}
		})
	}
}

// TestExplainScheduleRejection: nats-server 2.12 rejects the schedules of cron
// services with code 10189; the error then names the version needed.
func TestExplainScheduleRejection(t *testing.T) {
	for _, tt := range []struct {
		err       error
		explained bool
	}{
		{apiErr(10189), true},
		{apiErr(jetstream.JSErrCodeStreamNotFound), false},
		{nil, false},
	} {
		got := explainScheduleRejection(tt.err)
		if !errors.Is(got, tt.err) || (got != nil && strings.Contains(got.Error(), "2.14 or later")) != tt.explained {
			t.Errorf("explainScheduleRejection(%v) = %v", tt.err, got)
		}
	}
}

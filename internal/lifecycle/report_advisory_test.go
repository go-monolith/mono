package lifecycle

import (
	"testing"

	"github.com/go-monolith/mono/pkg/types"
)

// TestReportAdvisory: a message that was deleted is a warning and has its own
// counter; any other termination is an error.
func TestReportAdvisory(t *testing.T) {
	advisory := func(reason string) string {
		return `{"type":"io.nats.jetstream.advisory.v1.terminated","stream":"S","consumer":"C","consumer_seq":2,"stream_seq":7,"deliveries":1` + reason + `}`
	}
	tests := []struct {
		name, data          string
		terminated, deleted int64
	}{
		{"by the handler", advisory(""), 1, 0},
		{"by the handler with a reason", advisory(`,"reason":"bad order"`), 1, 0},
		{"deleted while unacknowledged", advisory(`,"reason":"Unacknowledged message was deleted"`), 0, 1},
		{"deleted by a stream limit", advisory(`,"reason":"Message deleted by stream limits"`), 0, 1},
		{"unreadable advisory", "{", 1, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lm, logger := newReadyTestManager(nil)
			record := &ConsumerRecord{Module: "m", Stream: "S", Consumer: "C"}
			lm.reportAdvisory(record, &types.Msg{Data: []byte(tt.data)}, TerminatedMessage, &record.Terminated)
			if a, b := record.Terminated.Load(), record.Deleted.Load(); a != tt.terminated || b != tt.deleted {
				t.Errorf("terminated %d, deleted %d; want %d, %d", a, b, tt.terminated, tt.deleted)
			}
			if logger.hasErrorContaining(TerminatedMessage) != (tt.terminated > 0) || logger.hasWarnContaining(DeletedMessage) != (tt.deleted > 0) {
				t.Errorf("wrong log: %v", logger.entries)
			}
		})
	}
}

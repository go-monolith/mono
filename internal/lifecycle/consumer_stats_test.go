package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/go-monolith/mono/pkg/helper"
	"github.com/go-monolith/mono/pkg/types"
)

// statsStream answers ConsumerInfo with answer; other methods are not used.
type statsStream struct {
	types.EventStream
	answer func(ctx context.Context, consumer string) (*jetstream.ConsumerInfo, error)
}

func (s statsStream) ConsumerInfo(ctx context.Context, _, consumer string) (*jetstream.ConsumerInfo, error) {
	return s.answer(ctx, consumer)
}

func (s statsStream) Stream(ctx context.Context, _ string) (jetstream.Stream, error) {
	_, err := s.answer(ctx, "")
	return nil, err
}

func statsManager(n int, es types.EventStream) *lifecycleManager {
	lm := &lifecycleManager{logger: &mockLogger{}, eventBus: &mockEventBus{eventStream: es}}
	for i := range n {
		lm.consumerRecords = append(lm.consumerRecords,
			NewConsumerRecord("stream_consumer", "orders", fmt.Sprint(i), fmt.Sprintf("S%02d", i), fmt.Sprint(i), nil))
	}
	return lm
}

// JetStream that does not answer must not hold the caller up beyond the
// budget, whatever the number of consumers, and every consumer is reported.
func TestStreamConsumerStats_BoundedWhenJetStreamDoesNotAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lm := statsManager(100, statsStream{answer: func(ctx context.Context, _ string) (*jetstream.ConsumerInfo, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}})
		lm.consumerRecords[99].GivenUp.Add(3)
		start := time.Now()
		stats := lm.StreamConsumerStats(t.Context())
		if took := time.Since(start); took != StatsTimeout {
			t.Errorf("took %v, want %v", took, StatsTimeout)
		}
		if len(stats) != 100 {
			t.Fatalf("%d consumers reported, want 100", len(stats))
		}
		for i, s := range stats {
			if s.Name != fmt.Sprint(i) || s.Error == "" || s.Gone {
				t.Fatalf("stats[%d] = %+v, want it in order, with an error and not gone", i, s)
			}
		}
		if stats[99].GivenUp != 3 {
			t.Errorf("GivenUp = %d, want the counter without the server's answer", stats[99].GivenUp)
		}

		start = time.Now()
		if got := lm.StreamHealth(t.Context()); len(got) != 100 || got[0].Error == "" {
			t.Errorf("StreamHealth = %d entries, first %+v", len(got), got[0])
		}
		if took := time.Since(start); took != StatsTimeout {
			t.Errorf("StreamHealth took %v, want %v", took, StatsTimeout)
		}
	})
}

// One consumer without a leader does not keep the others from being read.
func TestStreamConsumerStats_OneSlowConsumer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lm := statsManager(20, statsStream{answer: func(ctx context.Context, consumer string) (*jetstream.ConsumerInfo, error) {
			switch consumer {
			case "0":
				<-ctx.Done()
				return nil, ctx.Err()
			case "1":
				return nil, fmt.Errorf("failed to get consumer: %w", jetstream.ErrConsumerNotFound)
			}
			return &jetstream.ConsumerInfo{NumPending: 7, NumAckPending: 2, NumRedelivered: 1, AckFloor: jetstream.SequenceInfo{Stream: 4}}, nil
		}})
		stats := lm.StreamConsumerStats(t.Context())
		if stats[0].Error == "" || stats[0].Gone {
			t.Errorf("slow consumer: %+v", stats[0])
		}
		if !stats[1].Gone || stats[1].Error == "" {
			t.Errorf("deleted consumer: %+v", stats[1])
		}
		for _, s := range stats[2:] {
			if s.Error != "" || s.NumPending != 7 || s.NumAckPending != 2 || s.NumRedelivered != 1 || s.AckFloorStreamSeq != 4 {
				t.Errorf("stats = %+v", s)
			}
		}
	})
}

func TestConsumerRecord_CountHandlerError(t *testing.T) {
	r := &ConsumerRecord{}
	r.countHandlerError(nil)
	r.countHandlerError(errors.New("failed"))
	r.countHandlerError(&handlerPanicError{Value: "boom"})
	_, _, err := helper.DecodeBatch([]*types.Msg{{}, {}, {}}, func(*types.Msg) (int, error) { return 0, errors.New("bad") })
	r.countHandlerError(errors.Join(nil, fmt.Errorf("event: %w", err)))
	if e, p, u := r.HandlerErrors.Load(), r.HandlerPanics.Load(), r.Undecodable.Load(); e != 3 || p != 1 || u != 3 {
		t.Errorf("errors %d, panics %d, undecodable %d; want 3, 1, 3", e, p, u)
	}
}

func TestStreamHealthFromInfo(t *testing.T) {
	got := StreamHealthFromInfo("ORDERS", &jetstream.StreamInfo{
		State: jetstream.StreamState{Msgs: 10, Bytes: 100, Consumers: 2, Lost: &jetstream.LostStreamData{Msgs: []uint64{3, 4}, Bytes: 20}},
		Cluster: &jetstream.ClusterInfo{
			Leader: "n1", Desired: &jetstream.DesiredClusterInfo{},
			Replicas: []*jetstream.PeerInfo{{Name: "n2", Current: true, Lag: 1}, {Name: "n3", Offline: true, Active: time.Minute}},
		},
		Mirror:  &jetstream.StreamSourceInfo{Name: "ORIGIN", Lag: 5, Error: &jetstream.APIError{Description: "no access"}},
		Sources: []*jetstream.StreamSourceInfo{{Name: "OTHER"}},
	})
	if got.Msgs != 10 || got.Bytes != 100 || got.Consumers != 2 || got.LostMsgs != 2 || got.LostBytes != 20 || got.Leader != "n1" || !got.Moving {
		t.Errorf("health = %+v", got)
	}
	if len(got.Replicas) != 2 || !got.Replicas[0].Current || got.Replicas[0].Lag != 1 || !got.Replicas[1].Offline || got.Replicas[1].Active != time.Minute {
		t.Errorf("replicas = %+v", got.Replicas)
	}
	if len(got.Sources) != 2 || !got.Sources[0].Mirror || got.Sources[0].Error == "" || got.Sources[1].Mirror || got.Sources[1].Error != "" {
		t.Errorf("sources = %+v", got.Sources)
	}
	if single := StreamHealthFromInfo("ORDERS", &jetstream.StreamInfo{}); single.Leader != "" || single.Replicas != nil || single.Moving {
		t.Errorf("single server = %+v", single)
	}
}

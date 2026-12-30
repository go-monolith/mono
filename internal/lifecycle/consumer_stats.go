package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/go-monolith/mono/internal/eventbus"
	"github.com/go-monolith/mono/pkg/types"
)

const (
	// StatsTimeout bounds one StreamConsumerStats or StreamHealth call,
	// however many consumers or streams there are.
	StatsTimeout = 5 * time.Second

	// StatsLookupTimeout bounds one lookup of such a call, so that a consumer
	// without a leader does not use up the time of the others.
	StatsLookupTimeout = 2 * time.Second

	// StatsLookupConcurrency is how many lookups of a call run at once.
	StatsLookupConcurrency = 8
)

// ConsumerInfoReader is the part of JetStream StreamConsumerStats reads.
type ConsumerInfoReader interface {
	ConsumerInfo(ctx context.Context, stream, consumer string) (*jetstream.ConsumerInfo, error)
}

var _ ConsumerInfoReader = (*eventbus.NatsJetStream)(nil)

// countHandlerError counts a failed handler call.
func (r *ConsumerRecord) countHandlerError(err error) {
	if err == nil {
		return
	}
	r.HandlerErrors.Add(1)
	if _, isPanic := panicStack(err); isPanic {
		r.HandlerPanics.Add(1)
	}
	var carrier UndecodableMessageCarrier
	if errors.As(err, &carrier) {
		r.Undecodable.Add(int64(len(carrier.UndecodableMessages())))
	}
}

// StreamConsumerStats returns a snapshot of every pull consumer in setup
// order: the consumer info, one JetStream request each, and this instance's
// counters. It returns within StatsTimeout or when ctx ends; a consumer whose
// info was not read by then has Error set.
func (lm *lifecycleManager) StreamConsumerStats(ctx context.Context) []types.StreamConsumerStats {
	records := lm.consumers()
	es, esErr := lm.statsEventStream()
	out := make([]types.StreamConsumerStats, len(records))
	forEachLookup(ctx, len(records), func(ctx context.Context, i int) {
		r := records[i]
		s := types.StreamConsumerStats{
			Kind: r.Kind, Module: r.Module, Name: r.Name, Stream: r.Stream, Consumer: r.Consumer,
			HandlerErrors: r.HandlerErrors.Load(), HandlerPanics: r.HandlerPanics.Load(),
			Undecodable: r.Undecodable.Load(), FetchFailures: r.FetchFailures.Load(),
			GivenUp: r.GivenUp.Load(), Terminated: r.Terminated.Load(), Deleted: r.Deleted.Load(), DeadLettered: r.DeadLettered.Load(),
		}
		info, err := readConsumerInfo(ctx, es, esErr, r)
		if err != nil {
			s.Error = err.Error()
			s.Gone = errors.Is(err, jetstream.ErrConsumerNotFound) || errors.Is(err, jetstream.ErrStreamNotFound)
		} else {
			s.NumPending, s.NumAckPending = info.NumPending, info.NumAckPending
			s.NumRedelivered, s.NumWaiting = info.NumRedelivered, info.NumWaiting
			s.DeliveredStreamSeq, s.AckFloorStreamSeq = info.Delivered.Stream, info.AckFloor.Stream
			s.Paused, s.PauseRemaining = info.Paused, info.PauseRemaining
			s.PinnedClientID = PinnedClient(info)
			s.Active = s.PinnedClientID != "" && s.PinnedClientID == r.lastPin()
		}
		out[i] = s
	})
	return out
}

func readConsumerInfo(ctx context.Context, es types.EventStream, esErr error, r *ConsumerRecord) (*jetstream.ConsumerInfo, error) {
	if esErr != nil {
		return nil, esErr
	}
	reader, ok := es.(ConsumerInfoReader)
	if !ok {
		return nil, fmt.Errorf("the event stream (%T) does not report consumers", es)
	}
	info, err := reader.ConsumerInfo(ctx, r.Stream, r.Consumer)
	if err == nil && info == nil {
		err = errors.New("the server returned no consumer info")
	}
	return info, err
}

// StreamHealth returns a snapshot of every stream the pull consumers read
// from, sorted by name, one JetStream request each and bounded like
// StreamConsumerStats.
func (lm *lifecycleManager) StreamHealth(ctx context.Context) []types.StreamHealth {
	var names []string
	for _, r := range lm.consumers() {
		names = append(names, r.Stream)
	}
	slices.Sort(names)
	names = slices.Compact(names)
	es, esErr := lm.statsEventStream()
	out := make([]types.StreamHealth, len(names))
	forEachLookup(ctx, len(names), func(ctx context.Context, i int) {
		err := esErr
		var stream jetstream.Stream
		if err == nil {
			stream, err = es.Stream(ctx, names[i])
		}
		switch {
		case err != nil:
			out[i] = types.StreamHealth{Name: names[i], Error: err.Error()}
		case stream == nil || stream.CachedInfo() == nil:
			out[i] = types.StreamHealth{Name: names[i], Error: "the server returned no stream info"}
		default:
			out[i] = StreamHealthFromInfo(names[i], stream.CachedInfo())
		}
	})
	return out
}

// StreamHealthFromInfo converts the server's answer.
func StreamHealthFromInfo(name string, info *jetstream.StreamInfo) types.StreamHealth {
	h := types.StreamHealth{Name: name, Msgs: info.State.Msgs, Bytes: info.State.Bytes, Consumers: info.State.Consumers}
	if lost := info.State.Lost; lost != nil {
		h.LostMsgs, h.LostBytes = len(lost.Msgs), lost.Bytes
	}
	if cluster := info.Cluster; cluster != nil {
		h.Leader, h.Moving = cluster.Leader, cluster.Desired != nil
		for _, peer := range cluster.Replicas {
			if peer != nil {
				h.Replicas = append(h.Replicas, types.StreamReplicaHealth{
					Name: peer.Name, Current: peer.Current, Offline: peer.Offline, Lag: peer.Lag, Active: peer.Active,
				})
			}
		}
	}
	addSource := func(source *jetstream.StreamSourceInfo, mirror bool) {
		if source == nil {
			return
		}
		s := types.StreamSourceHealth{Name: source.Name, Mirror: mirror, Lag: source.Lag, Active: source.Active}
		if source.Error != nil {
			s.Error = source.Error.Error()
		}
		h.Sources = append(h.Sources, s)
	}
	addSource(info.Mirror, true)
	for _, source := range info.Sources {
		addSource(source, false)
	}
	return h
}

func (lm *lifecycleManager) consumers() []*ConsumerRecord {
	lm.mu.RLock()
	defer lm.mu.RUnlock()
	return slices.Clone(lm.consumerRecords)
}

func (lm *lifecycleManager) statsEventStream() (types.EventStream, error) {
	if lm.eventBus == nil {
		return nil, errors.New("no event bus")
	}
	return lm.eventBus.EventStream()
}

// forEachLookup calls lookup for 0..n-1, StatsLookupConcurrency at a time,
// each with a context of its own within the call's StatsTimeout. Once that has
// ended the remaining lookups still run, and fail at once.
func forEachLookup(ctx context.Context, n int, lookup func(ctx context.Context, i int)) {
	ctx, cancel := context.WithTimeout(ctx, StatsTimeout)
	defer cancel()
	slots := make(chan struct{}, StatsLookupConcurrency)
	var wg sync.WaitGroup
	for i := range n {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			lookupCtx, cancelLookup := context.WithTimeout(ctx, StatsLookupTimeout)
			defer cancelLookup()
			lookup(lookupCtx, i)
		})
	}
	wg.Wait()
}

// logStreamConsumerStats writes the periodic Debug line of every pull
// consumer (see startStatsLog).
func (lm *lifecycleManager) logStreamConsumerStats(ctx context.Context) {
	for _, s := range lm.StreamConsumerStats(ctx) {
		if ctx.Err() != nil {
			return
		}
		fields := []any{
			"kind", s.Kind, "module", s.Module, "name", s.Name, "stream", s.Stream, "consumer", s.Consumer,
			"num_pending", s.NumPending, "num_ack_pending", s.NumAckPending, "num_redelivered", s.NumRedelivered,
			"num_waiting", s.NumWaiting, "gone", s.Gone, "paused", s.Paused,
			"handler_errors", s.HandlerErrors, "handler_panics", s.HandlerPanics, "undecodable", s.Undecodable,
			"fetch_failures", s.FetchFailures, "given_up", s.GivenUp, "terminated", s.Terminated, "deleted", s.Deleted, "dead_lettered", s.DeadLettered,
		}
		if s.Error != "" {
			fields = append(fields, "error", s.Error)
		}
		lm.logger.Debug("Stream consumer stats", fields...)
	}
}

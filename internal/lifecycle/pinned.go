package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/go-monolith/mono/internal/eventbus"
	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

// A consumer with DeliveryPinned has one priority group with the "pinned
// client" policy: the server delivers to one of the clients that pull for the
// group, and gives it a pin id that its following pulls carry. Each such pull
// restarts the pin's TTL when it arrives; nothing else does, neither a
// delivery nor an in-progress signal. When the TTL ends, or the pin is removed,
// the next client that pulls gets the messages.
//
// MaxAckPending equal to the batch size keeps the server from delivering a
// second full batch beside the one being handled, but a batch that was not
// filled leaves room, for this instance and for the next one. So the pin has
// to be kept while a handler runs (keepPinned), with pulls that cannot
// themselves be given a message.

const (
	// PinnedGroup is the priority group of a consumer with DeliveryPinned.
	PinnedGroup = "mono"

	// DefaultPinnedTTL is its PinnedTTL when the registration leaves it at 0.
	DefaultPinnedTTL = 30 * time.Second

	// PinnedTTLMargin is how much longer than Fetch.Timeout PinnedTTL must be:
	// a fetch waits that long before the next pull restarts the TTL.
	PinnedTTLMargin = time.Second

	// headerPinID is set by the server on the messages of a pinned consumer.
	headerPinID = "Nats-Pin-Id"

	// keepaliveMaxWait bounds how long a keepalive pull stays with the server.
	keepaliveMaxWait = time.Second

	// unpinTimeout bounds the hand-over of the consumers at Stop.
	unpinTimeout = 2 * time.Second

	// releaseGrace is how long a fetch loop still takes messages after its
	// consumer was given up.
	releaseGrace = 100 * time.Millisecond
)

// CheckPinnedDelivery returns an error wrapping ErrInvalidConfiguration when a
// registration's configuration does not allow its Delivery.
func CheckPinnedDelivery(services []*types.ServiceEntry, events []types.EventStreamConsumerEntry) error {
	for _, entry := range services {
		if entry != nil && entry.StreamConsumerConfig != nil {
			if err := CheckDelivery(*entry.StreamConsumerConfig); err != nil {
				return fmt.Errorf("%w: %s: %w", monoerrors.ErrInvalidConfiguration, StreamConsumerServiceOwner(entry), err)
			}
		}
	}
	for i := range events {
		if err := CheckDelivery(events[i].Config); err != nil {
			return fmt.Errorf("%w: %s: %w", monoerrors.ErrInvalidConfiguration, eventStreamOwner(events[i]), err)
		}
	}
	return nil
}

// CheckDelivery returns what is wrong with the delivery settings of cfg.
func CheckDelivery(cfg types.StreamConsumerConfig) error {
	consumer := cfg.Consumer
	if consumer.PinnedGroup != "" {
		return errors.New("Consumer.PinnedGroup is managed by the framework: set Delivery to DeliveryPinned instead")
	}
	switch cfg.Delivery {
	case types.DeliveryShared:
		if consumer.PinnedTTL != 0 {
			return errors.New("Consumer.PinnedTTL needs Delivery: DeliveryPinned")
		}
		return nil
	case types.DeliveryPinned:
	default:
		return fmt.Errorf("unknown Delivery %d", int(cfg.Delivery))
	}
	switch {
	case consumer.AckPolicy != types.AckExplicitPolicy:
		return errors.New("DeliveryPinned needs the explicit AckPolicy")
	case consumer.MaxAckPending != 0 && consumer.MaxAckPending != cfg.Fetch.BatchSize:
		return fmt.Errorf("DeliveryPinned sets Consumer.MaxAckPending to Fetch.BatchSize (%d), so that one batch is delivered at a time; "+
			"it is configured as %d: leave it at 0", cfg.Fetch.BatchSize, consumer.MaxAckPending)
	case consumer.MaxRequestBatch != 0:
		// The keepalive pull has a size limit instead of a small batch.
		return errors.New("DeliveryPinned cannot be combined with Consumer.MaxRequestBatch; Fetch.BatchSize limits the batch")
	case consumer.PinnedTTL != 0 && consumer.PinnedTTL < cfg.Fetch.Timeout+PinnedTTLMargin:
		return fmt.Errorf("Consumer.PinnedTTL (%v) must be at least %v longer than Fetch.Timeout (%v), "+
			"or another instance would take over from one that waits for messages", consumer.PinnedTTL, PinnedTTLMargin, cfg.Fetch.Timeout)
	}
	return nil
}

// PinConsumer returns consumer as the server gets it for the registration's
// Delivery.
func PinConsumer(consumer types.ConsumerConfig, cfg types.StreamConsumerConfig) types.ConsumerConfig {
	if cfg.Delivery != types.DeliveryPinned {
		return consumer
	}
	consumer.PinnedGroup = PinnedGroup
	consumer.MaxAckPending = cfg.Fetch.BatchSize
	if consumer.PinnedTTL == 0 {
		consumer.PinnedTTL = max(DefaultPinnedTTL, 2*cfg.Fetch.Timeout)
	}
	return consumer
}

// fetchOptions returns the options of a fetch from the record's consumer.
func fetchOptions(record *ConsumerRecord, wait time.Duration) []jetstream.FetchOpt {
	opts := []jetstream.FetchOpt{jetstream.FetchMaxWait(wait)}
	if record.PinnedTTL > 0 {
		opts = append(opts, jetstream.FetchPriorityGroup(PinnedGroup))
	}
	return opts
}

// collect appends the messages of a fetch to batch until the fetch ends.
//
// For a pinned consumer it also ends once the instance has given the consumer
// up: a fetch can wait long for its batch to fill, and what it holds by then
// has to be returned while there is a connection (see returnLateBatch). What
// the server sent before it heard of that is still on its way, for which
// releaseGrace is allowed.
func (r *ConsumerRecord) collect(msgs <-chan jetstream.Msg, batch []*types.Msg) []*types.Msg {
	if r.PinnedTTL <= 0 {
		for msg := range msgs {
			batch = append(batch, eventbus.WrapJetStreamMsg(msg))
		}
		return batch
	}
	released := r.released
	var grace <-chan time.Time
	for {
		select {
		case msg, ok := <-msgs:
			if !ok {
				return batch
			}
			r.pin.Store(msg.Headers().Get(headerPinID))
			batch = append(batch, eventbus.WrapJetStreamMsg(msg))
		case <-released:
			released, grace = nil, time.After(releaseGrace)
		case <-grace:
			return batch
		}
	}
}

// loopEnded marks the end of the record's fetch loop.
func (r *ConsumerRecord) loopEnded() {
	if r.ended != nil {
		r.end.Do(func() { close(r.ended) })
	}
}

// returnLateBatch gives a batch that was fetched after shutdown began back to
// the server, when the consumer is pinned. As many messages as MaxAckPending
// allows may be in it, and the server would deliver nothing to the next
// instance until AckWait ends. A shared consumer goes on without them.
func (lm *lifecycleManager) returnLateBatch(record *ConsumerRecord, batch []*types.Msg) {
	if record.PinnedTTL <= 0 {
		return
	}
	for _, msg := range batch {
		if err := msg.Nak(); err != nil {
			lm.logger.Warn("Cannot return a message fetched during shutdown: the next instance waits for its AckWait", record.fields("error", err)...)
			return
		}
	}
}

// lastPin returns that id, or "" when nothing was delivered to this instance.
func (r *ConsumerRecord) lastPin() string {
	if pin, ok := r.pin.Load().(string); ok {
		return pin
	}
	return ""
}

// PinnedClient returns the pin id of the active client of a consumer, or ""
// when it has none.
func PinnedClient(info *jetstream.ConsumerInfo) string {
	for _, group := range info.PriorityGroups {
		if group.Group == PinnedGroup {
			return group.PinnedClientID
		}
	}
	return ""
}

// keepPinned keeps this instance the active one while its handler runs, and
// returns the function that ends that. It pulls at once, because the TTL runs
// since the fetch was sent and not since it was answered, and then three times
// per TTL.
//
// The pulls allow one byte, which no message fits in: the server restarts the
// TTL when a pull arrives and never answers it with a message, which would
// otherwise be delivered behind the handler's back whenever the batch being
// handled left room below MaxAckPending.
func (lm *lifecycleManager) keepPinned(consumer jetstream.Consumer, record *ConsumerRecord, fetchTimeout time.Duration) (stop func()) {
	if record.PinnedTTL <= 0 {
		return func() {}
	}
	record.handling.Store(true)
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(record.PinnedTTL / 3)
		defer ticker.Stop()
		for {
			if err := keepalivePull(consumer, fetchOptions(record, min(fetchTimeout, keepaliveMaxWait))); errors.Is(err, jetstream.ErrPinIDMismatch) {
				lm.logger.Warn("Another instance took a pinned consumer over while this one is handling a batch: both may handle messages now",
					record.fields("pinned_ttl", record.PinnedTTL.String())...)
				return
			}
			select {
			case <-done:
				return
			case <-ticker.C:
			}
		}
	}()
	return func() {
		close(done)
		record.handling.Store(false)
	}
}

// keepalivePull sends one pull that cannot be given a message and returns the
// server's answer to it.
func keepalivePull(consumer jetstream.Consumer, opts []jetstream.FetchOpt) error {
	batch, err := consumer.FetchBytes(1, opts...)
	if err != nil {
		return err
	}
	for range batch.Messages() {
		// None fits; the channel is read until the pull has ended.
	}
	return batch.Error()
}

// unpinConsumers gives up the pinned consumers at Stop, once the drain is over,
// so that another instance takes over at once. It is best effort: without it
// the server waits for the TTL. A consumer whose handler is still running is
// left alone, because the next instance would handle messages beside it.
//
// It has a short budget of its own: the drain's may be used up by a handler of
// another consumer. The consumers are given up at the same time.
func (lm *lifecycleManager) unpinConsumers(ctx context.Context) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), unpinTimeout)
	defer cancel()
	var wg sync.WaitGroup
	for _, record := range lm.consumers() {
		if record.PinnedTTL <= 0 {
			continue
		}
		if record.handling.Load() {
			lm.logger.Warn("Pinned consumer not handed over: its handler is still running; another instance takes over after its TTL",
				record.fields("pinned_ttl", record.PinnedTTL.String())...)
			continue
		}
		wg.Go(func() {
			if err := lm.unpin(ctx, record); err != nil {
				lm.logger.Warn("Cannot hand a pinned consumer over: another instance takes over after its TTL",
					record.fields("pinned_ttl", record.PinnedTTL.String(), "error", err)...)
			}
			// The fetch loop now returns what it was still sent.
			record.release.Do(func() { close(record.released) })
			select {
			case <-record.ended:
			case <-ctx.Done():
			}
		})
	}
	wg.Wait()
}

// unpin removes the pin when it is this instance's.
func (lm *lifecycleManager) unpin(ctx context.Context, record *ConsumerRecord) error {
	es, err := lm.statsEventStream()
	info, err := readConsumerInfo(ctx, es, err, record)
	if err != nil {
		return err
	}
	if pin := PinnedClient(info); pin == "" || pin != record.lastPin() {
		return nil // no instance is active, or another one
	}
	stream, err := es.Stream(ctx, record.Stream)
	if err != nil {
		return err
	}
	if err := stream.UnpinConsumer(ctx, record.Consumer, PinnedGroup); err != nil {
		return fmt.Errorf("failed to unpin consumer %s on stream %s: %w", record.Consumer, record.Stream, err)
	}
	lm.logger.Debug("Pinned consumer handed over", record.fields()...)
	return nil
}

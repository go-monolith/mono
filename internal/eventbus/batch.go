package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nuid"

	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

// batchTimeout bounds a batch published with a context without a deadline. The
// server gives up a batch it hears nothing of for as long.
const batchTimeout = 10 * time.Second

// batchErrors maps the JetStream API error codes of a rejected batch.
var batchErrors = map[jetstream.ErrorCode]error{
	10174: monoerrors.ErrBatchNotEnabled,
	10176: monoerrors.ErrBatchIncomplete,
	10199: monoerrors.ErrBatchTooLarge,
	10201: monoerrors.ErrBatchDuplicate,
	// Too many batches in progress. Only the first message of a batch is told
	// so; a batch of several then misses it and is incomplete.
	10210: monoerrors.ErrBatchIncomplete,
}

// batchPubAck is the server's acknowledgement of a batch.
type batchPubAck struct {
	StreamName string              `json:"stream"`
	Seq        uint64              `json:"seq"`
	DomainName string              `json:"domain"`
	BatchCount int                 `json:"count"`
	Error      *jetstream.APIError `json:"error"`
}

func (a *batchPubAck) Stream() string   { return a.StreamName }
func (a *batchPubAck) Sequence() uint64 { return a.Seq }
func (a *batchPubAck) Duplicate() bool  { return false }
func (a *batchPubAck) Domain() string   { return a.DomainName }
func (a *batchPubAck) Count() int       { return a.BatchCount }

var (
	_ types.BatchPublisher = (*natsEventBus)(nil)
	_ types.BatchPublisher = (*scopedEventBus)(nil)
)

// PublishBatch implements types.BatchPublisher.
//
// nats.go has no call for it: every message carries the batch ID and its
// position, and the last one asks the server to commit. Only that one is
// acknowledged; an earlier message that was rejected or lost makes the commit
// fail. What can be checked is checked before the first message is sent, so
// that a mistake does not leave the server waiting for the rest.
func (eb *natsEventBus) PublishBatch(ctx context.Context, msgs []*types.Msg) (types.BatchPubAck, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, batchTimeout)
		defer cancel()
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("context error before publish: %w", err)
	}
	batch, err := BatchMessages(msgs, nuid.Next(), eb.conn.MaxPayload())
	if err != nil {
		return nil, err
	}
	if err := eb.checkOneStream(ctx, batch); err != nil {
		return nil, err
	}

	last := len(batch) - 1
	for i, msg := range batch[:last] {
		if err := eb.conn.PublishMsg(msg); err != nil {
			return nil, fmt.Errorf("failed to publish message %d of %d of a batch (nothing is stored): %w", i+1, len(batch), err)
		}
	}
	reply, err := eb.conn.RequestMsgWithContext(ctx, batch[last])
	if errors.Is(err, nats.ErrNoResponders) {
		return nil, monoerrors.WrapEventStreamNotAvailable(batch[last].Subject, "publish batch", err)
	}
	if err != nil {
		return nil, fmt.Errorf("no acknowledgement of a batch of %d messages, which may be stored or not: %w", len(batch), err)
	}
	var ack batchPubAck
	if err := json.Unmarshal(reply.Data, &ack); err != nil {
		return nil, fmt.Errorf("unreadable acknowledgement of a batch, which may be stored or not: %w", err)
	}
	if ack.Error != nil {
		if mapped, ok := batchErrors[ack.Error.ErrorCode]; ok {
			return nil, fmt.Errorf("batch of %d messages rejected by stream %s, nothing is stored: %w: %w", len(batch), ack.StreamName, mapped, ack.Error)
		}
		return nil, fmt.Errorf("batch of %d messages rejected by stream %s, nothing is stored: %w", len(batch), ack.StreamName, ack.Error)
	}
	if ack.BatchCount != len(batch) {
		return nil, fmt.Errorf("stream %s acknowledged %d of %d messages of a batch", ack.StreamName, ack.BatchCount, len(batch))
	}
	return &ack, nil
}

// BatchMessages returns the messages as they are sent for the batch id. The
// messages given are not modified.
func BatchMessages(msgs []*types.Msg, id string, maxPayload int64) ([]*nats.Msg, error) {
	if len(msgs) == 0 {
		return nil, fmt.Errorf("%w: a batch needs at least one message", monoerrors.ErrInvalidConfiguration)
	}
	if len(msgs) > types.MaxBatchMessages {
		return nil, fmt.Errorf("%w: %d messages, at most %d", monoerrors.ErrBatchTooLarge, len(msgs), types.MaxBatchMessages)
	}
	ids := make(map[string]int, len(msgs))
	batch := make([]*nats.Msg, len(msgs))
	for i, msg := range msgs {
		if msg == nil || msg.Subject == "" {
			return nil, fmt.Errorf("%w: message %d of the batch has no subject", monoerrors.ErrInvalidConfiguration, i+1)
		}
		header := make(nats.Header, len(msg.Header)+3)
		for key, values := range msg.Header {
			if strings.HasPrefix(strings.ToLower(key), "nats-batch-") {
				return nil, fmt.Errorf("%w: message %d of the batch sets header %s, which the framework manages", monoerrors.ErrInvalidConfiguration, i+1, key)
			}
			header[key] = slices.Clone(values)
		}
		if msgID := header.Get(jetstream.MsgIDHeader); msgID != "" {
			if first, seen := ids[msgID]; seen {
				return nil, fmt.Errorf("%w: messages %d and %d of the batch have the same message ID %q", monoerrors.ErrInvalidConfiguration, first, i+1, msgID)
			}
			ids[msgID] = i + 1
		}
		header.Set(types.HeaderNatsBatchID, id)
		header.Set(types.HeaderNatsBatchSequence, strconv.Itoa(i+1))
		if i == len(msgs)-1 {
			header.Set(types.HeaderNatsBatchCommit, "1")
		}
		batch[i] = &nats.Msg{Subject: msg.Subject, Data: msg.Data, Header: header}
		if size := payloadSize(batch[i]); maxPayload > 0 && size > maxPayload {
			return nil, fmt.Errorf("message %d of the batch has %d bytes with its headers, at most %d: %w", i+1, size, maxPayload, nats.ErrMaxPayload)
		}
	}
	return batch, nil
}

// payloadSize returns what counts towards the server's maximum payload: the
// data and the encoded headers.
func payloadSize(msg *nats.Msg) int64 {
	size := len("NATS/1.0\r\n") + len("\r\n") + len(msg.Data)
	for key, values := range msg.Header {
		for _, value := range values {
			size += len(key) + len(": ") + len(value) + len("\r\n")
		}
	}
	return int64(size)
}

// checkOneStream returns an error when the subjects of the batch belong to
// different streams, or one of them to none. The server would answer the
// messages it finds in one stream with "batch is incomplete". A batch on a
// single subject needs no lookup.
func (eb *natsEventBus) checkOneStream(ctx context.Context, batch []*nats.Msg) error {
	var subjects []string
	for _, msg := range batch {
		if !slices.Contains(subjects, msg.Subject) {
			subjects = append(subjects, msg.Subject)
		}
	}
	if len(subjects) == 1 {
		return nil
	}
	es, err := eb.EventStream()
	if err != nil {
		return err
	}
	store, ok := es.(*NatsJetStream)
	if !ok {
		return nil
	}
	first := ""
	for _, subject := range subjects {
		names, err := store.StreamNamesBySubject(ctx, subject)
		if err != nil {
			return err
		}
		if len(names) == 0 {
			return monoerrors.WrapEventStreamNotAvailable(subject, "publish batch", jetstream.ErrNoStreamResponse)
		}
		if first == "" {
			first = names[0]
		} else if names[0] != first {
			return fmt.Errorf("%w: subject %s belongs to stream %s and subject %s to stream %s", monoerrors.ErrBatchAcrossStreams,
				subjects[0], first, subject, names[0])
		}
	}
	return nil
}

// PublishBatch checks the subject of every message as PublishMsg does, before
// anything is sent, and passes the batch on.
func (s *scopedEventBus) PublishBatch(ctx context.Context, msgs []*types.Msg) (types.BatchPubAck, error) {
	publisher, ok := s.inner.(types.BatchPublisher)
	if !ok {
		return nil, fmt.Errorf("event bus %T cannot publish a batch: %w", s.inner, monoerrors.ErrJetStreamNotEnabled)
	}
	for _, msg := range msgs {
		if msg == nil {
			continue // rejected by the inner bus
		}
		if err := s.checkSend(msg.Subject); err != nil {
			return nil, err
		}
	}
	return publisher.PublishBatch(ctx, msgs)
}

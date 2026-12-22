package helper

import (
	"context"
	stderrors "errors"
	"fmt"

	"github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

// ErrDelayInBatch is returned for a batch item with WithDelay or WithDeliverAt.
var ErrDelayInBatch = stderrors.New("a message of a batch cannot be delayed")

// BatchItem is one message of PublishBatch: BatchEvent, BatchService or
// BatchMsg.
type BatchItem func() (*types.Msg, error)

// BatchEvent adds an event. WithMsgID is the only option that applies; without
// one, a batch that is retried after an unknown outcome can be stored twice.
func BatchEvent[T any](def types.EventDefinition[T], event T, opts ...PublishOption) BatchItem {
	return func() (*types.Msg, error) {
		data, err := def.Marshal(event)
		if err != nil {
			return nil, fmt.Errorf("event %s: %w", def.Name, err)
		}
		return batchMessage(def.Subject, data, opts)
	}
}

// BatchService adds a message for a stream consumer service, on the subject
// services.<module>.<service>. A service registered with other
// Stream.Subjects needs BatchMsg. The message does not pass through the
// outgoing-message middleware.
func BatchService[T any](def StreamConsumerDefinition[T], payload T, opts ...PublishOption) BatchItem {
	return func() (*types.Msg, error) {
		if err := def.check(); err != nil {
			return nil, err
		}
		data, err := def.marshal(payload)
		if err != nil {
			return nil, fmt.Errorf("contract %s: failed to marshal message: %w", def.BaseServiceDefinition, err)
		}
		return batchMessage(def.Subject(), data, opts)
	}
}

// BatchMsg adds a message as it is.
func BatchMsg(msg *types.Msg) BatchItem {
	return func() (*types.Msg, error) { return msg, nil }
}

func batchMessage(subject string, data []byte, opts []PublishOption) (*types.Msg, error) {
	options, err := buildPublishOptions(opts)
	if err != nil {
		return nil, err
	}
	if options.delayed {
		return nil, ErrDelayInBatch
	}
	msg := options.message(data)
	if msg == nil {
		msg = &types.Msg{Data: data}
	}
	msg.Subject = subject
	return msg, nil
}

// PublishBatch stores several messages in one JetStream stream, all of them or
// none: when it fails, no consumer sees part of the batch.
//
// All messages must belong to the same stream, registered with
// StreamConfig.AllowAtomicPublish: give the events and services that belong
// together the same Stream.Name. At most types.MaxBatchMessages (1000) messages
// fit in a batch.
//
// The errors to tell apart, in package errors:
//
//   - ErrBatchDuplicate: a message ID of the batch is stored already. When the
//     same batch was published before, it was stored then, so a retry is done.
//   - ErrBatchAcrossStreams, ErrBatchTooLarge, ErrBatchNotEnabled: the batch or
//     the stream has to change.
//   - ErrBatchIncomplete: the server missed a message; publish it again.
//
// When ctx ends or the connection is lost, the batch may be stored or not.
// Publish it again with the same WithMsgID on every message.
//
// It is not an outbox: a database transaction of the application can still
// fail after the batch was stored, or the other way round.
//
// Example:
//
//	_, err := helper.PublishBatch(ctx, m.eventBus,
//	    helper.BatchEvent(contract.OrderCreatedV1, created, helper.WithMsgID("created-"+id)),
//	    helper.BatchEvent(contract.PaymentRequestedV1, payment, helper.WithMsgID("payment-"+id)),
//	)
//	if err != nil && !errors.Is(err, monoerrors.ErrBatchDuplicate) {
//	    return err
//	}
func PublishBatch(ctx context.Context, eventBus types.EventBus, items ...BatchItem) (types.BatchPubAck, error) {
	publisher, ok := eventBus.(types.BatchPublisher)
	if !ok {
		return nil, fmt.Errorf("event bus %T cannot publish a batch: %w", eventBus, errors.ErrJetStreamNotEnabled)
	}
	msgs := make([]*types.Msg, 0, len(items))
	for i, item := range items {
		if item == nil {
			return nil, fmt.Errorf("%w: item %d of the batch is nil", errors.ErrInvalidConfiguration, i+1)
		}
		msg, err := item()
		if err != nil {
			return nil, fmt.Errorf("item %d of the batch: %w", i+1, err)
		}
		msgs = append(msgs, msg)
	}
	return publisher.PublishBatch(ctx, msgs)
}

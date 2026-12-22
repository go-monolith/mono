package helper

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	stderrors "errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

// ErrZeroDeliverAt is returned by a publish given WithDeliverAt with the zero
// time.
var ErrZeroDeliverAt = stderrors.New("delivery time cannot be the zero time")

// WithDelay has the message delivered to the service after d instead of at
// once. The server keeps it until then, so it survives a restart of the
// application, and with several instances one of them gets it. A message that
// falls due while no server is running is delivered when one starts. A d of
// zero or less delivers it at once.
//
// The service must be registered with StreamConsumerConfig.DelayedPublish;
// the publish fails with errors.ErrDelayedPublishNotEnabled otherwise.
//
// The acknowledgement returned is a DelayedPubAck, whose DelayedID cancels the
// message (StreamConsumerDefinition.CancelDelayed). The time is computed from
// this instance's clock and compared with the server's.
//
// With WithMsgID a retried publish schedules the message once while it waits,
// and within the stream's duplicate window: there it is acknowledged as a
// duplicate, and after it the retry replaces the message still waiting. A retry
// after both the delivery and the window schedules it again.
//
// The server removes the message ID when it delivers the message, so the
// handler does not see it; types.DelayedID identifies the message instead.
//
// It is not meant for retrying a message the handler has received: use
// Msg.NakWithDelay or ConsumerConfig.BackOff for that.
//
// Example:
//
//	ack, err := contract.SendReminder.Publish(ctx, services, payload, helper.WithDelay(15*time.Minute))
func WithDelay(d time.Duration) PublishOption {
	return func(o *publishOptions) {
		o.deliverAt = time.Now().Add(d)
		o.delayed = true
	}
}

// WithDeliverAt has the message delivered to the service at t instead of at
// once; see WithDelay, which it replaces when both are given (the last one
// counts). A t in the past delivers it at once. The zero time makes the
// publish fail with ErrZeroDeliverAt.
func WithDeliverAt(t time.Time) PublishOption {
	return func(o *publishOptions) {
		o.deliverAt = t
		o.delayed = true
	}
}

// DelayedPubAck is the acknowledgement of a publish with WithDelay or
// WithDeliverAt. Stream and Sequence are those of the schedule the server
// stored, not of the message that is delivered later.
type DelayedPubAck interface {
	types.MsgPubAck

	// DelayedID identifies the message for CancelDelayed.
	DelayedID() string
}

type delayedPubAck struct {
	types.MsgPubAck
	id string
}

func (a delayedPubAck) DelayedID() string { return a.id }

// DelayedID returns the id of a publish with WithDelay or WithDeliverAt from
// its acknowledgement, or "" when the message was published without a delay.
func DelayedID(ack types.MsgPubAck) string {
	if delayed, ok := ack.(DelayedPubAck); ok {
		return delayed.DelayedID()
	}
	return ""
}

// DelayedIDForMsgID returns the id that a delayed publish with WithMsgID(msgID)
// gets, to cancel it without having kept the acknowledgement.
func DelayedIDForMsgID(msgID string) string {
	sum := sha256.Sum256([]byte(msgID))
	return "msgid-" + hex.EncodeToString(sum[:16])
}

// publishDelayed publishes data as the options say.
func (o publishOptions) publishDelayed(ctx context.Context, client types.StreamConsumerServiceClient, data []byte) (types.MsgPubAck, error) {
	publisher, ok := client.(types.DelayedPublisher)
	if !ok {
		return nil, fmt.Errorf("the client (%T) cannot publish with a delay: %w", client, errors.ErrDelayedPublishNotEnabled)
	}
	msg, id := o.message(data), DelayedIDForMsgID(o.msgID)
	if msg == nil {
		msg, id = &types.Msg{Data: data}, uuid.NewString()
	}
	ack, err := publisher.PublishDelayed(ctx, msg, o.deliverAt, id)
	if err != nil {
		return nil, err
	}
	return delayedPubAck{MsgPubAck: ack, id: id}, nil
}

// CancelDelayedStreamConsumerService removes a message published with
// WithDelay or WithDeliverAt that is not due yet. id is that of its
// acknowledgement (DelayedID), or DelayedIDForMsgID.
//
// It returns an error wrapping errors.ErrDelayedMessageNotFound when nothing
// is waiting under id: the message was delivered, cancelled or never
// published. One that falls due during the call may still be delivered.
// Publishing again with the message ID of a cancelled message is acknowledged
// as a duplicate, and schedules nothing, until the stream's duplicate window
// has passed.
func CancelDelayedStreamConsumerService(ctx context.Context, container types.ServiceLookup, serviceName, id string) error {
	client, err := container.GetStreamConsumerService(serviceName)
	if err != nil {
		return fmt.Errorf("failed to get service '%s': %w", serviceName, err)
	}
	publisher, ok := client.(types.DelayedPublisher)
	if !ok {
		return fmt.Errorf("service '%s': the client (%T) cannot cancel: %w", serviceName, client, errors.ErrDelayedPublishNotEnabled)
	}
	return publisher.CancelDelayed(ctx, id)
}

// CancelDelayed removes a message published through this contract with
// WithDelay or WithDeliverAt that is not due yet; see
// CancelDelayedStreamConsumerService. Errors are wrapped with the contract
// identity.
//
// Example:
//
//	ack, err := contract.PaymentTimeout.Publish(ctx, services, order, helper.WithDelay(time.Hour))
//	...
//	err = contract.PaymentTimeout.CancelDelayed(ctx, services, helper.DelayedID(ack))
//	if errors.Is(err, monoerrors.ErrDelayedMessageNotFound) {
//	    // too late: the timeout has been delivered
//	}
func (d StreamConsumerDefinition[T]) CancelDelayed(ctx context.Context, container types.ServiceLookup, id string) error {
	if err := d.check(); err != nil {
		return err
	}
	if container == nil {
		return fmt.Errorf("contract %s: container cannot be nil", d.BaseServiceDefinition)
	}
	if err := CancelDelayedStreamConsumerService(ctx, container, d.Name, id); err != nil {
		return fmt.Errorf("contract %s: %w", d.BaseServiceDefinition, err)
	}
	return nil
}

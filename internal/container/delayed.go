package container

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/go-monolith/mono/internal/eventbus"
	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

// schedulesDisabled is the JetStream error code for a schedule published to a
// stream without AllowMsgSchedules.
const schedulesDisabled = 10188

func (c *streamConsumerClient) checkDelayed(id string) error {
	if !c.delayed {
		return fmt.Errorf("service %s.%s: %w", c.moduleName, c.serviceName, monoerrors.ErrDelayedPublishNotEnabled)
	}
	// The id becomes a subject token: a wildcard would address every delayed
	// message of the service.
	valid := func(r rune) bool {
		return r == '-' || r == '_' || r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z'
	}
	if id == "" || strings.ContainsFunc(id, func(r rune) bool { return !valid(r) }) {
		return fmt.Errorf("%w: delayed message id %q must be letters, digits, \"-\" and \"_\"", monoerrors.ErrInvalidConfiguration, id)
	}
	return nil
}

// PublishDelayed implements types.DelayedPublisher.
func (c *streamConsumerClient) PublishDelayed(ctx context.Context, msg *types.Msg, at time.Time, id string) (types.MsgPubAck, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("context error before publish: %w", err)
	}
	if err := c.checkDelayed(id); err != nil {
		return nil, err
	}
	target := msg.Subject
	if target == "" {
		target = c.subject
	}
	// Middleware sees the message as the handler will get it.
	outgoing := c.runMiddleware(ctx, &types.Msg{Subject: target, Data: msg.Data, Header: cloneHeader(msg.Header)})
	header := cloneHeader(outgoing.Header)
	header.Set(types.HeaderNatsSchedule, "@at "+at.UTC().Format(time.RFC3339Nano))
	header.Set(types.HeaderNatsScheduleTarget, outgoing.Subject)
	ack, err := c.eventPublisher.PublishMsg(ctx, &types.Msg{
		Subject: types.DelayedSubject(c.moduleName, c.serviceName, id),
		Data:    outgoing.Data,
		Header:  header,
	})
	var apiErr *jetstream.APIError
	if errors.As(err, &apiErr) && apiErr.ErrorCode == schedulesDisabled {
		return nil, fmt.Errorf("service %s.%s: stream %s does not allow message schedules: %w: %w",
			c.moduleName, c.serviceName, c.stream, monoerrors.ErrDelayedPublishNotEnabled, err)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to publish delayed message: %w", err)
	}
	return ack, nil
}

// CancelDelayed implements types.DelayedPublisher.
func (c *streamConsumerClient) CancelDelayed(ctx context.Context, id string) error {
	if err := c.checkDelayed(id); err != nil {
		return err
	}
	stream, err := c.eventPublisher.Stream(ctx, c.stream)
	if err != nil {
		return fmt.Errorf("failed to look up stream %s: %w", c.stream, err)
	}
	subject := types.DelayedSubject(c.moduleName, c.serviceName, id)
	if _, err := stream.GetLastMsgForSubject(ctx, subject); err != nil {
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			return fmt.Errorf("delayed message %q of service %s.%s: %w", id, c.moduleName, c.serviceName, monoerrors.ErrDelayedMessageNotFound)
		}
		return fmt.Errorf("failed to look up delayed message %q: %w", id, err)
	}
	if err := stream.Purge(ctx, jetstream.WithPurgeSubject(subject)); err != nil {
		return fmt.Errorf("failed to cancel delayed message %q: %w", id, err)
	}
	return nil
}

// PublishDelayed checks a subject that is not the service's own, like
// PublishMsg, and passes the message on.
func (c *scopedStreamClient) PublishDelayed(ctx context.Context, msg *types.Msg, at time.Time, id string) (types.MsgPubAck, error) {
	publisher, ok := c.StreamConsumerServiceClient.(types.DelayedPublisher)
	if !ok {
		return nil, fmt.Errorf("service %s.%s: %w", c.view.dependency, c.service, monoerrors.ErrDelayedPublishNotEnabled)
	}
	if msg != nil && msg.Subject != "" && !c.ownSubject(msg.Subject) {
		if err := eventbus.CheckSend(c.view.rec, msg.Subject); err != nil {
			return nil, err
		}
	}
	return publisher.PublishDelayed(ctx, msg, at, id)
}

// CancelDelayed passes the cancellation on.
func (c *scopedStreamClient) CancelDelayed(ctx context.Context, id string) error {
	publisher, ok := c.StreamConsumerServiceClient.(types.DelayedPublisher)
	if !ok {
		return fmt.Errorf("service %s.%s: %w", c.view.dependency, c.service, monoerrors.ErrDelayedPublishNotEnabled)
	}
	return publisher.CancelDelayed(ctx, id)
}

var (
	_ types.DelayedPublisher = (*streamConsumerClient)(nil)
	_ types.DelayedPublisher = (*scopedStreamClient)(nil)
)

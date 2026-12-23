// Package eventbus provides NATS-backed event bus implementation for publish-subscribe
// messaging patterns with support for JetStream persistence.
package eventbus

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
	"github.com/nats-io/nats.go"
)

// natsEventBus implements types.EventBus using NATS.
type natsEventBus struct {
	mu         sync.Mutex // guards js
	conn       *nats.Conn
	logger     types.Logger
	runtimeCtx atomic.Pointer[context.Context] // read for every message; nil until set
	js         *NatsJetStream                  // cached JetStream instance
}

// Compile-time interface check ensuring natsEventBus implements EventBusWithConn.
// If this fails to compile, the implementation is missing the Conn() method.
var _ types.EventBusWithConn[*nats.Conn] = (*natsEventBus)(nil)

// NewEventBus creates a new NATS-backed event bus.
func NewEventBus(conn *nats.Conn, logger types.Logger) (types.EventBus, error) {
	if conn == nil {
		return nil, fmt.Errorf("NATS connection cannot be nil")
	}
	if logger == nil {
		return nil, fmt.Errorf("logger cannot be nil")
	}

	return &natsEventBus{
		conn:   conn,
		logger: logger,
	}, nil
}

// Publish publishes data to a subject (fire-and-forget).
func (eb *natsEventBus) Publish(subject string, data []byte) error {
	if err := eb.conn.Publish(subject, data); err != nil {
		return fmt.Errorf("failed to publish to subject %q: %w", subject, err)
	}
	return nil
}

// PublishMsg publishes a complete message with headers.
func (eb *natsEventBus) PublishMsg(msg *types.Msg) error {
	natsMsg := &nats.Msg{
		Subject: msg.Subject,
		Reply:   msg.Reply,
		Data:    msg.Data,
		Header:  nats.Header(msg.Header),
	}

	if err := eb.conn.PublishMsg(natsMsg); err != nil {
		return fmt.Errorf("failed to publish message to subject %q: %w", msg.Subject, err)
	}
	return nil
}

// Request sends a request and waits for a single reply.
func (eb *natsEventBus) Request(subject string, data []byte, timeout time.Duration) (*types.Msg, error) {
	natsMsg, err := eb.conn.Request(subject, data, timeout)
	if err != nil {
		// Handle no responders error specifically
		if errors.Is(err, nats.ErrNoResponders) {
			if moduleName, serviceName, ok := parseServiceSubject(subject); ok {
				return nil, monoerrors.WrapServiceUnavailable(serviceName, moduleName, types.ServiceTypeRequestReply, err)
			}
			// Fallback if subject doesn't match expected format
			return nil, fmt.Errorf("%w: request to subject %q failed: %w", monoerrors.ErrServiceUnavailable, subject, err)
		}
		return nil, fmt.Errorf("request to subject %q failed: %w", subject, err)
	}

	return &types.Msg{
		Subject: natsMsg.Subject,
		Reply:   natsMsg.Reply,
		Data:    natsMsg.Data,
		Header:  types.Header(natsMsg.Header),
	}, nil
}

// RequestWithContext sends a request and waits for a single reply with context support.
// The context controls cancellation and deadline.
func (eb *natsEventBus) RequestWithContext(ctx context.Context, subject string, data []byte) (*types.Msg, error) {
	natsMsg, err := eb.conn.RequestWithContext(ctx, subject, data)
	if err != nil {
		// Handle no responders error specifically
		if errors.Is(err, nats.ErrNoResponders) {
			if moduleName, serviceName, ok := parseServiceSubject(subject); ok {
				return nil, monoerrors.WrapServiceUnavailable(serviceName, moduleName, types.ServiceTypeRequestReply, err)
			}
			// Fallback if subject doesn't match expected format
			return nil, fmt.Errorf("%w: request to subject %q failed: %w", monoerrors.ErrServiceUnavailable, subject, err)
		}
		// Return context errors as-is for proper error handling upstream
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		return nil, fmt.Errorf("request to subject %q failed: %w", subject, err)
	}

	return &types.Msg{
		Subject: natsMsg.Subject,
		Reply:   natsMsg.Reply,
		Data:    natsMsg.Data,
		Header:  types.Header(natsMsg.Header),
	}, nil
}

// RequestMsgWithContext sends a complete message with headers and waits for a single reply.
func (eb *natsEventBus) RequestMsgWithContext(ctx context.Context, msg *types.Msg) (*types.Msg, error) {
	// Convert types.Msg to nats.Msg
	natsMsg := &nats.Msg{
		Subject: msg.Subject,
		Data:    msg.Data,
		Header:  nats.Header(msg.Header),
	}
	// Note: msg.Reply is ignored - NATS generates the reply inbox automatically

	// Send request and wait for response
	response, err := eb.conn.RequestMsgWithContext(ctx, natsMsg)
	if err != nil {
		// Handle no responders error specifically
		if errors.Is(err, nats.ErrNoResponders) {
			if moduleName, serviceName, ok := parseServiceSubject(msg.Subject); ok {
				return nil, monoerrors.WrapServiceUnavailable(serviceName, moduleName, types.ServiceTypeRequestReply, err)
			}
			// Fallback if subject doesn't match expected format
			return nil, fmt.Errorf("%w: request to subject %q failed: %w", monoerrors.ErrServiceUnavailable, msg.Subject, err)
		}
		// Return context errors as-is for proper error handling upstream
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		return nil, fmt.Errorf("request to subject %q failed: %w", msg.Subject, err)
	}

	return &types.Msg{
		Subject: response.Subject,
		Reply:   response.Reply,
		Data:    response.Data,
		Header:  types.Header(response.Header),
	}, nil
}

// parseServiceSubject extracts module and service names from subject.
// Subject format: "services.<module>.<service>"
// Returns ok=false if subject doesn't match the exact 3-part format.
func parseServiceSubject(subject string) (moduleName, serviceName string, ok bool) {
	parts := strings.Split(subject, ".")
	if len(parts) == 3 && parts[0] == "services" {
		return parts[1], parts[2], true
	}
	return "", "", false
}

// Subscribe creates an asynchronous subscription with a message handler.
// A panic in the handler is recovered and logged (with the subject and the
// stack trace) so that it cannot take the process down; the subscription
// keeps delivering later messages.
func (eb *natsEventBus) Subscribe(subject string, handler types.MsgHandler) (types.Subscription, error) {
	natsSub, err := eb.conn.Subscribe(subject, func(natsMsg *nats.Msg) {
		msg := &types.Msg{
			Subject: natsMsg.Subject,
			Reply:   natsMsg.Reply,
			Data:    natsMsg.Data,
			Header:  types.Header(natsMsg.Header),
		}
		// Call handler with runtime context for graceful shutdown support
		ctx := eb.getRuntimeCtx()
		eb.callHandler(ctx, handler, msg, "")
	})

	if err != nil {
		return nil, fmt.Errorf("failed to subscribe to subject %q: %w", subject, err)
	}

	return wrapSubscription(natsSub), nil
}

// SubscribeSync creates a synchronous subscription.
func (eb *natsEventBus) SubscribeSync(subject string) (types.Subscription, error) {
	natsSub, err := eb.conn.SubscribeSync(subject)
	if err != nil {
		return nil, fmt.Errorf("failed to create sync subscription to subject %q: %w", subject, err)
	}

	return wrapSubscription(natsSub), nil
}

// QueueSubscribe creates a queue group subscription for load balancing.
// A panic in the handler is recovered and logged, as for Subscribe.
func (eb *natsEventBus) QueueSubscribe(subject, queue string, handler types.MsgHandler) (types.Subscription, error) {
	natsSub, err := eb.conn.QueueSubscribe(subject, queue, func(natsMsg *nats.Msg) {
		msg := &types.Msg{
			Subject: natsMsg.Subject,
			Reply:   natsMsg.Reply,
			Data:    natsMsg.Data,
			Header:  types.Header(natsMsg.Header),
		}
		// Call handler with runtime context for graceful shutdown support
		ctx := eb.getRuntimeCtx()
		eb.callHandler(ctx, handler, msg, queue)
	})

	if err != nil {
		return nil, fmt.Errorf("failed to create queue subscription to subject %q: %w", subject, err)
	}

	return wrapSubscription(natsSub), nil
}

// callHandler invokes a subscription handler, recovering a panic so that a bug
// in one handler cannot crash the process. The panic is logged with the
// subject, the queue group (if any) and the stack trace; the message is lost
// (core NATS has no redelivery) and the subscription stays alive.
func (eb *natsEventBus) callHandler(ctx context.Context, handler types.MsgHandler, msg *types.Msg, queue string) {
	defer func() {
		if r := recover(); r != nil {
			eb.logger.Error("Panic in subscription handler",
				"subject", msg.Subject,
				"queue_group", queue,
				"panic", r,
				"stack", string(debug.Stack()))
		}
	}()
	handler(ctx, msg)
}

// QueueSubscribeSync creates a synchronous queue group subscription.
func (eb *natsEventBus) QueueSubscribeSync(subject, queue string) (types.Subscription, error) {
	natsSub, err := eb.conn.QueueSubscribeSync(subject, queue)
	if err != nil {
		return nil, fmt.Errorf("failed to create sync queue subscription to subject %q: %w", subject, err)
	}

	return wrapSubscription(natsSub), nil
}

// chanForwardGrace is how long the forwarder of a channel subscription that
// has ended still waits for the caller to take a message that was already
// delivered, before it gives the rest up.
const chanForwardGrace = time.Second

// ChanSubscribe creates a channel-based subscription. Messages are forwarded
// to ch until the subscription ends (Unsubscribe, a completed Drain, or the
// connection closing); what was delivered before that is still handed over,
// for as long as the caller takes it. The channel is the caller's and is not
// closed, as with nats.go.
//
// The goroutine that forwards the messages ends with the subscription.
// Before, it read a channel that nats.go never closes, so every subscription
// left one goroutine behind for the life of the process.
func (eb *natsEventBus) ChanSubscribe(subject string, ch chan *types.Msg) (types.Subscription, error) {
	natsCh := make(chan *nats.Msg, cap(ch))

	natsSub, err := eb.conn.ChanSubscribe(subject, natsCh)
	if err != nil {
		return nil, fmt.Errorf("failed to create channel subscription to subject %q: %w", subject, err)
	}

	// nats.go calls this when the subscription is removed for any reason.
	// It only signals: it runs under the subscription's lock.
	ended := make(chan struct{})
	var once sync.Once
	end := func() { once.Do(func() { close(ended) }) }
	natsSub.SetClosedHandler(func(string) { end() })
	// A subscription that ended before the handler was set (the connection
	// closed in between) never calls it.
	if !natsSub.IsValid() {
		end()
	}

	go ForwardChanSubscription(natsCh, ch, ended, func(dropped int) {
		// The ordinary way to stop is to unsubscribe and stop reading,
		// which leaves what was delivered meanwhile untaken: not a warning.
		eb.logger.Debug("Messages of a channel subscription that has ended were not taken and are dropped",
			"subject", subject, "dropped", dropped, "waited", chanForwardGrace)
	})

	return wrapSubscription(natsSub), nil
}

// ForwardChanSubscription forwards the messages of a channel subscription
// from in to out until ended is closed, then hands over what is still in in
// and returns. A message the caller does not take within chanForwardGrace
// once the subscription has ended is given up, with the rest; their number
// is reported to dropped (nil: not reported).
func ForwardChanSubscription(in <-chan *nats.Msg, out chan<- *types.Msg, ended <-chan struct{}, dropped func(n int)) {
	convert := func(natsMsg *nats.Msg) *types.Msg {
		return &types.Msg{
			Subject: natsMsg.Subject,
			Reply:   natsMsg.Reply,
			Data:    natsMsg.Data,
			Header:  types.Header(natsMsg.Header),
		}
	}
	// handOver gives the caller a message of a subscription that has
	// ended, and reports whether to go on.
	handOver := func(natsMsg *nats.Msg) bool {
		if ForwardWithin(out, convert(natsMsg)) {
			return true
		}
		if dropped != nil {
			dropped(1 + len(in))
		}
		return false
	}
	for {
		select {
		case natsMsg := <-in:
			select {
			case out <- convert(natsMsg):
			case <-ended:
				// The caller may still be reading: give it this message and
				// the delivered ones behind it, but do not wait for good.
				if !handOver(natsMsg) {
					return
				}
			}
		case <-ended:
			for {
				select {
				case natsMsg := <-in:
					if !handOver(natsMsg) {
						return
					}
				default:
					return
				}
			}
		}
	}
}

// ForwardWithin sends msg to out and reports whether the caller took it
// within chanForwardGrace.
func ForwardWithin(out chan<- *types.Msg, msg *types.Msg) bool {
	timer := time.NewTimer(chanForwardGrace)
	defer timer.Stop()
	select {
	case out <- msg:
		return true
	case <-timer.C:
		return false
	}
}

// EventStream returns a JetStream context that is compatible with EventStream
// interface for durable/persistent subscriptions.
func (eb *natsEventBus) EventStream() (types.EventStream, error) {
	eb.mu.Lock()
	defer eb.mu.Unlock()

	if eb.js == nil {
		var err error
		eb.js, err = NewJetStream(eb.conn, eb.logger)
		if err != nil {
			return nil, fmt.Errorf("failed to create JetStream when lazy load EventBus.EventStream: %w", err)
		}
	}

	return eb.js, nil
}

// SetRuntimeContext sets the context that will be passed to all message handlers.
// When this context is cancelled, handlers can detect shutdown and terminate gracefully.
func (eb *natsEventBus) SetRuntimeContext(ctx context.Context) {
	eb.runtimeCtx.Store(&ctx)
}

// getRuntimeCtx returns the runtime context if set, otherwise returns context.Background().
func (eb *natsEventBus) getRuntimeCtx() context.Context {
	if ctx := eb.runtimeCtx.Load(); ctx != nil && *ctx != nil {
		return *ctx
	}
	return context.Background()
}

// wrapSubscription wraps a NATS subscription into a types.Subscription.
func wrapSubscription(natsSub *nats.Subscription) types.Subscription {
	return &monoSubscription{
		natsSub: natsSub,
	}
}

// monoSubscription wraps nats.Subscription to implement types.Subscription.
type monoSubscription struct {
	natsSub *nats.Subscription
}

// Unsubscribe removes interest in the subscription.
func (s *monoSubscription) Unsubscribe() error {
	return s.natsSub.Unsubscribe()
}

// Drain removes interest but processes pending messages before completion.
func (s *monoSubscription) Drain() error {
	return s.natsSub.Drain()
}

// IsValid returns false if subscription has been unsubscribed.
func (s *monoSubscription) IsValid() bool {
	return s.natsSub.IsValid()
}

// Subject returns the subject pattern.
func (s *monoSubscription) Subject() string {
	return s.natsSub.Subject
}

// Queue returns the queue group name (empty string for non-queue subscriptions).
func (s *monoSubscription) Queue() string {
	return s.natsSub.Queue
}

// SetPendingLimits bounds the NATS client buffer of this subscription. It
// implements types.PendingLimiter.
func (s *monoSubscription) SetPendingLimits(msgs, bytes int) error {
	return s.natsSub.SetPendingLimits(msgs, bytes)
}

// Pending returns the messages and bytes buffered by the client for this
// subscription. It implements types.SubscriptionStatsReader.
func (s *monoSubscription) Pending() (msgs, bytes int, err error) {
	return s.natsSub.Pending()
}

// Dropped returns the number of messages dropped as a slow consumer.
func (s *monoSubscription) Dropped() (int, error) {
	return s.natsSub.Dropped()
}

// Delivered returns the number of messages dispatched to the callback.
func (s *monoSubscription) Delivered() (int64, error) {
	return s.natsSub.Delivered()
}

// NextMsg fetches the next message (for sync subscriptions).
func (s *monoSubscription) NextMsg(timeout time.Duration) (*types.Msg, error) {
	natsMsg, err := s.natsSub.NextMsg(timeout)
	if err != nil {
		return nil, err
	}

	return &types.Msg{
		Subject: natsMsg.Subject,
		Reply:   natsMsg.Reply,
		Data:    natsMsg.Data,
		Header:  types.Header(natsMsg.Header),
	}, nil
}

// NextMsgWithContext fetches next message with context cancellation.
func (s *monoSubscription) NextMsgWithContext(ctx context.Context) (*types.Msg, error) {
	natsMsg, err := s.natsSub.NextMsgWithContext(ctx)
	if err != nil {
		return nil, err
	}

	return &types.Msg{
		Subject: natsMsg.Subject,
		Reply:   natsMsg.Reply,
		Data:    natsMsg.Data,
		Header:  types.Header(natsMsg.Header),
	}, nil
}

// Conn returns the underlying NATS connection.
// This method satisfies the types.EventBusWithConn[*nats.Conn] interface.
func (eb *natsEventBus) Conn() *nats.Conn {
	return eb.conn
}

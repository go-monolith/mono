package eventbus

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/go-monolith/mono/internal/jsprotect"
	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// NatsJetStream wraps the new jetstream.JetStream interface from nats.go/jetstream package.
// This provides access to the simplified JetStream API for creating streams, consumers,
// and performing fetch operations.
type NatsJetStream struct {
	js     jetstream.JetStream
	logger types.Logger
}

// NewJetStream creates a new JetStream wrapper from a NATS connection.
func NewJetStream(nc *nats.Conn, logger types.Logger) (*NatsJetStream, error) {
	if nc == nil {
		return nil, fmt.Errorf("NATS connection cannot be nil")
	}
	if logger == nil {
		return nil, fmt.Errorf("logger cannot be nil")
	}

	js, err := jetstream.New(nc)
	if err != nil {
		return nil, fmt.Errorf("failed to create JetStream context: %w", err)
	}

	return &NatsJetStream{
		js:     js,
		logger: logger,
	}, nil
}

// msgPubAck implements types.MsgPubAck by wrapping jetstream.PubAck.
type msgPubAck struct {
	ack *jetstream.PubAck
}

func (p *msgPubAck) Stream() string {
	if p.ack == nil {
		return ""
	}
	return p.ack.Stream
}

func (p *msgPubAck) Sequence() uint64 {
	if p.ack == nil {
		return 0
	}
	return p.ack.Sequence
}

func (p *msgPubAck) Duplicate() bool {
	if p.ack == nil {
		return false
	}
	return p.ack.Duplicate
}

func (p *msgPubAck) Domain() string {
	if p.ack == nil {
		return ""
	}
	return p.ack.Domain
}

// CreateOrUpdateStream creates or updates a stream with the given configuration.
// This operation is idempotent - if the stream exists with compatible config, it returns it.
//
// It asks for a create first, and for an update only when that is rejected,
// which includes a stream that exists with another configuration. nats.go does
// it the other way round. In a cluster, nats-server (v2.15.4) leaves an update
// of a stream that another client is just creating unanswered, and often the
// create too, so processes that start together would wait for their timeout.
func (j *NatsJetStream) CreateOrUpdateStream(ctx context.Context, cfg types.StreamConfig) (jetstream.Stream, error) {
	// Convert internal config to JetStream config
	jsCfg, err := toJetStreamStreamConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to convert config for stream %s: %w", cfg.Name, err)
	}

	stream, err := j.js.CreateStream(ctx, jsCfg)
	if err != nil && ctx.Err() == nil && !errors.Is(err, context.DeadlineExceeded) {
		stream, err = j.js.CreateOrUpdateStream(ctx, jsCfg)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to create/update stream %s: %w", cfg.Name, err)
	}

	j.logger.Debug("Stream created/updated",
		"stream", cfg.Name,
		"subjects", cfg.Subjects)

	return stream, nil
}

// CreateOrUpdateConsumer creates or updates a durable consumer on a stream.
// This operation is idempotent - if the consumer exists with compatible config, it returns it.
func (j *NatsJetStream) CreateOrUpdateConsumer(ctx context.Context, streamName string, cfg types.ConsumerConfig) (jetstream.Consumer, error) {
	// First get the stream
	stream, err := j.js.Stream(ctx, streamName)
	if err != nil {
		return nil, fmt.Errorf("failed to get stream %s: %w", streamName, err)
	}

	// Convert internal config to JetStream config
	jsCfg, err := toJetStreamConsumerConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to convert consumer config %s on stream %s: %w", cfg.Name, streamName, err)
	}

	// Create or update the consumer
	consumer, err := stream.CreateOrUpdateConsumer(ctx, jsCfg)
	if errors.Is(err, jetstream.ErrConsumerMultipleFilterSubjectsNotSupported) {
		consumer, err = AppliedDespiteStaleAnswer(ctx, jsCfg, err, func(ctx context.Context, name string) (jetstream.Consumer, error) {
			return stream.Consumer(ctx, name)
		})
	}
	if err != nil {
		return nil, fmt.Errorf("failed to create/update consumer on stream %s: %w", streamName, err)
	}

	j.logger.Debug("Consumer created/updated",
		"stream", streamName,
		"consumer", cfg.Name,
		"filter_subject", cfg.FilterSubject)

	return consumer, nil
}

// debugEnabled reports whether a Debug line would be written. Publishing asks
// before it builds the arguments of its line, which are allocated on every
// publish even when the level is off. A logger that cannot tell (one the
// application supplied) always gets the line.
func (j *NatsJetStream) debugEnabled() bool {
	l, ok := j.logger.(interface{ DebugEnabled() bool })
	return !ok || l.DebugEnabled()
}

// Publish publishes a message to JetStream synchronously.
// Returns a PubAck with stream information on success.
func (j *NatsJetStream) Publish(ctx context.Context, subject string, data []byte) (types.MsgPubAck, error) {
	ack, err := j.js.Publish(ctx, subject, data)
	if err != nil {
		// Handle no responders error - indicates no stream is configured for this subject
		// Messages cannot be persisted when this occurs
		if errors.Is(err, nats.ErrNoResponders) {
			return nil, monoerrors.WrapEventStreamNotAvailable(subject, "publish", err)
		}
		return nil, fmt.Errorf("failed to publish to %s: %w", subject, err)
	}

	if j.debugEnabled() {
		j.logger.Debug("Published to JetStream",
			"subject", subject,
			"stream", ack.Stream,
			"sequence", ack.Sequence)
	}

	return &msgPubAck{ack: ack}, nil
}

// PublishMsg publishes a complete types.Msg to JetStream synchronously.
// Returns a PubAck with stream information on success.
func (j *NatsJetStream) PublishMsg(ctx context.Context, msg *types.Msg) (types.MsgPubAck, error) {
	// Convert types.Msg to nats.Msg for underlying JetStream call
	natsMsg := &nats.Msg{
		Subject: msg.Subject,
		Reply:   msg.Reply,
		Data:    msg.Data,
		Header:  nats.Header(msg.Header),
	}

	ack, err := j.js.PublishMsg(ctx, natsMsg)
	if err != nil {
		// Handle no responders error - indicates no stream is configured for this subject
		// Messages cannot be persisted when this occurs
		if errors.Is(err, nats.ErrNoResponders) {
			return nil, monoerrors.WrapEventStreamNotAvailable(msg.Subject, "publish", err)
		}
		return nil, fmt.Errorf("failed to publish message to %s: %w", msg.Subject, err)
	}

	if j.debugEnabled() {
		j.logger.Debug("Published message to JetStream",
			"subject", msg.Subject,
			"stream", ack.Stream,
			"sequence", ack.Sequence)
	}

	return &msgPubAck{ack: ack}, nil
}

// Stream returns a stream handle for advanced operations.
func (j *NatsJetStream) Stream(ctx context.Context, name string) (jetstream.Stream, error) {
	stream, err := j.js.Stream(ctx, name)
	if err != nil {
		return nil, fmt.Errorf("failed to get stream %s: %w", name, err)
	}
	return stream, nil
}

// DeleteStream deletes a stream.
func (j *NatsJetStream) DeleteStream(ctx context.Context, name string) error {
	if err := j.js.DeleteStream(ctx, name); err != nil {
		return fmt.Errorf("failed to delete stream %s: %w", name, err)
	}

	j.logger.Debug("Stream deleted", "stream", name)
	return nil
}

// StreamNames returns the names of all streams known to JetStream.
//
// This is exposed as a concrete method (not part of the EventStream interface)
// so callers can detect it via an optional interface assertion without forcing
// every EventStream implementation to provide it. It is used for best-effort
// orphan detection of cron schedule streams.
func (j *NatsJetStream) StreamNames(ctx context.Context) ([]string, error) {
	lister := j.js.StreamNames(ctx)
	var names []string
	for name := range lister.Name() {
		names = append(names, name)
	}
	if err := lister.Err(); err != nil {
		return nil, fmt.Errorf("failed to list stream names: %w", err)
	}
	return names, nil
}

// StreamNamesBySubject returns the names of the streams that listen on a
// subject overlapping subject (the server compares them as NATS subjects, so
// either may carry wildcards), in sorted order. A stream without subjects
// listens on its own name.
//
// Like StreamNames it is a concrete method, detected through an optional
// interface. The lifecycle manager uses it to name the stream that holds the
// subjects of a stream the server rejected for overlapping it.
func (j *NatsJetStream) StreamNamesBySubject(ctx context.Context, subject string) ([]string, error) {
	lister := j.js.StreamNames(ctx, jetstream.WithStreamListSubject(subject))
	var names []string
	for name := range lister.Name() {
		names = append(names, name)
	}
	if err := lister.Err(); err != nil {
		return nil, fmt.Errorf("failed to list the streams on subject %s: %w", subject, err)
	}
	return names, nil
}

// RaiseStreamReplicas raises the replicas of an existing stream and leaves the
// rest of its configuration as the server holds it. It reports whether it
// changed anything: a stream that has as many already is left alone. Like
// StreamNames it is a concrete method, detected through an optional interface.
func (j *NatsJetStream) RaiseStreamReplicas(ctx context.Context, streamName string, replicas int) (bool, error) {
	stream, err := j.js.Stream(ctx, streamName)
	if err != nil {
		return false, fmt.Errorf("failed to get stream %s: %w", streamName, err)
	}
	cfg := stream.CachedInfo().Config
	if cfg.Replicas >= replicas {
		return false, nil
	}
	cfg.Replicas = replicas
	if _, err := j.js.UpdateStream(ctx, cfg); err != nil {
		return false, fmt.Errorf("failed to raise the replicas of stream %s to %d: %w", streamName, replicas, err)
	}
	return true, nil
}

// SetStreamSubjects replaces the subjects of an existing stream and leaves the
// rest of its configuration as the server holds it. Like StreamNames it is a
// concrete method, detected through an optional interface.
func (j *NatsJetStream) SetStreamSubjects(ctx context.Context, streamName string, subjects []string) error {
	stream, err := j.js.Stream(ctx, streamName)
	if err != nil {
		return fmt.Errorf("failed to get stream %s: %w", streamName, err)
	}
	cfg := stream.CachedInfo().Config
	cfg.Subjects = subjects
	if _, err := j.js.UpdateStream(ctx, cfg); err != nil {
		return fmt.Errorf("failed to set the subjects of stream %s: %w", streamName, err)
	}
	return nil
}

// StreamMetadata returns the metadata of the named stream, or nil when the
// stream does not exist yet. Like ConsumerNames, it is a concrete method used
// by the lifecycle manager's legacy durable migration.
func (j *NatsJetStream) StreamMetadata(ctx context.Context, streamName string) (map[string]string, error) {
	stream, err := j.js.Stream(ctx, streamName)
	if err != nil {
		if errors.Is(err, jetstream.ErrStreamNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get stream %s: %w", streamName, err)
	}
	// The lookup has just fetched the stream info; no second round trip is needed.
	return stream.CachedInfo().Config.Metadata, nil
}

// ConsumerNames returns the names of every consumer on the named stream, or an
// empty slice when the stream does not exist yet. In a cluster the names come
// from the meta layer, so the list is complete even when a consumer's peers
// are offline.
//
// Like StreamNames, this is a concrete method rather than part of the
// EventStream interface. The lifecycle manager detects it through an optional
// interface assertion and uses it to find durable consumers left behind by
// earlier naming schemes.
func (j *NatsJetStream) ConsumerNames(ctx context.Context, streamName string) ([]string, error) {
	stream, err := j.js.Stream(ctx, streamName)
	if err != nil {
		if errors.Is(err, jetstream.ErrStreamNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get stream %s: %w", streamName, err)
	}

	lister := stream.ConsumerNames(ctx)
	var names []string
	for name := range lister.Name() {
		names = append(names, name)
	}
	if err := lister.Err(); err != nil {
		return nil, fmt.Errorf("failed to list consumers on stream %s: %w", streamName, err)
	}
	return names, nil
}

// ConsumerInfo returns the current info of a pull consumer on a stream. A push
// consumer yields an error matching jetstream.ErrNotPullConsumer and a missing
// one an error matching jetstream.ErrConsumerNotFound.
func (j *NatsJetStream) ConsumerInfo(ctx context.Context, streamName, consumerName string) (*jetstream.ConsumerInfo, error) {
	consumer, err := j.js.Consumer(ctx, streamName, consumerName)
	if err != nil {
		return nil, fmt.Errorf("failed to get consumer %s on stream %s: %w", consumerName, streamName, err)
	}
	// The lookup has just fetched the info; no second round trip is needed.
	return consumer.CachedInfo(), nil
}

// CreateConsumer creates a consumer on a stream. Unlike CreateOrUpdateConsumer
// it never changes an existing one: if a consumer with the same name but a
// different configuration exists, the error matches jetstream.ErrConsumerExists
// via errors.Is. An existing consumer with the same configuration is returned
// as is. Callers use it to learn whether another process created the consumer
// first.
//
// Like ConsumerInfo, it is a concrete method rather than part of the
// EventStream interface.
func (j *NatsJetStream) CreateConsumer(ctx context.Context, streamName string, cfg types.ConsumerConfig) (jetstream.Consumer, error) {
	jsCfg, err := toJetStreamConsumerConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to convert consumer config %s on stream %s: %w", cfg.Name, streamName, err)
	}
	consumer, err := j.js.CreateConsumer(ctx, streamName, jsCfg)
	if err != nil {
		return nil, fmt.Errorf("failed to create consumer %s on stream %s: %w", cfg.Name, streamName, err)
	}

	j.logger.Debug("Consumer created",
		"stream", streamName,
		"consumer", cfg.Name,
		"filter_subject", cfg.FilterSubject)

	return consumer, nil
}

// UpdateConsumer updates the configuration of an existing consumer on a
// stream. Unlike CreateOrUpdateConsumer it never creates one: a missing
// consumer yields an error matching jetstream.ErrConsumerDoesNotExist (or
// jetstream.ErrConsumerNotFound) via errors.Is. Callers use it when creating
// the consumer with the same configuration would be wrong, for example
// because its deliver policy was copied from a consumer that may have just
// been deleted.
//
// Like ConsumerInfo, it is a concrete method rather than part of the
// EventStream interface.
func (j *NatsJetStream) UpdateConsumer(ctx context.Context, streamName string, cfg types.ConsumerConfig) (jetstream.Consumer, error) {
	jsCfg, err := toJetStreamConsumerConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to convert consumer config %s on stream %s: %w", cfg.Name, streamName, err)
	}
	consumer, err := j.js.UpdateConsumer(ctx, streamName, jsCfg)
	if errors.Is(err, jetstream.ErrConsumerMultipleFilterSubjectsNotSupported) {
		consumer, err = AppliedDespiteStaleAnswer(ctx, jsCfg, err, func(ctx context.Context, name string) (jetstream.Consumer, error) {
			return j.js.Consumer(ctx, streamName, name)
		})
	}
	if err != nil {
		return nil, fmt.Errorf("failed to update consumer %s on stream %s: %w", cfg.Name, streamName, err)
	}

	j.logger.Debug("Consumer updated",
		"stream", streamName,
		"consumer", cfg.Name,
		"filter_subject", cfg.FilterSubject)

	return consumer, nil
}

// DeleteConsumer deletes a consumer from a stream.
func (j *NatsJetStream) DeleteConsumer(ctx context.Context, streamName, consumerName string) error {
	if err := j.js.DeleteConsumer(ctx, streamName, consumerName); err != nil {
		return fmt.Errorf("failed to delete consumer %s on stream %s: %w", consumerName, streamName, err)
	}

	j.logger.Debug("Consumer deleted", "stream", streamName, "consumer", consumerName)
	return nil
}

// ResetConsumerToSequence moves a consumer's delivery position so that the next
// message it delivers is the one at stream sequence seq. Pending and
// redelivery state is discarded.
//
// The server only accepts this for consumers whose DeliverPolicy is all,
// by-start-sequence or by-start-time, and never below the configured start. A
// rejected reset returns an error matching jetstream.ErrConsumerInvalidReset
// via errors.Is.
func (j *NatsJetStream) ResetConsumerToSequence(ctx context.Context, streamName, consumerName string, seq uint64) error {
	if _, err := j.js.ResetConsumerToSequence(ctx, streamName, consumerName, seq); err != nil {
		return fmt.Errorf("failed to reset consumer %s on stream %s to sequence %d: %w", consumerName, streamName, seq, err)
	}

	j.logger.Debug("Consumer reset", "stream", streamName, "consumer", consumerName, "sequence", seq)
	return nil
}

// WrapJetStreamMsg wraps a jetstream.Msg into a types.Msg.
func WrapJetStreamMsg(msg jetstream.Msg) *types.Msg {
	return &types.Msg{
		Subject: msg.Subject(),
		Reply:   "", // JetStream uses acknowledgment instead of reply subjects
		Data:    msg.Data(),
		Header:  types.Header(msg.Headers()),
		// Store the underlying jetstream.Msg for acknowledgment support
		NatsMsg: msg,
	}
}

// Ready reports whether JetStream answers for the account: it requests the
// account info, which succeeds only when JetStream is enabled and, in a
// cluster, the meta group has a leader. Like ConsumerInfo, it is a concrete
// method rather than part of the EventStream interface.
func (j *NatsJetStream) Ready(ctx context.Context) error {
	if _, err := j.js.AccountInfo(ctx); err != nil {
		return fmt.Errorf("JetStream account info: %w", err)
	}
	return nil
}

// ProtectConsumers runs one jsprotect pass: every consumer the server may
// delete for inactivity at start (see jsprotect.NeedsProtection) gets the
// threshold d. It returns the number changed and whether every stream and
// consumer could be checked.
func (j *NatsJetStream) ProtectConsumers(ctx context.Context, d time.Duration) (int, bool) {
	return jsprotect.Protect(ctx, j.js, d)
}

// AppliedDespiteStaleAnswer decides what a consumer create or update that
// failed with jetstream.ErrConsumerMultipleFilterSubjectsNotSupported really
// did. nats.go returns that error when the answer to a request with several
// FilterSubjects does not carry them. A server that recovered the consumer
// from its store answers the first create or update after its start with the
// configuration from before the request, although it applied the request, so
// the first Start after a restart that adds several filters to an existing
// consumer would fail and the next one succeed.
//
// The consumer is read back with lookup. When its filters are the requested
// ones the update was applied and the consumer is returned; otherwise
// updateErr is returned, so a server that really lacks the feature still
// fails.
func AppliedDespiteStaleAnswer(
	ctx context.Context,
	requested jetstream.ConsumerConfig,
	updateErr error,
	lookup func(ctx context.Context, name string) (jetstream.Consumer, error),
) (jetstream.Consumer, error) {
	name := requested.Durable
	if name == "" {
		name = requested.Name
	}
	consumer, err := lookup(ctx, name)
	if err != nil {
		return nil, fmt.Errorf("%w (reading the consumer back failed: %w)", updateErr, err)
	}
	info := consumer.CachedInfo()
	if info == nil || !sameSubjects(info.Config.FilterSubjects, requested.FilterSubjects) {
		return nil, updateErr
	}
	return consumer, nil
}

// sameSubjects reports whether a and b hold the same subjects, in any order.
func sameSubjects(a, b []string) bool {
	x, y := slices.Clone(a), slices.Clone(b)
	slices.Sort(x)
	slices.Sort(y)
	return slices.Equal(x, y)
}

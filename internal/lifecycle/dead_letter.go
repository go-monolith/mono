package lifecycle

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/go-monolith/mono/internal/eventbus"
	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

// When a message has been delivered MaxDeliver times, the server stops
// delivering it, moves the consumer's ack floor past it and says so once, in
// an advisory. Nothing on the consumer points at the message afterwards.
//
// Every pull consumer of the framework is therefore watched (watchConsumer):
// a core NATS subscription logs and counts the advisories. That is at most
// once, which is enough for a log line but not for keeping the message, so a
// registration with a DeadLetterConfig also has its advisories stored in the
// stream DeadLetterAdvisoryStream and consumed through a durable consumer
// (EnsureDeadLetterConsumers, runDeadLetterLoop). All instances share that
// durable, so each given-up message is handled by one of them, and one that
// was given up while no instance was running is handled at the next start.
//
// The originals that cannot be deleted at once are recorded in the same stream
// and consumed through a second durable, so that however many of them wait,
// they neither hold up new dead letters nor look like unhandled advisories.

const (
	// DeadLetterAdvisoryStream stores the max-deliveries advisories of the
	// consumers that have a DeadLetterConfig, and the pending deletions of
	// originals. Its retention is interest: advisories of other consumers in
	// the account are not kept.
	DeadLetterAdvisoryStream = "MONO_DEAD_LETTER_ADVISORIES"

	// DeadLetterCleanupPrefix is the prefix of the subjects on which the
	// framework records an original that still has to be deleted.
	DeadLetterCleanupPrefix = "mono.dead-letter-cleanup."

	// DeadLetterQueueGroup is the queue group of the advisory subscriptions:
	// one instance logs and counts an advisory.
	DeadLetterQueueGroup = "mono-dead-letter"

	// MaxDeliveriesAdvisoryPrefix and TerminatedAdvisoryPrefix are followed by
	// "<stream>.<consumer>".
	MaxDeliveriesAdvisoryPrefix = "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES."
	TerminatedAdvisoryPrefix    = "$JS.EVENT.ADVISORY.CONSUMER.MSG_TERMINATED."

	// UndecodableTermReason is the reason TerminateUndecodable gives the
	// server.
	UndecodableTermReason = "undecodable message dead-lettered"

	// deadLetterSettle is how long an original must have been free to delete
	// before it is: a consumer's ack floor passes a message slightly before
	// the advisory that it was given up is stored.
	deadLetterSettle = 2 * time.Second

	// deadLetterAdvisoryMaxAge bounds how long a given-up message can wait to
	// be dead-lettered: while its dead-letter subject has no stream, no
	// instance is running, or its registration has been removed. It does not
	// apply to the cleanup records.
	deadLetterAdvisoryMaxAge = 7 * 24 * time.Hour

	deadLetterAckWait   = 30 * time.Second
	deadLetterTimeout   = 15 * time.Second
	deadLetterFetchWait = 5 * time.Second
	deadLetterMinRetry  = time.Second
	deadLetterMaxRetry  = 5 * time.Minute
)

const (
	// GivenUpMessage is logged, at Error, when a message has been delivered
	// MaxDeliver times without an acknowledgement.
	GivenUpMessage = "Message given up after MaxDeliver deliveries: it is not delivered to this consumer again"

	// TerminatedMessage is logged, at Error, when a message was terminated.
	TerminatedMessage = "Message terminated: it is not delivered to this consumer again"

	// DeletedMessage is logged, at Warn, when the server terminated a message
	// that it no longer found in the stream (deletedTermReason, limitsTermReason).
	DeletedMessage = "A message was deleted from the stream before this consumer's acknowledgement was recorded. " +
		"After a restart of a NATS server it was usually handled and acknowledged; " +
		"otherwise a purge or a stream limit deleted it, and it may not have been handled"

	// The reasons nats-server gives in the terminated advisory of such a
	// message. After a leader change, the new leader of a consumer can still
	// wait for the acknowledgement of a message that was acknowledged, and so
	// deleted from a work-queue stream.
	deletedTermReason = "Unacknowledged message was deleted"
	limitsTermReason  = "Message deleted by stream limits"
)

// errOriginalInUse is returned while another consumer of an interest stream
// still needs a message that one consumer has given up.
var errOriginalInUse = errors.New("another consumer of the stream is not done with the message")

// errPayloadOmitted is returned when a message is too large to be stored with
// the dead-letter headers: the dead letter was stored without its payload, and
// the original must be kept.
var errPayloadOmitted = errors.New("the message is too large for a dead letter: stored without its payload, and the original is kept")

// ConsumerRecord identifies one pull consumer the framework runs and counts
// what becomes of its messages on this instance.
type ConsumerRecord struct {
	Kind     string // "stream_consumer", "event_stream_consumer" or "cron"
	Module   string // the consuming module
	Name     string // service name, or "<event module>.<event>"
	Stream   string
	Consumer string

	// DeadLetter is the registration's configuration; nil when it has none.
	DeadLetter *types.DeadLetterConfig

	// PinnedTTL is set for a consumer with DeliveryPinned, and pin is the id
	// under which the server last delivered to this instance (a string).
	PinnedTTL time.Duration
	pin       atomic.Value
	handling  atomic.Bool   // a handler is running
	released  chan struct{} // closed once this instance gave the consumer up at Stop
	release   sync.Once
	ended     chan struct{} // closed when the fetch loop has returned
	end       sync.Once

	HandlerErrors atomic.Int64 // handler calls that failed, panics included
	HandlerPanics atomic.Int64
	Undecodable   atomic.Int64 // messages left out of a batch
	FetchFailures atomic.Int64
	GivenUp       atomic.Int64 // advisories: MaxDeliver reached
	Terminated    atomic.Int64 // advisories: message terminated
	Deleted       atomic.Int64 // advisories: terminated because it was deleted
	DeadLettered  atomic.Int64 // dead letters stored
}

// NewConsumerRecord returns the record of one consumer.
func NewConsumerRecord(kind, module, name, stream, consumer string, deadLetter *types.DeadLetterConfig) *ConsumerRecord {
	return &ConsumerRecord{
		Kind: kind, Module: module, Name: name, Stream: stream, Consumer: consumer, DeadLetter: deadLetter,
		released: make(chan struct{}), ended: make(chan struct{}),
	}
}

// DeadLetterSubject returns the subject the consumer's dead letters go to, or
// "" when it has no DeadLetterConfig.
func (r *ConsumerRecord) DeadLetterSubject() string {
	switch {
	case r.DeadLetter == nil:
		return ""
	case r.DeadLetter.Subject != "":
		return r.DeadLetter.Subject
	}
	return types.DeadLetterSubject(r.Stream, r.Consumer)
}

// target returns "<stream>.<consumer>", the end of the advisory subjects.
func (r *ConsumerRecord) target() string { return r.Stream + "." + r.Consumer }

func (r *ConsumerRecord) fields(extra ...any) []any {
	return append([]any{"kind", r.Kind, "module", r.Module, "name", r.Name, "stream", r.Stream, "consumer", r.Consumer}, extra...)
}

// ConsumerAdvisory holds the fields the max-deliveries and terminated
// advisories share. The framework's own cleanup records use it too.
type ConsumerAdvisory struct {
	Timestamp  time.Time `json:"timestamp"`
	Stream     string    `json:"stream"`
	Consumer   string    `json:"consumer"`
	StreamSeq  uint64    `json:"stream_seq"`
	Deliveries uint64    `json:"deliveries"`
	Reason     string    `json:"reason,omitempty"`
}

// CheckDeadLetterSubjects returns an error wrapping ErrInvalidConfiguration
// when a dead-letter subject, configured or default, is not a plain subject or
// is one the registration's own consumer receives: a handler that cannot
// process a message would be given it again as a dead letter, without end.
func CheckDeadLetterSubjects(services []*types.ServiceEntry, events []types.EventStreamConsumerEntry) error {
	check := func(owner, stream, consumer string, cfg *types.DeadLetterConfig, received []string) error {
		target := (&ConsumerRecord{Stream: stream, Consumer: consumer, DeadLetter: cfg}).DeadLetterSubject()
		if cfg == nil {
			return nil
		}
		if !isPlainSubject(target) {
			return fmt.Errorf("%w: dead-letter subject %q of the %s must be a subject without wildcards, spaces or empty tokens",
				monoerrors.ErrInvalidConfiguration, target, owner)
		}
		for _, subject := range received {
			if SubjectCovers(subject, target) {
				return fmt.Errorf("%w: dead-letter subject %q of the %s is covered by %q, which it consumes itself: "+
					"its dead letters would be delivered to it again; set another DeadLetter.Subject",
					monoerrors.ErrInvalidConfiguration, target, owner, subject)
			}
		}
		return nil
	}
	consumed := func(cfg *types.StreamConsumerConfig) []string {
		if hasSubjectFilter(cfg.Consumer) {
			return callerFilters(cfg.Consumer)
		}
		return cfg.Stream.Subjects
	}
	for _, entry := range services {
		var err error
		switch {
		case entry == nil:
		case entry.StreamConsumerConfig != nil:
			err = check(StreamConsumerServiceOwner(entry), entry.StreamConsumerConfig.Stream.Name, StreamConsumerServiceDurable(entry),
				entry.StreamConsumerConfig.DeadLetter, consumed(entry.StreamConsumerConfig))
		case entry.CronConfig != nil:
			// The sub-subjects carry the schedule and its records.
			received := []string{entry.Subject, types.CronSubjectsWildcard(entry.Subject)}
			if entry.CronConfig.SourceSubject != "" {
				received = append(received, entry.CronConfig.SourceSubject)
			}
			err = check(fmt.Sprintf("cron service %s.%s", entry.ModuleName, entry.Name),
				types.CronStreamName(entry.ModuleName, entry.Name), CronDurable(entry), entry.CronConfig.DeadLetter, received)
		}
		if err != nil {
			return err
		}
	}
	names := eventStreamConsumerNames(events)
	for i := range events {
		if err := check(eventStreamOwner(events[i]), events[i].Config.Stream.Name, names[i], events[i].Config.DeadLetter, consumed(&events[i].Config)); err != nil {
			return err
		}
	}
	return nil
}

// CronDurable returns the name of the durable consumer of a cron service.
func CronDurable(entry *types.ServiceEntry) string {
	return types.SanitizeConsumerName(entry.ModuleName + "-" + entry.Name + "-cron")
}

func isPlainSubject(subject string) bool {
	if strings.ContainsAny(subject, " \t\r\n") {
		return false
	}
	for _, token := range strings.Split(subject, ".") {
		if token == "" || token == "*" || token == ">" {
			return false
		}
	}
	return true
}

// watchConsumer records the consumer, subscribes to its advisories so that a
// message given up or terminated is logged and counted, and starts the
// dead-letter loops when deadLetters (see EnsureDeadLetterConsumers) is not nil.
// It is called after the last JetStream request of a registration, so a
// retried setup step does not subscribe twice.
//
// A failed subscription costs the log line, not the consumer, and is only
// warned about. A server that denies the subscription (an external server's
// permissions) reports that asynchronously, through the client's error log.
func (lm *lifecycleManager) watchConsumer(record *ConsumerRecord, deadLetters *DeadLetterConsumers) {
	lm.mu.Lock()
	lm.consumerRecords = append(lm.consumerRecords, record)
	lm.mu.Unlock()

	subscribe := func(subject, message string, count *atomic.Int64) {
		sub, err := lm.eventBus.QueueSubscribe(subject, DeadLetterQueueGroup, func(_ context.Context, msg *types.Msg) {
			lm.reportAdvisory(record, msg, message, count)
		})
		if err != nil {
			lm.logger.Warn("Cannot subscribe to consumer advisories: messages this consumer gives up on are not logged",
				record.fields("subject", subject, "error", err)...)
			return
		}
		if sub == nil {
			return
		}
		lm.mu.Lock()
		if lm.subscriptions == nil { // a manager built without NewLifecycleManager
			lm.subscriptions = make(map[string][]types.Subscription)
		}
		lm.subscriptions[record.Module] = append(lm.subscriptions[record.Module], sub)
		lm.mu.Unlock()
	}
	subscribe(MaxDeliveriesAdvisoryPrefix+record.target(), GivenUpMessage, &record.GivenUp)
	subscribe(TerminatedAdvisoryPrefix+record.target(), TerminatedMessage, &record.Terminated)

	if deadLetters == nil {
		return
	}
	loopCtx, cancel := lm.newLoopContext()
	lm.mu.Lock()
	lm.streamConsumers["dead-letter-"+record.target()] = cancel
	lm.mu.Unlock()
	go lm.runDeadLetterLoop(loopCtx, deadLetters.Advisories, record, lm.deadLetterGivenUp)
	cleanup := &originalCleanup{lm: lm, settling: make(map[uint64]*settling)}
	go lm.runDeadLetterLoop(loopCtx, deadLetters.Cleanups, record, cleanup.run)
}

func (lm *lifecycleManager) reportAdvisory(record *ConsumerRecord, msg *types.Msg, message string, count *atomic.Int64) {
	var advisory ConsumerAdvisory
	if err := json.Unmarshal(msg.Data, &advisory); err != nil {
		lm.logger.Error(message, record.fields("total", count.Add(1), "advisory_error", err)...)
		return
	}
	log := lm.logger.Error
	if advisory.Reason == deletedTermReason || advisory.Reason == limitsTermReason {
		message, count, log = DeletedMessage, &record.Deleted, lm.logger.Warn
	}
	total := count.Add(1)
	fields := record.fields("stream_seq", advisory.StreamSeq, "deliveries", advisory.Deliveries, "total", total)
	if advisory.Reason != "" {
		fields = append(fields, "reason", advisory.Reason)
	}
	if subject := record.DeadLetterSubject(); subject != "" {
		fields = append(fields, "dead_letter_subject", subject)
	}
	log(message, fields...)
}

// DeadLetterConsumers are the durables that a consumer with a DeadLetterConfig
// needs: one for its max-deliveries advisories, one for the originals that are
// still to be deleted.
type DeadLetterConsumers struct {
	Advisories jetstream.Consumer
	Cleanups   jetstream.Consumer
}

// EnsureDeadLetterConsumers creates what the record's DeadLetterConfig needs:
// the advisory stream, the default dead-letter stream when it is used, and the
// two durables, which it returns. Without a DeadLetterConfig it returns nil, and
// removes the durables a version that had one left.
func (lm *lifecycleManager) EnsureDeadLetterConsumers(ctx context.Context, es types.EventStream, record *ConsumerRecord) (*DeadLetterConsumers, error) {
	if record.DeadLetter == nil {
		lm.removeDeadLetterConsumers(ctx, es, record)
		return nil, nil
	}
	if record.DeadLetter.Subject == "" {
		if err := lm.ensureStreamExists(ctx, es, types.StreamConfig{
			Name:        types.DeadLetterStreamName,
			Description: "Messages that mono consumers gave up on",
			Subjects:    []string{types.DeadLetterSubjectPrefix + ">"},
			Retention:   types.LimitsPolicy,
			Storage:     types.FileStorage,
		}); err != nil {
			return nil, err
		}
	}
	if err := lm.ensureStreamExists(ctx, es, types.StreamConfig{
		Name:        DeadLetterAdvisoryStream,
		Description: "Advisories of the messages mono has yet to dead-letter",
		Subjects:    []string{MaxDeliveriesAdvisoryPrefix + ">", DeadLetterCleanupPrefix + ">"},
		Retention:   types.InterestPolicy,
		Storage:     types.FileStorage,
		MaxAge:      deadLetterAdvisoryMaxAge,
		AllowMsgTTL: true, // for the cleanup records, which do not expire
	}); err != nil {
		return nil, err
	}
	name := DeadLetterDurable(record.Stream, record.Consumer)
	create := func(name, prefix string) (jetstream.Consumer, error) {
		consumer, err := es.CreateOrUpdateConsumer(ctx, DeadLetterAdvisoryStream, types.ConsumerConfig{
			Name:          name,
			Durable:       name,
			Description:   fmt.Sprintf("Dead letters of consumer %s on stream %s", record.Consumer, record.Stream),
			AckPolicy:     types.AckExplicitPolicy,
			AckWait:       deadLetterAckWait,
			FilterSubject: prefix + record.target(),
			// What waits for a retry must not keep the rest from being
			// delivered.
			MaxAckPending: -1,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to create the dead-letter consumer %s: %w", name, err)
		}
		return consumer, nil
	}
	var consumers DeadLetterConsumers
	var err error
	if consumers.Advisories, err = create(name, MaxDeliveriesAdvisoryPrefix); err != nil {
		return nil, err
	}
	if consumers.Cleanups, err = create(name+"-cleanup", DeadLetterCleanupPrefix); err != nil {
		return nil, err
	}
	return &consumers, nil
}

// removeDeadLetterConsumers deletes the dead-letter durables of a consumer
// whose registration has no DeadLetterConfig any more. Left alone, they would
// keep collecting advisories that nobody handles, and other consumers of an
// interest stream would wait for them before deleting an original. A failure is
// only warned about: the next start tries again.
func (lm *lifecycleManager) removeDeadLetterConsumers(ctx context.Context, es types.EventStream, record *ConsumerRecord) {
	stream, err := es.Stream(ctx, DeadLetterAdvisoryStream)
	if errors.Is(err, jetstream.ErrStreamNotFound) || (err == nil && stream == nil) {
		return
	}
	name := DeadLetterDurable(record.Stream, record.Consumer)
	for _, durable := range []string{name, name + "-cleanup"} {
		if err == nil {
			err = stream.DeleteConsumer(ctx, durable)
		}
		switch {
		case errors.Is(err, jetstream.ErrConsumerNotFound):
			err = nil
		case err != nil:
			lm.logger.Warn("Cannot remove the dead-letter consumers of a registration without DeadLetter", record.fields("error", err)...)
			return
		default:
			lm.logger.Info("Dead-letter consumer removed: the registration has no DeadLetter any more", record.fields("removed", durable)...)
		}
	}
}

// DeadLetterDurable returns the name of the durable that consumes the
// advisories of a consumer. The hash keeps apart pairs that read the same once
// joined ("a-b" and "c", "a" and "b-c").
func DeadLetterDurable(stream, consumer string) string {
	sum := sha256.Sum256([]byte(stream + "\x00" + consumer))
	return types.SanitizeConsumerName(stream+"-"+consumer) + "-" + hex.EncodeToString(sum[:4])
}

// ReplicaRaiser is the part of JetStream that raises the replicas of an
// existing stream.
type ReplicaRaiser interface {
	RaiseStreamReplicas(ctx context.Context, stream string, replicas int) (bool, error)
}

var _ ReplicaRaiser = (*eventbus.NatsJetStream)(nil)

// deadLetterOverlapHelp is the way out when another stream listens on the
// subjects of a dead-letter stream, usually an audit stream on all advisories.
const deadLetterOverlapHelp = "a subject belongs to one stream. Narrow the subjects of the stream in the way so that they leave out " +
	MaxDeliveriesAdvisoryPrefix + "> (which $JS.EVENT.ADVISORY.> and $JS.EVENT.ADVISORY.CONSUMER.> include) and mono.dead-letter.>, " +
	"or remove DeadLetter from the registrations"

// ensureStreamExists creates a stream shared by all registrations. One that
// exists keeps whatever limits an operator gave it; only its replicas are
// raised to the framework's default, never lowered. When that fails the stream
// still works as it is, so it is warned about and tried again at the next
// start.
func (lm *lifecycleManager) ensureStreamExists(ctx context.Context, es types.EventStream, cfg types.StreamConfig) error {
	cfg.Replicas = lm.streamReplicas(cfg.Replicas)
	stream, err := es.Stream(ctx, cfg.Name)
	if err == nil {
		raiser, ok := es.(ReplicaRaiser)
		if !ok || stream == nil || stream.CachedInfo().Config.Replicas >= cfg.Replicas {
			return nil
		}
		raised, err := raiser.RaiseStreamReplicas(ctx, cfg.Name, cfg.Replicas)
		if err != nil {
			lm.logger.Warn("Cannot raise the replicas of a dead-letter stream", "stream", cfg.Name, "replicas", cfg.Replicas, "error", err)
		} else if raised {
			lm.logger.Info("Replicas of a dead-letter stream raised", "stream", cfg.Name, "replicas", cfg.Replicas)
		}
		return nil
	}
	if !errors.Is(err, jetstream.ErrStreamNotFound) {
		return fmt.Errorf("failed to look up stream %s: %w", cfg.Name, err)
	}
	if _, err := es.CreateOrUpdateStream(ctx, cfg); err != nil {
		err = lm.streamPlan.explainSubjectsOverlap(ctx, es, cfg, "framework's dead-letter handling", deadLetterOverlapHelp, err)
		return fmt.Errorf("failed to create stream %s: %w", cfg.Name, err)
	}
	return nil
}

// deadLetterStep handles one stored advisory or cleanup record. An error has it
// delivered again later.
type deadLetterStep func(ctx context.Context, record *ConsumerRecord, advisory ConsumerAdvisory) error

// runDeadLetterLoop hands what a dead-letter durable delivers to step, one at
// a time. A failure is retried with a growing delay until the record expires.
func (lm *lifecycleManager) runDeadLetterLoop(ctx context.Context, consumer jetstream.Consumer, record *ConsumerRecord, step deadLetterStep) {
	fetchErrs := newFetchErrorReporter(lm.logger, "Dead-letter fetch error", record.fields()...)
	fetchErrs.WatchJetStreamConsumer(consumer)
	for ctx.Err() == nil {
		batch, err := consumer.Fetch(1, jetstream.FetchMaxWait(deadLetterFetchWait))
		if err == nil {
			for msg := range batch.Messages() {
				hctx, ok := lm.beginHandler(ctx)
				if !ok {
					if nakErr := msg.Nak(); nakErr != nil {
						lm.logger.Debug("Dead-letter Nak on shutdown failed", record.fields("error", nakErr)...)
					}
					return
				}
				lm.handleDeadLetterRecord(hctx, record, msg, step)
				lm.endHandler()
			}
			err = batch.Error()
		}
		if err == nil || isBenignFetchError(err) {
			fetchErrs.success()
			continue
		}
		if ctx.Err() != nil {
			return
		}
		fetchErrs.failure(err)
		if !sleepCtx(ctx, fetchErrorBackoff) {
			return
		}
	}
}

// handleDeadLetterRecord processes one stored advisory or cleanup record and
// acknowledges it, or has it redelivered later.
func (lm *lifecycleManager) handleDeadLetterRecord(ctx context.Context, record *ConsumerRecord, msg jetstream.Msg, step deadLetterStep) {
	ctx, cancel := context.WithTimeout(ctx, deadLetterTimeout)
	defer cancel()

	var advisory ConsumerAdvisory
	if err := json.Unmarshal(msg.Data(), &advisory); err != nil {
		lm.logger.Error("Unreadable consumer advisory", record.fields("error", err)...)
		if termErr := msg.Term(); termErr != nil {
			lm.logger.Warn("Dead-letter Term failed", record.fields("error", termErr)...)
		}
		return
	}
	err := step(ctx, record, advisory)
	if err == nil {
		if ackErr := msg.Ack(); ackErr != nil {
			lm.logger.Warn("Dead-letter Ack failed", record.fields("error", ackErr)...)
		}
		return
	}
	delay := deadLetterMinRetry
	if md, mdErr := msg.Metadata(); mdErr == nil {
		delay = DeadLetterRetryDelay(md.NumDelivered)
	}
	fields := record.fields("stream_seq", advisory.StreamSeq, "retry_in", delay.String(), "error", err)
	if errors.Is(err, errOriginalInUse) {
		lm.logger.Debug("Given-up message not deleted yet", fields...)
	} else {
		lm.logger.Error("Failed to dead-letter a given-up message; it is retried", fields...)
	}
	if nakErr := msg.NakWithDelay(delay); nakErr != nil {
		lm.logger.Warn("Dead-letter Nak failed", record.fields("error", nakErr)...)
	}
}

// DeadLetterRetryDelay returns the delay after the given number of failed
// attempts: doubling from a second, up to five minutes.
func DeadLetterRetryDelay(attempts uint64) time.Duration {
	delay := deadLetterMinRetry
	for i := uint64(1); i < attempts && delay < deadLetterMaxRetry; i++ {
		delay *= 2
	}
	return min(delay, deadLetterMaxRetry)
}

// deadLetterGivenUp copies the message an advisory names to the dead-letter
// subject and then removes the original where nothing else would.
//
// An original that cannot be deleted at once gets a cleanup record, so that
// the retries of the deletion do not publish the dead letter again after the
// duplicate window of its stream.
func (lm *lifecycleManager) deadLetterGivenUp(ctx context.Context, record *ConsumerRecord, advisory ConsumerAdvisory) error {
	es, stream, err := lm.originStream(ctx, record, advisory)
	if err != nil || stream == nil {
		return err
	}
	raw, err := getStoredMsg(ctx, stream, advisory.StreamSeq)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		// Removed by a limit of the stream, or by the last other consumer
		// of an interest stream.
		lm.logger.Error("Given-up message is no longer in the stream: it cannot be dead-lettered",
			record.fields("stream_seq", advisory.StreamSeq)...)
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to read message %d of stream %s: %w", advisory.StreamSeq, record.Stream, err)
	}
	original := &types.Msg{Subject: raw.Subject, Data: raw.Data, Header: types.Header(raw.Header)}
	created := stream.CachedInfo().Created
	err = lm.publishDeadLetter(ctx, es, record, original, created, advisory.StreamSeq, advisory.Deliveries, types.DeadLetterReasonMaxDeliver)
	if errors.Is(err, errPayloadOmitted) {
		lm.logger.Error("Given-up message dead-lettered without its payload", record.fields("stream_seq", advisory.StreamSeq, "error", err)...)
		return nil
	}
	if err != nil {
		return err
	}
	delErr := deleteOriginal(ctx, es, stream, record.Consumer, raw.Subject, advisory.StreamSeq, nil)
	if delErr == nil {
		return nil
	}
	data, err := json.Marshal(advisory)
	if err != nil {
		return fmt.Errorf("failed to encode the cleanup record: %w", err)
	}
	if _, err := es.PublishMsg(ctx, &types.Msg{
		Subject: DeadLetterCleanupPrefix + record.target(),
		Data:    data,
		Header: types.Header{
			jetstream.MsgIDHeader:  []string{"cleanup-" + deadLetterMsgID(record, created, advisory.StreamSeq)},
			jetstream.MsgTTLHeader: []string{"never"}, // the other consumer may take any time
		},
	}); err != nil {
		return fmt.Errorf("failed to record that message %d of stream %s is still to be deleted (%w): %w", advisory.StreamSeq, record.Stream, delErr, err)
	}
	return nil
}

// getStoredMsg reads a message, and returns jetstream.ErrMsgNotFound only when
// the stream's leader agrees that it is gone. On a stream with AllowDirect any
// replica answers GetMsg, and one that is behind does not find a message that
// the leader holds.
func getStoredMsg(ctx context.Context, stream jetstream.Stream, seq uint64) (*jetstream.RawStreamMsg, error) {
	raw, err := stream.GetMsg(ctx, seq)
	if !errors.Is(err, jetstream.ErrMsgNotFound) || !stream.CachedInfo().Config.AllowDirect {
		return raw, err
	}
	info, infoErr := stream.Info(ctx, jetstream.WithDeletedDetails(true))
	if infoErr != nil {
		return nil, fmt.Errorf("failed to confirm that the message is gone: %w", infoErr)
	}
	if StreamHolds(info.State, seq) {
		return nil, errors.New("a replica that is behind did not find the message")
	}
	return nil, err
}

// StreamHolds reports whether a stream with the given state, read with the
// deleted details, holds the message with the sequence.
func StreamHolds(state jetstream.StreamState, seq uint64) bool {
	return state.Msgs > 0 && seq >= state.FirstSeq && seq <= state.LastSeq && !slices.Contains(state.Deleted, seq)
}

// originalCleanup deletes the originals whose dead letters are stored. It is
// used by one goroutine.
type originalCleanup struct {
	lm *lifecycleManager

	// settling holds, by sequence, the originals that no other consumer needs
	// any more, but one may still have to dead-letter.
	settling map[uint64]*settling
}

// settling follows one original from the moment every other consumer's ack
// floor was seen past it. The advisory of a consumer that gave it up is stored
// by deadLetterSettle after that, so before position last of the advisory
// stream as read then.
type settling struct {
	since time.Time
	known bool   // last has been read
	last  uint64 // last sequence of the advisory stream
}

// maxSettling bounds originalCleanup.settling: another instance may handle the
// last delivery of a record this one has an entry for. Losing entries only
// costs time.
const maxSettling = 10_000

func (c *originalCleanup) run(ctx context.Context, record *ConsumerRecord, advisory ConsumerAdvisory) error {
	seq := advisory.StreamSeq
	es, stream, err := c.lm.originStream(ctx, record, advisory)
	if err != nil {
		return err
	}
	if stream == nil {
		delete(c.settling, seq)
		return nil
	}
	raw, err := getStoredMsg(ctx, stream, seq)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		delete(c.settling, seq)
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to read message %d of stream %s: %w", seq, record.Stream, err)
	}
	state := c.settling[seq]
	if state == nil {
		state = &settling{}
	}
	err = deleteOriginal(ctx, es, stream, record.Consumer, raw.Subject, seq, state)
	if err == nil || state.since.IsZero() {
		delete(c.settling, seq)
		return err
	}
	if c.settling[seq] == nil && len(c.settling) >= maxSettling {
		clear(c.settling)
	}
	c.settling[seq] = state
	return err
}

// originStream returns the stream an advisory is about, or a nil stream when
// it is gone or was created again after the advisory: its sequence would then
// name another message.
func (lm *lifecycleManager) originStream(ctx context.Context, record *ConsumerRecord, advisory ConsumerAdvisory) (types.EventStream, jetstream.Stream, error) {
	es, err := lm.eventBus.EventStream()
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get JetStream from EventBus: %w", err)
	}
	stream, err := es.Stream(ctx, record.Stream)
	if err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil, nil, fmt.Errorf("failed to look up stream %s: %w", record.Stream, err)
	}
	if err != nil || stream.CachedInfo().Created.After(advisory.Timestamp) {
		lm.logger.Error("Stream of a given-up message was deleted: the message cannot be dead-lettered",
			record.fields("stream_seq", advisory.StreamSeq)...)
		return es, nil, nil
	}
	return es, stream, nil
}

// deleteOriginal removes a given-up message from a work-queue or interest
// stream, where it would stay for good. It leaves the message alone on a limits
// stream or one that denies deletes.
//
// On an interest stream it returns errOriginalInUse while another consumer
// still needs the message: to handle it, or to dead-letter it. A consumer that
// has given the message up has its ack floor past it like one that has
// acknowledged it, so a consumer with a dead-letter durable must also have
// handled every advisory stored by the time the message settled. state carries
// that over from one attempt to the next; it is nil on the first one.
func deleteOriginal(ctx context.Context, es types.EventStream, stream jetstream.Stream, consumer, subject string, seq uint64, state *settling) error {
	cfg := stream.CachedInfo().Config
	if cfg.Retention == jetstream.LimitsPolicy || cfg.DenyDelete {
		return nil
	}
	if cfg.Retention == jetstream.InterestPolicy {
		others, err := otherConsumers(ctx, stream, consumer)
		if err != nil {
			return err
		}
		var receivers []string
		for _, info := range others {
			if ConsumerNeedsMessage(info, subject, seq) {
				return errOriginalInUse
			}
			if consumerReceives(info, subject) {
				receivers = append(receivers, info.Name)
			}
		}
		if err := checkAdvisoriesHandled(ctx, es, cfg.Name, receivers, state); err != nil {
			return err
		}
	}
	if err := stream.DeleteMsg(ctx, seq); err != nil && !errors.Is(err, jetstream.ErrMsgNotFound) {
		return fmt.Errorf("failed to delete message %d of stream %s: %w", seq, cfg.Name, err)
	}
	return nil
}

// otherConsumers returns the info of every consumer of the stream but one. The
// consumers are looked up one by one: in a cluster, a listing with their info
// leaves out, without an error, the ones that have no leader at the moment,
// while the listing of the names has them all.
func otherConsumers(ctx context.Context, stream jetstream.Stream, consumer string) ([]*jetstream.ConsumerInfo, error) {
	var names []string
	lister := stream.ConsumerNames(ctx)
	for name := range lister.Name() {
		if name != consumer {
			names = append(names, name)
		}
	}
	if err := lister.Err(); err != nil {
		return nil, fmt.Errorf("failed to list the consumers: %w", err)
	}
	infos := make([]*jetstream.ConsumerInfo, 0, len(names))
	for _, name := range names {
		var info *jetstream.ConsumerInfo
		pull, err := stream.Consumer(ctx, name)
		if err == nil {
			info = pull.CachedInfo()
		} else if errors.Is(err, jetstream.ErrNotPullConsumer) {
			var push jetstream.PushConsumer
			if push, err = stream.PushConsumer(ctx, name); err == nil {
				info = push.CachedInfo()
			}
		}
		if errors.Is(err, jetstream.ErrConsumerNotFound) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("failed to look up consumer %s: %w", name, err)
		}
		infos = append(infos, info)
	}
	return infos, nil
}

// checkAdvisoriesHandled returns errOriginalInUse unless every dead-letter
// durable of the consumers has handled what was stored for it when the message
// settled (see settling).
func checkAdvisoriesHandled(ctx context.Context, es types.EventStream, stream string, consumers []string, state *settling) error {
	if len(consumers) == 0 {
		return nil
	}
	advisories, err := es.Stream(ctx, DeadLetterAdvisoryStream)
	if err != nil {
		return fmt.Errorf("failed to look up stream %s: %w", DeadLetterAdvisoryStream, err)
	}
	var durables []*jetstream.ConsumerInfo
	for _, name := range consumers {
		durable, err := advisories.Consumer(ctx, DeadLetterDurable(stream, name))
		if errors.Is(err, jetstream.ErrConsumerNotFound) {
			continue
		}
		if err != nil {
			return fmt.Errorf("failed to look up the dead-letter durable of consumer %s: %w", name, err)
		}
		durables = append(durables, durable.CachedInfo())
	}
	if len(durables) == 0 {
		return nil
	}
	if state == nil {
		return errOriginalInUse
	}
	if state.since.IsZero() {
		state.since = time.Now()
	}
	if !state.known {
		if time.Since(state.since) < deadLetterSettle {
			return errOriginalInUse
		}
		// The durables were read before this, so they are looked at again
		// at the next attempt, against this position.
		info, err := advisories.Info(ctx)
		if err != nil {
			return fmt.Errorf("failed to read the state of stream %s: %w", DeadLetterAdvisoryStream, err)
		}
		state.last, state.known = info.State.LastSeq, true
		return errOriginalInUse
	}
	for _, info := range durables {
		if !HandledUpTo(info, state.last) {
			return errOriginalInUse
		}
	}
	return nil
}

// HandledUpTo reports whether a consumer has acknowledged everything it
// receives up to a stream sequence. Its ack floor only moves with messages it
// receives, so one with nothing left has too.
func HandledUpTo(info *jetstream.ConsumerInfo, seq uint64) bool {
	return info.AckFloor.Stream >= seq || (info.NumPending == 0 && info.NumAckPending == 0)
}

// ConsumerNeedsMessage reports whether a consumer may still be delivered the
// message, or has not acknowledged it: its filter matches the subject and its
// ack floor is before the sequence. A consumer with nothing pending needs no
// message, wherever its floor is.
func ConsumerNeedsMessage(info *jetstream.ConsumerInfo, subject string, seq uint64) bool {
	return consumerReceives(info, subject) && info.AckFloor.Stream < seq && (info.NumPending > 0 || info.NumAckPending > 0)
}

// consumerReceives reports whether a consumer's filter matches the subject.
func consumerReceives(info *jetstream.ConsumerInfo, subject string) bool {
	filters := consumerFilters(info.Config)
	return len(filters) == 0 || slices.ContainsFunc(filters, func(filter string) bool { return SubjectCovers(filter, subject) })
}

// publishDeadLetter stores a copy of a message on the dead-letter subject and
// returns once it is acknowledged. created is when the message's stream was
// created. It returns errPayloadOmitted when only the headers could be stored.
func (lm *lifecycleManager) publishDeadLetter(ctx context.Context, es types.EventStream, record *ConsumerRecord, original *types.Msg, created time.Time, seq, deliveries uint64, reason string) error {
	// Before the first publish: once the message ID is known to the stream, a
	// retry is acknowledged as a duplicate although nothing was stored.
	if err := checkDeadLetterKept(ctx, es, record.DeadLetterSubject()); err != nil {
		return err
	}
	letter := &types.Msg{
		Subject: record.DeadLetterSubject(),
		Data:    original.Data,
		Header:  DeadLetterHeaders(record, original, created, seq, deliveries, reason),
	}
	ack, err := es.PublishMsg(ctx, letter)
	omitted := err != nil && IsTooLarge(err)
	if omitted && reason == types.DeadLetterReasonUndecodable && deliveries > 1 {
		// Recorded at the first delivery. A consumer without MaxDeliver would
		// otherwise store one more after every duplicate window.
		return errPayloadOmitted
	}
	if omitted {
		// The headers added do not fit. Retrying cannot change that.
		letter.Header = DeadLetterHeaders(record, &types.Msg{Subject: original.Subject}, created, seq, deliveries, reason)
		letter.Header.Set(types.HeaderDeadLetterPayloadOmitted, "true")
		letter.Data = nil
		ack, err = es.PublishMsg(ctx, letter)
	}
	if err != nil {
		return fmt.Errorf("failed to publish the dead letter to %s (a stream must store that subject): %w", letter.Subject, err)
	}
	if !ack.Duplicate() {
		record.DeadLettered.Add(1)
	}
	if omitted {
		return errPayloadOmitted
	}
	lm.logger.Info("Message dead-lettered",
		record.fields("stream_seq", seq, "reason", reason, "dead_letter_subject", letter.Subject, "dead_letter_stream", ack.Stream(), "dead_letter_seq", ack.Sequence())...)
	return nil
}

// checkDeadLetterKept returns an error when the stream that listens on the
// dead-letter subject would acknowledge a dead letter without keeping it: one
// with interest retention and no consumer that receives the subject. A subject
// without a stream is left to the publish, which fails.
func checkDeadLetterKept(ctx context.Context, es types.EventStream, subject string) error {
	store, ok := es.(SubjectHolderStore)
	if !ok {
		return nil
	}
	names, err := store.StreamNamesBySubject(ctx, subject)
	if err != nil {
		return fmt.Errorf("failed to look up the stream of dead-letter subject %s: %w", subject, err)
	}
	for _, name := range names {
		stream, err := es.Stream(ctx, name)
		if err != nil {
			return fmt.Errorf("failed to look up stream %s: %w", name, err)
		}
		if stream.CachedInfo().Config.Retention != jetstream.InterestPolicy {
			continue
		}
		consumers, err := otherConsumers(ctx, stream, "")
		if err != nil {
			return err
		}
		if !slices.ContainsFunc(consumers, func(info *jetstream.ConsumerInfo) bool { return consumerReceives(info, subject) }) {
			return fmt.Errorf("stream %s has interest retention and no consumer that receives %s, so it would not keep the dead letter: "+
				"create the consumer, or use a stream with limits or work-queue retention", name, subject)
		}
	}
	return nil
}

// streamMessageTooLarge is the JetStream error code for a message above the
// stream's MaxMsgSize.
const streamMessageTooLarge = 10054

// streamHeaderTooLarge is the one for headers above the server's 64 KiB.
const streamHeaderTooLarge = 10097

// IsTooLarge reports whether a publish failed because the message exceeds the
// server's maximum payload, the stream's maximum message size or the maximum
// size of the headers.
func IsTooLarge(err error) bool {
	return errors.Is(err, nats.ErrMaxPayload) || hasJetStreamCode(err, streamMessageTooLarge) || hasJetStreamCode(err, streamHeaderTooLarge)
}

// DeadLetterHeaders returns the headers of a dead letter: the original's,
// without those the server acts on, and the origin.
func DeadLetterHeaders(record *ConsumerRecord, original *types.Msg, created time.Time, seq, deliveries uint64, reason string) types.Header {
	header := make(types.Header, len(original.Header)+8)
	for key, values := range original.Header {
		if !strings.HasPrefix(strings.ToLower(key), "nats-") {
			header[key] = values
		}
	}
	if id := original.Header.Get(jetstream.MsgIDHeader); id != "" {
		header.Set(types.HeaderDeadLetterMsgID, id)
	}
	header.Set(types.HeaderDeadLetterStream, record.Stream)
	header.Set(types.HeaderDeadLetterConsumer, record.Consumer)
	header.Set(types.HeaderDeadLetterSequence, strconv.FormatUint(seq, 10))
	header.Set(types.HeaderDeadLetterDeliveries, strconv.FormatUint(deliveries, 10))
	header.Set(types.HeaderDeadLetterSubject, original.Subject)
	header.Set(types.HeaderDeadLetterReason, reason)
	header.Set(jetstream.MsgIDHeader, deadLetterMsgID(record, created, seq))
	return header
}

// deadLetterMsgID identifies a message for deduplication. The creation time of
// its stream is part of it: a stream that is deleted and created again (one in
// memory, at every restart) uses the same sequences for other messages.
func deadLetterMsgID(record *ConsumerRecord, created time.Time, seq uint64) string {
	return fmt.Sprintf("dead-letter.%s.%d.%d", record.target(), created.UnixNano(), seq)
}

// UndecodableMessageCarrier is implemented by the error a typed batch handler
// returns when it left messages out (helper.UndecodableError).
type UndecodableMessageCarrier interface {
	error
	UndecodableMessages() []*types.Msg
}

// TerminateUndecodable dead-letters and terminates the messages handlerErr says
// could not be unmarshaled, when the registration asks for it. The dead letter
// is stored first, because terminating removes the message from a work-queue
// or interest stream; when that fails the message is left to be redelivered.
func (lm *lifecycleManager) TerminateUndecodable(ctx context.Context, record *ConsumerRecord, handlerErr error) {
	if handlerErr == nil || record.DeadLetter == nil || !record.DeadLetter.TerminateUndecodable {
		return
	}
	var carrier UndecodableMessageCarrier
	if !errors.As(handlerErr, &carrier) {
		return
	}
	es, info, err := lm.streamInfo(ctx, record.Stream)
	if err != nil {
		lm.logger.Error("Failed to dead-letter undecodable messages; they are redelivered", record.fields("error", err)...)
		return
	}
	for _, msg := range carrier.UndecodableMessages() {
		if err := lm.terminateUndecodable(ctx, es, record, info, msg); err != nil {
			lm.logger.Error("Failed to dead-letter an undecodable message; it is redelivered", record.fields("error", err)...)
			if ctx.Err() != nil {
				return
			}
		}
	}
}

func (lm *lifecycleManager) streamInfo(ctx context.Context, name string) (types.EventStream, *jetstream.StreamInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, deadLetterTimeout)
	defer cancel()
	es, err := lm.eventBus.EventStream()
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get JetStream from EventBus: %w", err)
	}
	stream, err := es.Stream(ctx, name)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to look up stream %s: %w", name, err)
	}
	return es, stream.CachedInfo(), nil
}

func (lm *lifecycleManager) terminateUndecodable(ctx context.Context, es types.EventStream, record *ConsumerRecord, stream *jetstream.StreamInfo, msg *types.Msg) error {
	if msg == nil {
		return nil
	}
	jsMsg, ok := msg.NatsMsg.(jetstream.Msg)
	if !ok {
		return fmt.Errorf("not a JetStream message: %T", msg.NatsMsg)
	}
	md, err := jsMsg.Metadata()
	if err != nil {
		return fmt.Errorf("failed to read the message metadata: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, deadLetterTimeout)
	defer cancel()
	// The message as it was received, not as a middleware may have left it.
	original := eventbus.WrapJetStreamMsg(jsMsg)
	err = lm.publishDeadLetter(ctx, es, record, original, stream.Created, md.Sequence.Stream, md.NumDelivered, types.DeadLetterReasonUndecodable)
	// Terminating a message whose payload is in no dead letter would lose it,
	// except on a limits stream, which keeps it.
	if err != nil && (!errors.Is(err, errPayloadOmitted) || stream.Config.Retention != jetstream.LimitsPolicy) {
		return err
	}
	if err := jsMsg.TermWithReason(UndecodableTermReason); err != nil {
		return fmt.Errorf("failed to terminate message %d: %w", md.Sequence.Stream, err)
	}
	return nil
}

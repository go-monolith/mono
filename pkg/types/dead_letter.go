package types

// DeadLetterStreamName is the stream the framework stores dead letters in when
// DeadLetterConfig.Subject is empty. It is created on first use, without
// limits. Afterwards only its replicas are raised (WithJetStreamDefaultReplicas),
// so limits an operator sets on it stay. A stream consumer service or event
// stream consumer cannot be registered on it.
const DeadLetterStreamName = "MONO_DEAD_LETTERS"

// DeadLetterSubjectPrefix is the prefix of the default dead-letter subjects
// (see DeadLetterSubject).
const DeadLetterSubjectPrefix = "mono.dead-letter."

// Headers the framework sets on a dead letter. The original message's own
// headers are kept, except those starting with "Nats-", which would make the
// server act on the dead letter (deduplicate, schedule or expire it).
const (
	// HeaderDeadLetterStream is the stream the message was consumed from.
	HeaderDeadLetterStream = "Mono-Dead-Letter-Stream"

	// HeaderDeadLetterConsumer is the durable consumer that gave it up.
	HeaderDeadLetterConsumer = "Mono-Dead-Letter-Consumer"

	// HeaderDeadLetterSequence is its sequence in that stream.
	HeaderDeadLetterSequence = "Mono-Dead-Letter-Sequence"

	// HeaderDeadLetterDeliveries is how many times it was delivered.
	HeaderDeadLetterDeliveries = "Mono-Dead-Letter-Deliveries"

	// HeaderDeadLetterSubject is the subject it was published to.
	HeaderDeadLetterSubject = "Mono-Dead-Letter-Subject"

	// HeaderDeadLetterReason is DeadLetterReasonMaxDeliver or
	// DeadLetterReasonUndecodable.
	HeaderDeadLetterReason = "Mono-Dead-Letter-Reason"

	// HeaderDeadLetterMsgID is the original Nats-Msg-Id, when it had one.
	HeaderDeadLetterMsgID = "Mono-Dead-Letter-Msg-Id"

	// HeaderDeadLetterPayloadOmitted is "true" on a dead letter without the
	// payload and headers of the original, which was too large to be stored
	// together with the headers above. The original is then kept.
	HeaderDeadLetterPayloadOmitted = "Mono-Dead-Letter-Payload-Omitted"
)

const (
	// DeadLetterReasonMaxDeliver: the message was delivered MaxDeliver times
	// without being acknowledged.
	DeadLetterReasonMaxDeliver = "max-deliver"

	// DeadLetterReasonUndecodable: a typed handler could not unmarshal the
	// message (see DeadLetterConfig.TerminateUndecodable).
	DeadLetterReasonUndecodable = "undecodable"
)

// DeadLetterConfig keeps the messages a consumer gives up on: a message
// delivered MaxDeliver times without an acknowledgement is copied to a
// dead-letter subject, with headers that say where it came from
// (HeaderDeadLetterStream and the others).
//
// On a work-queue or interest stream, where the given-up message would
// otherwise stay for good, the original is deleted once the dead letter is
// stored; on an interest stream only after every other consumer of the stream
// is done with it. On a limits stream it is left to the stream's limits.
//
// A dead letter is stored at least once: a message ID derived from the
// stream, consumer and sequence makes a repeated publish within the
// dead-letter stream's duplicate window a no-op. It works across restarts and
// with several instances, which handle each given-up message once between
// them.
//
// A consumer without a MaxDeliver never gives up, so nothing but
// TerminateUndecodable produces a dead letter for it; an event stream consumer
// has none unless Consumer.MaxDeliver sets one. A message the handler
// terminates itself (Msg.Term) is not dead-lettered.
type DeadLetterConfig struct {
	// Subject is the subject dead letters are published to. When empty, it
	// is DeadLetterSubject(stream, consumer), stored in the framework's
	// stream DeadLetterStreamName. When set, a stream of the application must
	// store it (that of a stream consumer service that handles dead letters,
	// for example); until one does, publishing fails and is retried. So does a
	// stream with interest retention that no consumer reads the subject from:
	// it would not keep the dead letter. It must
	// be a subject without wildcards that the consumer does not itself
	// receive.
	Subject string `json:"subject,omitempty"`

	// TerminateUndecodable dead-letters a message that a typed batch handler
	// (helper.RegisterTypedStreamConsumerService and
	// helper.RegisterTypedEventStreamConsumer) cannot unmarshal at its first
	// delivery and then terminates it, instead of having it redelivered
	// until MaxDeliver. It has no effect on raw handlers and cron services.
	TerminateUndecodable bool `json:"terminate_undecodable,omitempty"`
}

// DeadLetterSubject returns the default dead-letter subject of a consumer:
// "mono.dead-letter.<stream>.<consumer>".
func DeadLetterSubject(stream, consumer string) string {
	return DeadLetterSubjectPrefix + stream + "." + consumer
}

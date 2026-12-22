package types

import "context"

// MaxBatchMessages is the most messages an atomic batch may have. It is the
// server's default limit; a server configured with a lower one rejects a batch
// above that with errors.ErrBatchTooLarge as well.
const MaxBatchMessages = 1000

// Headers of an atomic batch. The framework sets them; a message given to
// PublishBatch must not have them.
const (
	HeaderNatsBatchID       = "Nats-Batch-Id"
	HeaderNatsBatchSequence = "Nats-Batch-Sequence"
	HeaderNatsBatchCommit   = "Nats-Batch-Commit"
)

// BatchPublisher is implemented by the framework's EventBus. Use
// helper.PublishBatch for typed messages.
type BatchPublisher interface {
	// PublishBatch stores all messages in one JetStream stream, in order and
	// next to each other, or none of them. All their subjects must belong to
	// the same stream, which must have StreamConfig.AllowAtomicPublish.
	//
	// It returns once the batch is stored. On an error nothing is stored,
	// except when the outcome is not known: when ctx ends or the connection is
	// lost while the last message is acknowledged. Retry such a batch with the
	// same message IDs (Nats-Msg-Id) on its messages: if it was stored after
	// all, the retry fails with errors.ErrBatchDuplicate instead of storing it
	// twice. A ctx without a deadline is bounded by 10 seconds.
	//
	// Nothing is atomic with a database of the application.
	PublishBatch(ctx context.Context, msgs []*Msg) (BatchPubAck, error)
}

// BatchPubAck acknowledges a stored batch. Sequence is that of its last
// message, and those of the others are the Count-1 before it.
type BatchPubAck interface {
	MsgPubAck

	// Count is the number of messages stored.
	Count() int
}

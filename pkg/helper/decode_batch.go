package helper

import (
	stderrors "errors"
	"fmt"

	"github.com/go-monolith/mono/pkg/types"
)

// ErrUndecodableMessage is wrapped by the error a typed batch handler
// (RegisterTypedStreamConsumerService, RegisterTypedEventStreamConsumer, and
// the Register method of a typed stream consumer definition) returns when a
// message of the batch could not be unmarshaled and was left out.
var ErrUndecodableMessage = stderrors.New("failed to unmarshal message")

// UndecodableError is the error DecodeBatch returns. It wraps
// ErrUndecodableMessage and the first decoding failure, and carries the
// messages left out, which is how the framework finds them for
// types.DeadLetterConfig.TerminateUndecodable.
type UndecodableError struct {
	msgs         []*types.Msg
	total        int
	firstSubject string
	first        error
}

// Error implements error.
func (e *UndecodableError) Error() string {
	return fmt.Sprintf(
		"%v: %d of %d messages in the batch left out and not acknowledged (redelivered after AckWait, until MaxDeliver), first on subject %q: %v",
		ErrUndecodableMessage, len(e.msgs), e.total, e.firstSubject, e.first)
}

// Unwrap returns ErrUndecodableMessage and the first decoding failure.
func (e *UndecodableError) Unwrap() []error {
	return []error{ErrUndecodableMessage, e.first}
}

// UndecodableMessages returns the messages left out of the batch.
func (e *UndecodableError) UndecodableMessages() []*types.Msg {
	return e.msgs
}

// DecodeBatch decodes the messages of a batch with decode. It returns the
// payloads and the messages they came from, index-aligned (payloads[i] was
// decoded from decoded[i]), in the order of msgs, and an error wrapping
// ErrUndecodableMessage when at least one message was left out because decode
// failed for it; the error says how many and wraps the first failure.
//
// A message that cannot be decoded must not cost the others of its batch:
// they would be redelivered with it and, with a MaxDeliver, given up on with
// it, so one malformed message published to the subject would make its
// neighbours undeliverable. The message left out is not acknowledged,
// terminated or otherwise touched: the server redelivers it after AckWait,
// until the consumer's MaxDeliver, and it stays in the stream. Terminating it
// would remove it from a work-queue or interest stream, which is not the
// helper's decision; types.DeadLetterConfig.TerminateUndecodable asks the
// framework to dead-letter and terminate it, using the *UndecodableError
// returned here, and a handler can also work on the raw messages.
func DecodeBatch[T any](msgs []*types.Msg, decode func(*types.Msg) (T, error)) ([]T, []*types.Msg, error) {
	payloads := make([]T, 0, len(msgs))
	decoded := make([]*types.Msg, 0, len(msgs))
	var undecodable UndecodableError
	for _, msg := range msgs {
		payload, err := decode(msg)
		if err != nil {
			if undecodable.first == nil {
				undecodable.first = err
				if msg != nil {
					undecodable.firstSubject = msg.Subject
				}
			}
			undecodable.msgs = append(undecodable.msgs, msg)
			continue
		}
		payloads = append(payloads, payload)
		decoded = append(decoded, msg)
	}
	if undecodable.first == nil {
		return payloads, decoded, nil
	}
	undecodable.total = len(msgs)
	return payloads, decoded, &undecodable
}

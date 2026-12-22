package types

import (
	"context"
	"strings"
	"time"
)

// DelayedSubjectPrefix is the prefix of the subjects on which the server keeps
// the delayed messages of stream consumer services until they are due (see
// DelayedSubject). It is outside services.<module>.<service>, all of which a
// stream consumer service receives by default.
const DelayedSubjectPrefix = "mono.delayed."

// DelayedSubject returns the subject that holds the delayed message id of a
// service: "mono.delayed.<module>.<service>.<id>". An id of "*" gives the
// pattern for all of them.
func DelayedSubject(moduleName, serviceName, id string) string {
	return DelayedSubjectPrefix + moduleName + "." + serviceName + "." + id
}

// DelayedID returns the id of the delayed publish that msg comes from, and
// whether it was published with a delay at all.
func DelayedID(msg *Msg) (string, bool) {
	if msg == nil {
		return "", false
	}
	subject, ok := strings.CutPrefix(msg.Header.Get(HeaderNatsScheduler), DelayedSubjectPrefix)
	if !ok {
		return "", false
	}
	return subject[strings.LastIndexByte(subject, '.')+1:], true
}

// DelayedPublisher is implemented by the StreamConsumerServiceClient of the
// framework. The service must be registered with
// StreamConsumerConfig.DelayedPublish; both methods return an error wrapping
// errors.ErrDelayedPublishNotEnabled otherwise.
type DelayedPublisher interface {
	// PublishDelayed stores msg on the server, which publishes it to the
	// service at the given time, or at once when that has passed. The
	// acknowledgement is that of the stored schedule.
	//
	// id identifies the delayed message for CancelDelayed. It may contain
	// letters, digits, "-" and "_". One that is still waiting under the same
	// id is replaced.
	PublishDelayed(ctx context.Context, msg *Msg, at time.Time, id string) (MsgPubAck, error)

	// CancelDelayed removes a delayed message that is not due yet. It returns
	// an error wrapping errors.ErrDelayedMessageNotFound when there is none:
	// it was delivered, cancelled or never published. One that falls due
	// while it is being cancelled may still be delivered.
	CancelDelayed(ctx context.Context, id string) error
}

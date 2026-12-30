package types

import "time"

// StreamConsumerStats is a snapshot of one pull consumer the framework runs: a
// stream consumer service, an event stream consumer or a cron service. The
// first group is read from the server and covers all instances of the
// application; the counters are those of this instance since Start.
type StreamConsumerStats struct {
	// Kind is "stream_consumer", "event_stream_consumer" or "cron".
	Kind string `json:"kind"`
	// Module is the consuming module.
	Module string `json:"module"`
	// Name is the service name, or "<event module>.<event>" for an event
	// stream consumer.
	Name string `json:"name"`
	// Stream and Consumer name the stream and the durable consumer.
	Stream   string `json:"stream"`
	Consumer string `json:"consumer"`

	// Error says why the server's part could not be read; its fields are then
	// zero and mean nothing. Empty when it was read.
	Error string `json:"error,omitempty"`
	// Gone is true when the server answered that the consumer or its stream
	// does not exist: this instance consumes nothing from it.
	Gone bool `json:"gone"`

	// NumPending is the number of stored messages not delivered yet: how far
	// the consumer is behind.
	NumPending uint64 `json:"num_pending"`
	// NumAckPending is the number of messages delivered and not acknowledged.
	NumAckPending int `json:"num_ack_pending"`
	// NumRedelivered is the number of messages that were delivered more than
	// once and not acknowledged. It includes those given up after MaxDeliver
	// for as long as the stream stores them, so on a limits stream it does not
	// return to zero; alert on GivenUp instead.
	NumRedelivered int `json:"num_redelivered"`
	// NumWaiting is the number of pull requests waiting for messages.
	NumWaiting int `json:"num_waiting"`
	// DeliveredStreamSeq is the stream sequence delivered last, and
	// AckFloorStreamSeq the one up to which everything is acknowledged or
	// given up.
	DeliveredStreamSeq uint64 `json:"delivered_stream_seq"`
	AckFloorStreamSeq  uint64 `json:"ack_floor_stream_seq"`
	// Paused is true while delivery is paused, for PauseRemaining more.
	Paused         bool          `json:"paused"`
	PauseRemaining time.Duration `json:"pause_remaining,omitempty"`

	// PinnedClientID identifies the active client of a consumer with
	// DeliveryPinned; empty while there is none. Active is true when that is
	// this instance.
	PinnedClientID string `json:"pinned_client_id,omitempty"`
	Active         bool   `json:"active,omitempty"`

	// HandlerErrors is the number of handler calls that returned an error or
	// panicked; HandlerPanics is the number that panicked. A call handles a
	// batch, except for cron.
	HandlerErrors int64 `json:"handler_errors"`
	HandlerPanics int64 `json:"handler_panics"`
	// Undecodable is the number of deliveries a typed handler left out
	// because the message could not be unmarshaled. The call is also counted
	// in HandlerErrors.
	Undecodable int64 `json:"undecodable"`
	// FetchFailures is the number of failed fetches.
	FetchFailures int64 `json:"fetch_failures"`
	// GivenUp and Terminated are the numbers of messages the server will not
	// deliver again: after MaxDeliver deliveries, and because they were
	// terminated. With several instances each is counted by one of them, and
	// one that happens while no instance runs is not counted.
	GivenUp    int64 `json:"given_up"`
	Terminated int64 `json:"terminated"`
	// Deleted is the number of messages that the server found deleted from
	// the stream while they were waiting for an acknowledgement. After a
	// server of a cluster restarted this is mostly a message that was handled
	// and acknowledged; otherwise a purge or a stream limit deleted it. Such a
	// message is not counted in Terminated. Counted like GivenUp.
	Deleted int64 `json:"deleted"`
	// DeadLettered is the number of dead letters stored (see
	// DeadLetterConfig).
	DeadLettered int64 `json:"dead_lettered"`
}

// StreamHealth is a snapshot of one stream the application's pull consumers
// read from, as the server reports it.
type StreamHealth struct {
	// Name is the stream name.
	Name string `json:"name"`

	// Error says why the stream could not be read; the other fields are then
	// zero and mean nothing. Empty when it was read.
	Error string `json:"error,omitempty"`

	// Msgs and Bytes are what the stream stores, and Consumers the number of
	// consumers it has.
	Msgs      uint64 `json:"msgs"`
	Bytes     uint64 `json:"bytes"`
	Consumers int    `json:"consumers"`

	// LostMsgs and LostBytes are what the server found missing from its
	// storage. Anything but zero is data loss.
	LostMsgs  int    `json:"lost_msgs"`
	LostBytes uint64 `json:"lost_bytes"`

	// Leader is the server that leads the stream in a cluster, empty while
	// there is none. Replicas are the other servers holding it.
	Leader   string                `json:"leader,omitempty"`
	Replicas []StreamReplicaHealth `json:"replicas,omitempty"`
	// Moving is true while the server scales or moves the stream. It is
	// reported by nats-server 2.15 and later.
	Moving bool `json:"moving"`

	// Sources are the streams it mirrors or sources from.
	Sources []StreamSourceHealth `json:"sources,omitempty"`
}

// StreamReplicaHealth is the state of one follower of a stream.
type StreamReplicaHealth struct {
	// Name is the server name.
	Name string `json:"name"`
	// Current is true when it is up to date, and Offline when the leader
	// considers it unreachable.
	Current bool `json:"current"`
	Offline bool `json:"offline"`
	// Lag is how many operations it is behind.
	Lag uint64 `json:"lag"`
	// Active is the time since it was last heard from.
	Active time.Duration `json:"active"`
}

// StreamSourceHealth is the state of one mirror or source of a stream.
type StreamSourceHealth struct {
	// Name is the origin stream, and Mirror whether it is mirrored rather
	// than sourced.
	Name   string `json:"name"`
	Mirror bool   `json:"mirror"`
	// Lag is how many messages are not copied yet.
	Lag uint64 `json:"lag"`
	// Active is the time since the origin was last heard from; -1 when there
	// was no contact.
	Active time.Duration `json:"active"`
	// Error is why it cannot be copied from; empty when it can.
	Error string `json:"error,omitempty"`
}

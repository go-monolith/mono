package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/go-monolith/mono/internal/eventbus"
	"github.com/go-monolith/mono/internal/jsprotect"
	"github.com/go-monolith/mono/pkg/types"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// JetStream in a cluster is not usable the moment the embedded server is: the
// meta group has no leader until a quorum of the servers is routed, a
// replicated stream or consumer can only be updated once its replicas are
// current, and a server that restarted has to catch up first. Servers that
// start together (a Kubernetes StatefulSet) would otherwise fail their first
// JetStream call, roll back and restart, each restart tearing down the routes
// the others were waiting for. Start therefore waits for JetStream before it
// starts plugins and modules, and retries every JetStream setup step while it
// fails with an error that clears by itself, each bounded by the JetStream
// ready timeout (types.DefaultJetStreamReadyTimeout unless configured).

// jetStreamRetryMinBackoff and jetStreamRetryMaxBackoff bound the wait between
// two attempts of a retried JetStream step; the wait doubles from the first to
// the second.
const (
	jetStreamRetryMinBackoff = 250 * time.Millisecond
	jetStreamRetryMaxBackoff = 2 * time.Second
	// jetStreamWaitLogInterval is how often a step still waiting is logged.
	jetStreamWaitLogInterval = 10 * time.Second
	// jetStreamAttemptTimeout bounds one attempt of a retried step. Without it
	// a JetStream request inherits the whole retry budget as its deadline: a
	// request sent while the cluster has no leader gets no answer and would
	// wait out the budget instead of being retried once the leader is there.
	jetStreamAttemptTimeout = 15 * time.Second
	// writtenStreamTimeout bounds how long a stream that a setup step has just
	// written may be reported as missing (see retryStreamSetup).
	writtenStreamTimeout = 15 * time.Second
	// jetStreamProbeTimeout bounds one readiness probe (a single request).
	jetStreamProbeTimeout = 2 * time.Second
)

// jetStreamReadiness reports whether JetStream answers. The framework's
// JetStream wrapper implements it; an EventStream without it (a test double)
// is treated as always ready.
type jetStreamReadiness interface {
	Ready(ctx context.Context) error
}

// consumerProtector runs a jsprotect pass. The framework's JetStream wrapper
// implements it; without it (a test double) nothing is protected.
type consumerProtector interface {
	ProtectConsumers(ctx context.Context, d time.Duration) (protected int, complete bool)
}

// The framework's JetStream wrapper must keep implementing both; otherwise the
// wait and the protection would silently switch themselves off.
var (
	_ jetStreamReadiness = (*eventbus.NatsJetStream)(nil)
	_ consumerProtector  = (*eventbus.NatsJetStream)(nil)
)

// eventStream returns the event bus's JetStream access, or false when
// JetStream is not enabled.
func (lm *lifecycleManager) eventStream() (types.EventStream, bool) {
	if lm.eventBus == nil {
		return nil, false
	}
	es, err := lm.eventBus.EventStream()
	if err != nil || es == nil {
		return nil, false
	}
	return es, true
}

// waitForJetStream waits until JetStream answers, retrying while it is not
// available yet. It reports whether JetStream is enabled: without it (the
// event bus has no JetStream access, or the server answers "JetStream not
// enabled") it returns false at once.
func (lm *lifecycleManager) waitForJetStream(ctx context.Context) (bool, error) {
	es, ok := lm.eventStream()
	if !ok {
		return false, nil
	}
	ready, ok := es.(jetStreamReadiness)
	if !ok {
		return true, nil
	}
	// A request sent while the routes are being set up can be lost, so a
	// stateless server waits for them first.
	stateless := lm.settleRoutes != nil
	settled := stateless && lm.settleRoutes(ctx)
	err := lm.retryJetStream(ctx, "wait for JetStream", func(ctx context.Context) error {
		// One request, answered at once when a leader exists: probe often.
		probeCtx, cancel := context.WithTimeout(ctx, jetStreamProbeTimeout)
		defer cancel()
		err := ready.Ready(probeCtx)
		// The server of a stateless application has no JetStream of its own.
		// Until its first route is up nobody answers, which nats.go reports
		// as "not enabled": wait for the cluster instead of going on without.
		if stateless && isJetStreamNotEnabled(err) {
			return nats.ErrNoResponders
		}
		return err
	})
	switch {
	case err == nil:
		if stateless && !settled {
			// The cluster came up later, and its answer proves one route only.
			lm.settleRoutes(ctx)
		}
		return true, nil
	case isJetStreamNotEnabled(err):
		return false, nil
	case ctx.Err() != nil: // the caller gave up
		return false, fmt.Errorf("stopped waiting for JetStream: %w (last answer: %w)", ctx.Err(), err)
	case stateless && errors.Is(err, nats.ErrNoResponders):
		return false, fmt.Errorf("JetStream is not available: no server of the cluster answers for it. This application is stateless "+
			"(WithNATSStateless, MONO_NATS_STATELESS) and needs others that store the data: check the routes, and that not every application is stateless: %w", err)
	case stateless && isTransientJetStreamError(err):
		// Storing servers without a leader do not answer at first, and say
		// "temporarily unavailable" (10008) some seconds later.
		return false, fmt.Errorf("JetStream is not available: the servers of the cluster that store the data have no leader. "+
			"Either there is only one of them, and a single main application cannot form a JetStream cluster: run it without WithNATSClustering, "+
			"and connect this application to it as a client with MONO_NATS_URL instead of MONO_NATS_STATELESS (WithNATSStateless). "+
			"Or most of them are down or unreachable: check them and the routes: %w", err)
	default:
		return false, fmt.Errorf("JetStream is not available: %w", err)
	}
}

// isJetStreamNotEnabled reports whether err says JetStream is not enabled on
// the server or for the account.
func isJetStreamNotEnabled(err error) bool {
	if errors.Is(err, jetstream.ErrJetStreamNotEnabled) || errors.Is(err, jetstream.ErrJetStreamNotEnabledForAccount) {
		return true
	}
	var apiErr *jetstream.APIError
	return errors.As(err, &apiErr) &&
		(apiErr.ErrorCode == jetstream.JSErrCodeJetStreamNotEnabled || apiErr.ErrorCode == jetstream.JSErrCodeJetStreamNotEnabledForAccount)
}

// protectNonDurableConsumers sweeps, before plugins and modules start, every
// consumer the server may still delete for inactivity and extends its
// threshold (see package jsprotect). The embedded server's manager did a first
// pass right after the server started and was stopped when Start began; this
// sweep covers consumers whose leaders were elected only once the cluster had
// quorum. It runs right after the JetStream wait, retries passes that could
// not check everything for at most the JetStream ready timeout, and is
// finished before the setup converts the framework's consumers to durables.
//
// Best effort: a failure is logged and the start goes on.
func (lm *lifecycleManager) protectNonDurableConsumers(ctx context.Context) {
	es, ok := lm.eventStream()
	if !ok {
		return
	}
	protector, ok := es.(consumerProtector)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, lm.jetStreamReadyTimeout())
	defer cancel()

	total := 0
	backoff := jetStreamRetryMinBackoff
	for {
		passCtx, cancelPass := context.WithTimeout(ctx, jetStreamAttemptTimeout)
		protected, complete := protector.ProtectConsumers(passCtx, jsprotect.Threshold)
		cancelPass()
		total += protected
		if complete {
			break
		}
		if !sleepCtx(ctx, backoff) {
			lm.logger.Warn("Could not check every JetStream consumer for an inactivity threshold; " +
				"a non-durable consumer may be deleted by the server before it is set up")
			break
		}
		backoff = min(backoff*2, jetStreamRetryMaxBackoff)
	}
	if total > 0 {
		lm.logger.Info("Protected non-durable consumers until they are set up",
			"count", total, "inactive_threshold", jsprotect.Threshold)
	}
}

// retryJetStream runs step until it succeeds, retrying while it fails with an
// error isTransientJetStreamError accepts, for at most the JetStream ready
// timeout. Any other error, or the end of ctx, ends it at once. Each attempt
// receives a context bounded by jetStreamAttemptTimeout and by the overall
// timeout. what names the step in logs and errors.
func (lm *lifecycleManager) retryJetStream(ctx context.Context, what string, step func(context.Context) error) error {
	return lm.retryJetStreamIf(ctx, what, isTransientJetStreamError, step)
}

// retryStreamSetup is retryJetStream for a step that writes a stream and then
// uses it. While a cluster forms, a lookup right after the write can be
// answered with "stream not found". The step is then run again, which writes
// the stream again, for at most writtenStreamTimeout after the first such
// answer. Elsewhere a missing stream is no transient error.
func (lm *lifecycleManager) retryStreamSetup(ctx context.Context, what string, step func(context.Context) error) error {
	var missingSince time.Time
	return lm.retryJetStreamIf(ctx, what, func(err error) bool {
		if !errors.Is(err, jetstream.ErrStreamNotFound) {
			return isTransientJetStreamError(err)
		}
		if missingSince.IsZero() {
			missingSince = time.Now()
		}
		return time.Since(missingSince) < writtenStreamTimeout
	}, step)
}

// retryJetStreamIf is retryJetStream with the errors to retry chosen by
// retryable.
func (lm *lifecycleManager) retryJetStreamIf(ctx context.Context, what string, retryable func(error) bool, step func(context.Context) error) error {
	budget := lm.jetStreamReadyTimeout()
	stepCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()

	start := time.Now()
	lastLog := time.Time{}
	backoff := jetStreamRetryMinBackoff
	for attempt := 1; ; attempt++ {
		attemptCtx, cancelAttempt := context.WithTimeout(stepCtx, jetStreamAttemptTimeout)
		err := step(attemptCtx)
		cancelAttempt()
		if err == nil {
			if attempt > 1 {
				lm.logger.Info("JetStream step succeeded after waiting",
					"step", what, "attempts", attempt, "waited", time.Since(start).Round(time.Millisecond).String())
			}
			return nil
		}
		if ctx.Err() != nil || !retryable(err) {
			return err
		}
		if stepCtx.Err() != nil {
			return fmt.Errorf("%s: still failing after %s (WithJetStreamReadyTimeout): %w", what, budget, err)
		}
		if time.Since(lastLog) >= jetStreamWaitLogInterval {
			lastLog = time.Now()
			fields := []any{"step", what, "attempt", attempt, "waited", time.Since(start).Round(time.Millisecond).String(), "reason", err}
			if hasJetStreamCode(err, 10005) {
				// Retried because the servers may not all be known yet, but a
				// replica count above the number of servers never succeeds.
				fields = append(fields, "hint", "no suitable peers: check that Replicas (WithJetStreamDefaultReplicas, "+
					"CronServiceConfig.Replicas, StreamConfig.Replicas) does not exceed the number of servers")
			}
			lm.logger.Info("Waiting for JetStream", fields...)
		}
		select {
		case <-stepCtx.Done():
			if ctx.Err() != nil {
				return err
			}
			return fmt.Errorf("%s: still failing after %s (WithJetStreamReadyTimeout): %w", what, budget, err)
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, jetStreamRetryMaxBackoff)
	}
}

// schedulePatternInvalid is the JetStream API error code of a schedule the server
// does not understand (JSMessageSchedulesPatternInvalidErr).
const schedulePatternInvalid = 10189

// transientJetStreamCodes are the JetStream API error codes that clear by
// themselves while a cluster forms or a server catches up.
var transientJetStreamCodes = map[jetstream.ErrorCode]bool{
	10004: true, // JSClusterIncompleteErr: incomplete results
	10005: true, // JSClusterNoPeersErr: no suitable peers for placement (peers not known yet)
	10008: true, // JSClusterNotAvailErr: JetStream system temporarily unavailable
	10118: true, // JSStreamOfflineErr: offline while its leader recovers
	10119: true, // JSConsumerOfflineErr
	// Not 10194/10195 (offline with a reason): the reason is an unsupported
	// configuration or API level, or a decoding error, which do not clear.
}

// hasJetStreamCode reports whether err carries the JetStream API error code.
func hasJetStreamCode(err error, code jetstream.ErrorCode) bool {
	var apiErr *jetstream.APIError
	return errors.As(err, &apiErr) && apiErr.ErrorCode == code
}

// isTransientJetStreamError reports whether a JetStream call may succeed when
// retried: it timed out or found no responder (no leader yet), or JetStream
// reported itself temporarily unavailable. A timeout counts only for the call
// itself; the caller checks whether its own context ended.
func isTransientJetStreamError(err error) bool {
	if errors.Is(err, nats.ErrTimeout) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, nats.ErrNoResponders) ||
		errors.Is(err, jetstream.ErrNoStreamResponse) {
		return true
	}
	var apiErr *jetstream.APIError
	if errors.As(err, &apiErr) {
		return transientJetStreamCodes[apiErr.ErrorCode]
	}
	return false
}

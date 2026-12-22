package lifecycle

import (
	"context"
	"fmt"
	"maps"
	"sort"
	"time"

	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

// StopAbandonGrace is how long after its context ended a Stop is still
// waited for. A Stop that honours its context returns at that moment, with
// the context's error or its own; the grace lets that result be reported
// instead of the Stop being taken for one that hangs.
const StopAbandonGrace = 250 * time.Millisecond

// StopMinBudget is the time the Stops called after their context had already
// ended share: one Stop that used up the shutdown's time (or a caller that
// passes a cancelled context) must not leave the Stops after it a quarter of
// a second each. A Stop that ignores its context but finishes in a moment
// then still runs to its end, in order, as it did before Stops were bounded;
// one that honours its context returns at once.
//
// It is one budget for a whole stop or rollback, not one per Stop, and it is
// shorter than the time the application's Stop waits for the rollback of a
// start it aborted (AbortGrace, 2s): a single Stop that does not return must
// not outlast that wait, or the server is stopped under the stops after it.
// Once it is used up, each further Stop has StopAbandonGrace.
const StopMinBudget = time.Second

// ResetStopBudget makes the whole StopMinBudget available again. Called when
// a stop or a start (whose rollback stops what it started) begins.
func (lm *lifecycleManager) ResetStopBudget() {
	lm.mu.Lock()
	lm.stopOvertime = 0
	lm.mu.Unlock()
}

// stopWaitAfterContext returns how long a Stop is waited for once its
// context has ended: StopAbandonGrace when it ended while the Stop ran, and
// what is left of StopMinBudget, but at least StopAbandonGrace, when it had
// ended before the Stop was called.
func (lm *lifecycleManager) stopWaitAfterContext(endedOnEntry bool) time.Duration {
	if !endedOnEntry {
		return StopAbandonGrace
	}
	lm.mu.RLock()
	budget, used := lm.stopMinBudget, lm.stopOvertime
	lm.mu.RUnlock()
	if budget <= 0 {
		budget = StopMinBudget
	}
	return max(budget-used, StopAbandonGrace)
}

// chargeStopBudget takes the time a Stop called with an ended context was
// waited for off the budget the stops after it share.
func (lm *lifecycleManager) chargeStopBudget(d time.Duration) {
	lm.mu.Lock()
	lm.stopOvertime += d
	lm.mu.Unlock()
}

// RunStop calls stop, the Stop of a module, middleware module or plugin
// (kind) named name, and waits for it until ctx ends and StopAbandonGrace
// has passed (what is left of StopMinBudget when ctx had ended before the
// call). A Stop that has not returned by then is abandoned: it is left
// running in its goroutine, and RunStop returns an error wrapping
// errors.ErrStopAbandoned, so that the shutdown goes on to the modules after
// it and to the NATS server. Before, one Stop that ignored its context held
// the whole shutdown for as long as it liked, with the application in the
// stopping state and the server never stopped.
//
// A context that never ends gives no bound: the callers pass the Stop
// context, which the framework bounds by ShutdownTimeout, or the rollback
// context (see RollbackContext).
//
// A panic of stop is recovered and returned as panicValue, for the caller to
// wrap as it does for its kind. An abandoned Stop is counted until it
// returns (see AbandonedStops), which is logged.
func (lm *lifecycleManager) RunStop(ctx context.Context, kind, name string, stop func(context.Context) error) (panicValue any, err error) {
	return lm.RunStopThen(ctx, kind, name, stop, nil)
}

// RunStopThen is RunStop with a function that is called when a Stop that was
// abandoned has returned after all (nil: none).
func (lm *lifecycleManager) RunStopThen(ctx context.Context, kind, name string, stop func(context.Context) error, afterAbandoned func()) (panicValue any, err error) {
	return lm.runBounded(ctx, "Stop", kind, name, stop, afterAbandoned)
}

// runStopHooks passes event (module.stopping or module.stopped) through the
// middleware chain, like Chain.RunModuleLifecycle, with each hook bounded as a
// Stop is (see RunStop): a hook that ignored its context held the whole
// shutdown, before the module's own Stop had even been called.
//
// A hook that is abandoned is left running and the next middleware gets the
// event as it was before it. The middleware is then passed over until that
// hook returns: its hooks are called one after the other, and it would cost
// every module after this one the same wait. The Metadata map is copied for
// each hook, so that an abandoned one does not write to a map in use.
//
// A panic of a hook is recovered. The errors returned name the middleware;
// they are logged here.
func (lm *lifecycleManager) runStopHooks(ctx context.Context, event types.ModuleLifecycleEvent) []error {
	const kind = "middleware module"
	var errs []error
	for _, mw := range lm.middlewareChain.Middlewares() {
		name := mw.Name()
		if lm.isAbandoned(kind, name) {
			lm.logger.Warn("Middleware hook skipped: an earlier one was abandoned and is still running",
				"middleware", name, "event", string(event.Type), "module", event.ModuleName)
			continue
		}
		in := event
		in.Metadata = maps.Clone(event.Metadata)
		// Buffered: an abandoned hook that returns later leaves its event
		// here for nobody.
		result := make(chan types.ModuleLifecycleEvent, 1)
		panicValue, err := lm.runBounded(ctx, string(event.Type)+" hook", kind, name, func(ctx context.Context) error {
			result <- mw.OnModuleLifecycle(ctx, in)
			return nil
		}, nil)
		if panicValue != nil {
			err = monoerrors.WrapModulePanic(name, string(event.Type)+" hook", panicValue)
		}
		if err != nil {
			lm.logger.Error("Middleware hook failed while stopping a module",
				"middleware", name, "event", string(event.Type), "module", event.ModuleName, "error", err)
			errs = append(errs, err)
			continue
		}
		select {
		case event = <-result:
		default: // the hook ended its goroutine without returning (runtime.Goexit)
		}
	}
	return errs
}

// isAbandoned reports whether a call of kind and name was abandoned and has
// not returned yet.
func (lm *lifecycleManager) isAbandoned(kind, name string) bool {
	lm.mu.RLock()
	defer lm.mu.RUnlock()
	return lm.abandonedStops[kind+" "+name] > 0
}

// runBounded is RunStopThen for any call made while stopping; what names the
// call in the error and the log ("Stop", or the event of a hook).
func (lm *lifecycleManager) runBounded(ctx context.Context, what, kind, name string, stop func(context.Context) error, afterAbandoned func()) (panicValue any, err error) {
	type outcome struct {
		err        error
		panicValue any
	}
	done := make(chan outcome, 1)
	started := time.Now()
	endedOnEntry := ctx.Err() != nil
	wait := lm.stopWaitAfterContext(endedOnEntry)
	if endedOnEntry {
		defer func() { lm.chargeStopBudget(time.Since(started)) }()
	}
	go func() {
		var out outcome
		defer func() {
			if r := recover(); r != nil {
				out.panicValue = r
			}
			done <- out
		}()
		out.err = stop(ctx)
	}()

	select {
	case out := <-done:
		return out.panicValue, out.err
	case <-ctx.Done():
	}
	grace := time.NewTimer(wait)
	defer grace.Stop()
	select {
	case out := <-done:
		return out.panicValue, out.err
	case <-grace.C:
	}

	key := kind + " " + name
	lm.mu.Lock()
	if lm.abandonedStops == nil {
		lm.abandonedStops = make(map[string]int)
	}
	lm.abandonedStops[key]++
	lm.mu.Unlock()
	go func() {
		out := <-done
		lm.logger.Warn("A "+what+" that was abandoned has returned",
			"kind", kind, "name", name, "after", time.Since(started), "error", out.err, "panic", out.panicValue)
		// Before the Stop stops counting as abandoned: Start is refused
		// until then, so it cannot start the middleware again between the
		// return and the bookkeeping of what it is owed (it would then get
		// a second final Stop).
		if afterAbandoned != nil {
			afterAbandoned()
		}
		lm.mu.Lock()
		if lm.abandonedStops[key]--; lm.abandonedStops[key] <= 0 {
			delete(lm.abandonedStops, key)
		}
		lm.mu.Unlock()
	}()
	return nil, fmt.Errorf("%w: %s of %s did not return within %v after its context ended (%v) and is left running",
		monoerrors.ErrStopAbandoned, what, key, wait, context.Cause(ctx))
}

// AbandonedStops returns the modules, middleware modules and plugins whose
// Stop was abandoned (see RunStop) and has not returned yet, and the
// middleware modules with such a lifecycle hook (see runStopHooks), as "<kind>
// <name>", sorted.
func (lm *lifecycleManager) AbandonedStops() []string {
	lm.mu.RLock()
	defer lm.mu.RUnlock()
	names := make([]string, 0, len(lm.abandonedStops))
	for name := range lm.abandonedStops {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

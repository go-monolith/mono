package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"runtime/debug"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-monolith/mono/internal/boundary"
	"github.com/go-monolith/mono/internal/container"
	"github.com/go-monolith/mono/internal/eventbus"
	"github.com/go-monolith/mono/internal/middleware"
	"github.com/go-monolith/mono/internal/registry"
	"github.com/go-monolith/mono/internal/workerpool"
	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// lifecycleManager implements LifecycleManager interface
type lifecycleManager struct {
	mu                         sync.RWMutex
	registry                   registry.ModuleRegistry
	pluginRegistry             registry.PluginRegistry
	eventBus                   types.EventBus
	jetStreamEnabled           bool                // Set by Start once the JetStream wait has answered
	eventRegistry              types.EventRegistry // Event registry for event definitions and consumers
	logger                     types.Logger
	middlewareChain            *middleware.Chain
	containers                 map[string]types.ServiceContainer
	pluginContainers           map[string]types.ServiceContainer // containers by plugin alias
	subscriptions              map[string][]types.Subscription
	shutdownCh                 chan struct{}
	shutdownOnce               sync.Once
	runtimeCtx                 context.Context
	cancelRuntime              context.CancelFunc
	fetchCtx                   context.Context               // parent of every fetch loop; cancelled first at shutdown, before the runtime context
	cancelFetch                context.CancelFunc            // cancels fetchCtx
	inFlightHandlers           atomic.Int32                  // handlers of fetch loops (stream, event stream, cron) currently running
	drainTimeout               time.Duration                 // Stop's budget for draining and in-flight handlers (0 = default)
	deadlineSkew               time.Duration                 // clock skew tolerated on request deadlines (0 = default)
	jsReadyTimeout             time.Duration                 // JetStream wait and setup retry budget (0 = default)
	jsDefaultReplicas          int                           // replicas of framework-created streams left at 0 (0 = 1)
	streamConsumers            map[string]context.CancelFunc // cancel funcs for stream consumer fetch loops
	streamPlan                 *StreamPlan                   // registrations per stream of this start (see NewStreamPlan); nil plans nothing
	queueGroupOptimisticWindow time.Duration                 // Optimistic publish window for queue groups
	defaultServiceConcurrency  int                           // MaxConcurrency for subscriptions that leave it at 0 (0 = built-in default)
	pools                      map[string][]*workerpool.Pool // worker pools of request-reply, queue group and event consumer subscriptions, by module
	subRecords                 []*subscriptionRecord         // every pooled subscription with its pool and counters, for SubscriptionStats
	consumerRecords            []*ConsumerRecord             // every pull consumer with its counters
	statsLogInterval           time.Duration                 // period of the Debug stats log (0 = off)
	serviceDiscovery           *types.ServiceDiscoveryConfig // NATS services protocol responders (nil = off)
	settleRoutes               func(context.Context) bool    // set when JetStream is on other servers of the cluster (stateless)
	selection                  types.ModuleSelection         // the modules this process runs (zero: all)
	strictBoundaries           bool                          // reject boundary violations instead of recording them
	boundaries                 map[string]*boundary.Recorder // boundary observations by module, for ModuleBoundaries
	moduleBuses                map[string]types.EventBus     // the scoped event bus handed to each module
	cronProgressInterval       time.Duration                 // interval of the in-progress signal of a running cron handler (0 = default)
	abandonedStops             map[string]int                // Stops given up on that have not returned yet, by "<kind> <name>" (see RunStop)
	cancelRouters              context.CancelFunc            // ends the channel routers of the current start (nil: none running)
	stopMinBudget              time.Duration                 // time the Stops called with an ended context share (0 = StopMinBudget)
	stopOvertime               time.Duration                 // how much of it the current stop or rollback has used
	rolledBack                 []types.MiddlewareModule      // middleware stopped by RollbackStart and not started again: their final Stop is owed
	finalStopsGiven            bool                          // StopRolledBackMiddleware ran since the last Start: a rollback that returns now is stopped at once
}

// EventRegistryCheckpointer is the optional capability of an event registry
// to be put back as it was when a Start that failed began (see Start). The
// framework's registry has it; a test double without it is left as it is.
type EventRegistryCheckpointer interface {
	// Checkpoint records the registry and returns the function that
	// restores it.
	Checkpoint() (restore func())
}

// subscriptionRecord ties a framework-managed subscription to the worker pool
// and the counters behind it, so SubscriptionStats can report both sides.
type subscriptionRecord struct {
	kind       string
	module     string
	name       string
	subject    string
	queueGroup string
	sub        types.Subscription
	pool       *workerpool.Pool
	reporter   *overloadReporter
	metrics    *endpointMetrics // request-reply only: per-endpoint stats for the services protocol
}

// NewLifecycleManager creates a new lifecycle manager
func NewLifecycleManager(
	reg registry.ModuleRegistry,
	pluginReg registry.PluginRegistry,
	eventBus types.EventBus,
	eventRegistry types.EventRegistry,
	logger types.Logger,
	queueGroupOptimisticWindow time.Duration,
) LifecycleManager {
	// Create runtime context for graceful shutdown
	runtimeCtx, cancelRuntime := context.WithCancel(context.Background()) //nolint:gosec // G118: cancelRuntime is stored in lm.cancelRuntime and called in shutdown
	// The fetch context is independent of the runtime context: Stop cancels
	// it first so fetch loops stop taking new batches while in-flight handlers
	// keep a live runtime context.
	fetchCtx, cancelFetch := context.WithCancel(context.Background()) //nolint:gosec // G118: cancelFetch is stored in lm.cancelFetch and called in shutdown

	return &lifecycleManager{
		registry:                   reg,
		pluginRegistry:             pluginReg,
		eventBus:                   eventBus,
		eventRegistry:              eventRegistry,
		logger:                     logger,
		containers:                 make(map[string]types.ServiceContainer),
		pluginContainers:           make(map[string]types.ServiceContainer),
		subscriptions:              make(map[string][]types.Subscription),
		shutdownCh:                 make(chan struct{}),
		runtimeCtx:                 runtimeCtx,
		cancelRuntime:              cancelRuntime,
		fetchCtx:                   fetchCtx,
		cancelFetch:                cancelFetch,
		pools:                      make(map[string][]*workerpool.Pool),
		streamConsumers:            make(map[string]context.CancelFunc),
		queueGroupOptimisticWindow: queueGroupOptimisticWindow,
		boundaries:                 make(map[string]*boundary.Recorder),
		moduleBuses:                make(map[string]types.EventBus),
	}
}

// SetStrictModuleBoundaries selects whether a module boundary violation (a
// mutating call on a dependency's container, a service subject of an
// undeclared module on the event bus) fails with ErrModuleBoundaryViolation
// (true) or is recorded, warned once and let through (false, the default).
// Must be called before Start.
func (lm *lifecycleManager) SetStrictModuleBoundaries(strict bool) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	lm.strictBoundaries = strict
}

// ModuleBoundaries returns the boundary report of every started module (a
// module whose start failed is dropped on rollback), sorted by module name,
// until Stop clears them. See types.ModuleBoundaryReport.
func (lm *lifecycleManager) ModuleBoundaries() []types.ModuleBoundaryReport {
	lm.mu.RLock()
	recorders := make([]*boundary.Recorder, 0, len(lm.boundaries))
	for _, rec := range lm.boundaries {
		recorders = append(recorders, rec)
	}
	lm.mu.RUnlock()

	reports := make([]types.ModuleBoundaryReport, 0, len(recorders))
	for _, rec := range recorders {
		reports = append(reports, rec.Report())
	}
	sort.Slice(reports, func(i, j int) bool { return reports[i].Module < reports[j].Module })
	return reports
}

// ModuleEventBus returns the scoped event bus handed to moduleName through
// SetEventBus, or nil when the module has not been started.
func (lm *lifecycleManager) ModuleEventBus(moduleName string) types.EventBus {
	lm.mu.RLock()
	defer lm.mu.RUnlock()
	return lm.moduleBuses[moduleName]
}

// newBoundaryRecorder builds the boundary recorder of module from its declared
// dependencies and the registered plugins, and stores it for ModuleBoundaries.
// Its consumed contracts are declared at step 1.5 (ResolveConsumed). It is removed again when the module's start fails
// (rollback) and when the application stops.
func (lm *lifecycleManager) newBoundaryRecorder(module types.Module, plugins map[string]types.PluginModule) *boundary.Recorder {
	lm.mu.RLock()
	strict := lm.strictBoundaries
	lm.mu.RUnlock()
	// The module's methods are called without the lock held.
	rec := boundary.ForModule(module, plugins, strict, lm.logger)

	lm.mu.Lock()
	defer lm.mu.Unlock()
	lm.boundaries[rec.Module()] = rec
	return rec
}

// forgetBoundaries drops the recorder and scoped bus of moduleName (a module
// that failed to start), so neither the report nor the Stop summary mention it.
func (lm *lifecycleManager) forgetBoundaries(moduleName string) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	delete(lm.boundaries, moduleName)
	delete(lm.moduleBuses, moduleName)
}

// logBoundarySummary writes, at Stop, one Warn line per recorded violation
// (module, kind, dependency and subject) and one Info line per declared dependency, and per consumed contract,
// that was never looked up. A dependency declared only for start ordering and
// a contract not called during this run are legitimate, hence Info.
func (lm *lifecycleManager) logBoundarySummary() {
	for _, report := range lm.ModuleBoundaries() {
		for _, v := range report.Violations {
			args := []any{"module", report.Module, "kind", string(v.Kind), "dependency", v.Dependency, "count", v.Count}
			if v.Subject != "" {
				args = append(args, "subject", v.Subject)
			}
			lm.logger.Warn("Module boundary violations recorded during this run", args...)
		}
		for _, dep := range report.UnusedDependencies {
			lm.logger.Info("Declared dependency never used (start ordering only?)", "module", report.Module, "dependency", dep)
		}
		for _, def := range report.UnusedContracts {
			lm.logger.Info("Consumed service contract never used during this run",
				"module", report.Module, "provider", def.ModuleName, "service", def.Name, "type", types.FormatServiceType(def.Type))
		}
	}
}

// SetDefaultServiceConcurrency sets the MaxConcurrency applied to every
// request-reply service whose own ServiceOptions leave it at 0. Values below 1
// select the built-in default (types.DefaultMaxConcurrency). Queue groups and
// event consumers are serial unless their registration says otherwise and are
// not affected. Must be called before Start.
func (lm *lifecycleManager) SetDefaultServiceConcurrency(n int) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	lm.defaultServiceConcurrency = n
}

// SetDrainTimeout sets Stop's budget for draining subscriptions and waiting for
// in-flight handlers. Values <= 0 select types.DefaultShutdownDrainTimeout.
func (lm *lifecycleManager) SetDrainTimeout(d time.Duration) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	lm.drainTimeout = d
}

// SetDeadlineSkewAllowance sets the clock skew tolerated when a request-reply
// handler decides that the caller's deadline has passed. Values <= 0 select
// types.DefaultDeadlineSkewAllowance.
func (lm *lifecycleManager) SetDeadlineSkewAllowance(d time.Duration) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	lm.deadlineSkew = d
}

// SetJetStreamReadyTimeout bounds the JetStream wait before plugins and
// modules start and each retried JetStream setup step. Values <= 0 select
// types.DefaultJetStreamReadyTimeout.
func (lm *lifecycleManager) SetJetStreamReadyTimeout(d time.Duration) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	lm.jsReadyTimeout = d
}

// jetStreamReadyTimeout returns the configured JetStream ready timeout, or the
// default.
func (lm *lifecycleManager) jetStreamReadyTimeout() time.Duration {
	lm.mu.RLock()
	defer lm.mu.RUnlock()
	if lm.jsReadyTimeout > 0 {
		return lm.jsReadyTimeout
	}
	return types.DefaultJetStreamReadyTimeout
}

// SetJetStreamDefaultReplicas sets the replica count of framework-created
// streams whose configuration leaves Replicas at 0. Values <= 0 mean 1.
func (lm *lifecycleManager) SetJetStreamDefaultReplicas(n int) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	lm.jsDefaultReplicas = n
}

// streamReplicas returns the replicas a framework-created stream configured
// with configured replicas gets: the configured value, or the default.
func (lm *lifecycleManager) streamReplicas(configured int) int {
	if configured > 0 {
		return configured
	}
	lm.mu.RLock()
	defer lm.mu.RUnlock()
	return lm.jsDefaultReplicas // 0: the server's default, one replica
}

// deadlineSkewAllowance returns the configured skew allowance, or the default.
func (lm *lifecycleManager) deadlineSkewAllowance() time.Duration {
	lm.mu.RLock()
	defer lm.mu.RUnlock()
	if lm.deadlineSkew > 0 {
		return lm.deadlineSkew
	}
	return types.DefaultDeadlineSkewAllowance
}

// drainBudget returns the configured drain timeout, or the default.
func (lm *lifecycleManager) drainBudget() time.Duration {
	lm.mu.RLock()
	defer lm.mu.RUnlock()
	if lm.drainTimeout > 0 {
		return lm.drainTimeout
	}
	return types.DefaultShutdownDrainTimeout
}

// newLoopContext returns a cancellable child of the fetch context for one
// fetch loop. A manager built without NewLifecycleManager (tests) gets a fetch
// context on first use.
func (lm *lifecycleManager) newLoopContext() (context.Context, context.CancelFunc) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	if lm.fetchCtx == nil {
		lm.fetchCtx, lm.cancelFetch = context.WithCancel(context.Background()) //nolint:gosec // G118: cancelFetch is stored and called in shutdown
	}
	return context.WithCancel(lm.fetchCtx)
}

// beginHandler is called by a fetch loop right before it hands a fetched batch
// (or cron occurrence) to the handler. It returns the handler context and
// true, or false when the loop has been told to stop: the fetch context is
// cancelled under the same lock, so once Stop has cancelled it no new handler
// can start and the batch is left unacknowledged for redelivery. A handler
// that was admitted is counted until endHandler, and Stop waits for that count
// to reach zero.
//
// loopCtx is the loop's own context (see newLoopContext), a child of the fetch
// context the loop was started under. It is checked, not lm.fetchCtx: after a
// failed Start resetSubscriptionState has installed a new, live fetch context,
// and a loop of the failed attempt whose Fetch returned only then handed its
// batch to a module that the rollback had stopped.
func (lm *lifecycleManager) beginHandler(loopCtx context.Context) (context.Context, bool) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	if loopCtx.Err() != nil {
		return nil, false
	}
	lm.inFlightHandlers.Add(1)
	if lm.runtimeCtx != nil {
		return lm.runtimeCtx, true
	}
	return context.Background(), true
}

// endHandler marks a fetch loop handler as finished.
func (lm *lifecycleManager) endHandler() {
	lm.inFlightHandlers.Add(-1)
}

// newPool creates the worker pool of one subscription from its options and
// records it for shutdown. A pooled-by-default subscription (request-reply)
// resolves a zero MaxConcurrency against the framework default; a
// serial-by-default one (queue group, event consumer) resolves it to 1, so
// its handler keeps seeing messages one at a time unless the registration
// opted in to concurrency.
func (lm *lifecycleManager) newPool(opts types.ServiceOptions, pooledByDefault bool, logger types.Logger, module, kind, name, queue string) *workerpool.Pool {
	var resolved types.ServiceOptions
	if pooledByDefault {
		lm.mu.Lock()
		defaultConcurrency := lm.defaultServiceConcurrency
		lm.mu.Unlock()
		resolved = opts.Resolve(defaultConcurrency)
	} else {
		resolved = opts.ResolveSerial()
	}
	pool := workerpool.New(resolved.MaxConcurrency, resolved.MaxPending)
	// Handler panics are recovered where the handler is invoked; this is the
	// last resort for a panic in the framework's own job code, so a worker
	// never dies with the pool's accounting out of step.
	pool.PanicHandler = func(recovered any, stack []byte) {
		logger.Error("Panic in worker pool job", "kind", kind, "name", name, "queue_group", queue,
			"panic", recovered, "stack", string(stack))
	}

	lm.mu.Lock()
	if lm.pools == nil {
		lm.pools = make(map[string][]*workerpool.Pool)
	}
	lm.pools[module] = append(lm.pools[module], pool)
	lm.mu.Unlock()

	logger.Debug("Worker pool created",
		"kind", kind,
		"name", name,
		"queue_group", queue,
		"max_concurrency", resolved.MaxConcurrency,
		"max_pending", resolved.MaxPending)
	return pool
}

// applyPendingLimits bounds the NATS client buffer of a freshly created
// subscription from its ServiceOptions (see ServiceOptions.PendingLimits).
// Subscriptions that cannot be bounded (test doubles) are left alone.
func applyPendingLimits(sub types.Subscription, opts types.ServiceOptions, requestReply bool) error {
	msgs, bytes, apply := opts.PendingLimits(requestReply)
	if !apply {
		return nil
	}
	limiter, ok := sub.(types.PendingLimiter)
	if !ok {
		return nil
	}
	return limiter.SetPendingLimits(msgs, bytes)
}

// resetSubscriptionState clears everything a run of setupNATSSubscriptions
// created, after teardownNATSSubscriptions has drained it, so that a retried
// Start begins from a clean slate: a fresh fetch context (the old one was
// cancelled by the teardown and would leave every new fetch loop dead), no
// stale subscriptions to drain twice, no closed pools and no duplicate stats
// records. The in-flight counter is kept (see below).
func (lm *lifecycleManager) resetSubscriptionState() {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	if lm.cancelFetch != nil {
		lm.cancelFetch()
	}
	lm.fetchCtx, lm.cancelFetch = context.WithCancel(context.Background()) //nolint:gosec // G118: cancelFetch is stored and called in shutdown
	lm.subscriptions = make(map[string][]types.Subscription)
	lm.pools = make(map[string][]*workerpool.Pool)
	lm.subRecords = nil
	lm.consumerRecords = nil
	lm.streamConsumers = make(map[string]context.CancelFunc)
	// inFlightHandlers is deliberately kept: a handler still running past the
	// drain budget decrements it later, and resetting would let that
	// decrement hide one real in-flight handler from the next Stop.
	if n := lm.inFlightHandlers.Load(); n > 0 {
		lm.logger.Warn("Fetch loop handlers still running after failed Start teardown", "count", n)
	}
}

// SetStateless says that the other servers of the cluster provide JetStream,
// and that settle waits for the routes to them. Must be called before Start.
func (lm *lifecycleManager) SetStateless(settle func(context.Context) bool) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	lm.settleRoutes = settle
}

// SetServiceDiscovery enables the NATS services protocol responders for the
// request-reply services; nil disables them. Must be called before Start.
func (lm *lifecycleManager) SetServiceDiscovery(cfg *types.ServiceDiscoveryConfig) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	lm.serviceDiscovery = cfg
}

// setupServiceDiscovery subscribes the protocol responders: one service per
// module that owns request-reply services, named after the module. The
// subscriptions are tracked like any other, so they are drained at Stop.
func (lm *lifecycleManager) setupServiceDiscovery() error {
	lm.mu.RLock()
	cfg := lm.serviceDiscovery
	records := make([]*subscriptionRecord, len(lm.subRecords))
	copy(records, lm.subRecords)
	lm.mu.RUnlock()
	if cfg == nil {
		return nil
	}

	byModule := make(map[string][]*discoveryEndpoint)
	var modules []string
	for _, r := range records {
		if r.kind != "request_reply" {
			continue
		}
		if _, seen := byModule[r.module]; !seen {
			modules = append(modules, r.module)
		}
		byModule[r.module] = append(byModule[r.module], &discoveryEndpoint{
			name: r.name, subject: r.subject, queueGroup: r.queueGroup, record: r,
		})
	}
	sort.Strings(modules)

	for _, module := range modules {
		svc, err := newDiscoveryService(module, *cfg, byModule[module])
		if err != nil {
			return err
		}
		subs, err := subscribeDiscovery(lm.eventBus, lm.logger, svc)
		if err != nil {
			return err
		}
		lm.mu.Lock()
		lm.subscriptions[module] = append(lm.subscriptions[module], subs...)
		lm.mu.Unlock()
		lm.logger.Info("Service discovery enabled",
			"service", svc.identity.Name, "id", svc.identity.ID, "version", svc.identity.Version,
			"endpoints", len(svc.endpoints))
	}
	return nil
}

// SetStatsLogInterval sets the period of the Debug log line that reports
// SubscriptionStats while the application runs. 0 disables it. Must be called
// before Start.
func (lm *lifecycleManager) SetStatsLogInterval(d time.Duration) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	lm.statsLogInterval = d
}

// startStatsLog starts the periodic stats log goroutine when an interval is
// configured. It runs until the fetch context is cancelled at Stop.
func (lm *lifecycleManager) startStatsLog() {
	lm.mu.RLock()
	interval := lm.statsLogInterval
	ctx := lm.fetchCtx
	lm.mu.RUnlock()
	if interval <= 0 || ctx == nil {
		return
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				for _, s := range lm.SubscriptionStats() {
					lm.logger.Debug("Subscription stats",
						"kind", s.Kind, "module", s.Module, "name", s.Name, "subject", s.Subject, "queue_group", s.QueueGroup,
						"pending_msgs", s.PendingMsgs, "pending_bytes", s.PendingBytes, "dropped", s.Dropped, "delivered", s.Delivered,
						"pool_active", s.PoolActive, "pool_queued", s.PoolQueued, "max_concurrency", s.MaxConcurrency, "max_pending", s.MaxPending,
						"rejected", s.Rejected, "expired", s.Expired, "dropped_at_shutdown", s.DroppedAtShutdown)
				}
				lm.logStreamConsumerStats(ctx)
			}
		}
	}()
}

// SubscriptionStats returns a snapshot of every pooled subscription: the NATS
// client buffer counters (when the subscription exposes them) and the worker
// pool behind it. The order is the registration order.
func (lm *lifecycleManager) SubscriptionStats() []types.SubscriptionStats {
	lm.mu.RLock()
	records := make([]*subscriptionRecord, len(lm.subRecords))
	copy(records, lm.subRecords)
	lm.mu.RUnlock()

	out := make([]types.SubscriptionStats, 0, len(records))
	for _, r := range records {
		s := types.SubscriptionStats{
			Kind: r.kind, Module: r.module, Name: r.name, Subject: r.subject, QueueGroup: r.queueGroup,
		}
		if reader, ok := r.sub.(types.SubscriptionStatsReader); ok {
			if msgs, bytes, err := reader.Pending(); err == nil {
				s.PendingMsgs, s.PendingBytes = msgs, bytes
			}
			if dropped, err := reader.Dropped(); err == nil {
				s.Dropped = dropped
			}
			if delivered, err := reader.Delivered(); err == nil {
				s.Delivered = delivered
			}
		}
		if r.pool != nil {
			s.PoolActive, s.PoolQueued = r.pool.Stats()
			s.MaxConcurrency, s.MaxPending = r.pool.MaxWorkers(), r.pool.MaxPending()
		}
		if r.reporter != nil {
			s.Rejected = r.reporter.rejectedTotal.Load()
			s.Expired = r.reporter.expiredTotal.Load()
			s.DroppedAtShutdown = r.reporter.droppedTotal.Load()
		}
		out = append(out, s)
	}
	return out
}

// overloadLogInterval rate-limits the warning logged when a subscription
// rejects or drops messages: under sustained overload one line per interval
// per subscription, instead of one per message.
const overloadLogInterval = time.Second

// overloadReporter logs rejected (or dropped) messages at most once per
// overloadLogInterval per subscription, with the number affected since the
// previous line.
type overloadReporter struct {
	logger types.Logger
	fields []any
	// RejectMessage replaces the warning written for rejected messages
	// when set (a queue group of a service with several queue groups).
	RejectMessage string
	lastLog       atomic.Int64 // unix nanoseconds of the last line written
	rejected      atomic.Int64 // rejected or dropped since the last line

	lastExpiredLog atomic.Int64 // unix nanoseconds of the last expired-requests line
	expired        atomic.Int64 // expired requests dropped since that line
	lastSkewLog    atomic.Int64 // unix nanoseconds of the last clock-skew warning

	lastReplylessLog atomic.Int64 // unix nanoseconds of the last line about messages without a reply subject
	replylessCount   atomic.Int64 // such messages handled since that line
	// Monotonic totals for SubscriptionStats (the counters above are reset
	// at every log line).
	rejectedTotal atomic.Int64
	droppedTotal  atomic.Int64
	expiredTotal  atomic.Int64
}

func newOverloadReporter(logger types.Logger, fields ...any) *overloadReporter {
	return &overloadReporter{logger: logger, fields: fields}
}

// withFields returns a new slice of the reporter's fields followed by extra.
// It never appends to r.fields in place: the reporter is shared by concurrent
// subscription callbacks.
func (r *overloadReporter) withFields(extra ...any) []any {
	fields := make([]any, 0, len(r.fields)+len(extra))
	fields = append(fields, r.fields...)
	return append(fields, extra...)
}

// QueueGroupFanOutRejectMessage is the warning written, at most once per
// second with the count, when one queue group of a service with several queue
// groups rejects messages because its worker pool and pending queue are full.
// The sender's Send returns nil when another group accepted the message, so
// this line is the only trace that this group did not handle it.
const QueueGroupFanOutRejectMessage = "Messages rejected by one queue group of a service with several: worker pool and pending queue are full; this group does not handle them, and the sender is told they were delivered when another group accepted them"

// reject records one rejected message and writes the warning when due.
func (r *overloadReporter) reject(pool *workerpool.Pool) {
	r.rejectedTotal.Add(1)
	msg := "Messages rejected: worker pool and pending queue are full"
	if r.RejectMessage != "" {
		msg = r.RejectMessage
	}
	r.report(msg, pool, "rejected")
}

// drop records one message dropped because it was delivered after the pool
// closed, and writes the warning when due.
func (r *overloadReporter) drop(pool *workerpool.Pool) {
	r.droppedTotal.Add(1)
	r.report("Messages dropped: still buffered when the worker pool closed during shutdown", pool, "dropped")
}

// clockSkew warns, at most once per overloadLogInterval per subscription,
// that a request's Mono-Deadline and Mono-Timeout headers disagreed by more
// than the skew allowance: the caller's clock and this instance's are out of
// step, and the clock-independent Mono-Timeout was used instead.
func (r *overloadReporter) clockSkew(applied time.Time, msg *types.Msg) {
	now := time.Now().UnixNano()
	last := r.lastSkewLog.Load()
	if now-last < int64(overloadLogInterval) || !r.lastSkewLog.CompareAndSwap(last, now) {
		return
	}
	r.logger.Warn("Request deadline headers disagree by more than the skew allowance (clock skew, or send-to-arrival delay above the allowance); using Mono-Timeout", r.withFields(
		"mono_deadline", msg.Header.Get(types.HeaderDeadline),
		"mono_timeout", msg.Header.Get(types.HeaderTimeout),
		"applied_deadline", applied.UnixMilli())...)
}

// expire records one request skipped because the caller's deadline had
// already passed when a worker picked it up, and writes the log line when
// due. Expired requests are expected under load, so they are logged at Debug
// level with the count; the sender has already given up, so no reply is sent.
func (r *overloadReporter) expire(pool *workerpool.Pool) {
	r.expiredTotal.Add(1)
	n := r.expired.Add(1)
	now := time.Now().UnixNano()
	last := r.lastExpiredLog.Load()
	if now-last < int64(overloadLogInterval) || !r.lastExpiredLog.CompareAndSwap(last, now) {
		return
	}
	r.expired.Add(-n)
	active, pending := pool.Stats()
	r.logger.Debug("Expired requests dropped: the caller's deadline passed while they waited", r.withFields(
		"expired", n,
		"max_concurrency", pool.MaxWorkers(),
		"max_pending", pool.MaxPending(),
		"active", active,
		"pending", pending)...)
}

// report counts one affected message and writes msg at most once per interval,
// with the count accumulated since the previous line under countKey.
func (r *overloadReporter) report(msg string, pool *workerpool.Pool, countKey string) {
	n := r.rejected.Add(1)
	now := time.Now().UnixNano()
	last := r.lastLog.Load()
	if now-last < int64(overloadLogInterval) || !r.lastLog.CompareAndSwap(last, now) {
		return
	}
	r.rejected.Add(-n)
	active, pending := pool.Stats()
	r.logger.Warn(msg, r.withFields(
		countKey, n,
		"max_concurrency", pool.MaxWorkers(),
		"max_pending", pool.MaxPending(),
		"active", active,
		"pending", pending)...)
}

// frameworkErrorReply builds the error response the framework sends for a
// message it could not hand to a handler. errorType is one of the
// types.ErrorType* values so the client can map it to a sentinel error.
func frameworkErrorReply(reply, errorType, message string) *types.Msg {
	return &types.Msg{
		Subject: reply,
		Header: types.Header{
			types.HeaderError:        []string{"true"},
			types.HeaderErrorMessage: []string{message},
			types.HeaderErrorType:    []string{errorType},
		},
	}
}

// submitToPool hands a message's handler run to the pool and answers the
// sender when the pool cannot take it.
//
// A message with a reply subject (a request-reply call, or a queue group send
// awaiting its ACK) is never made to wait: when the pool and its queue are
// full it is answered at once with an overloaded error, and after shutdown
// began with a shutting-down error, so the caller fails fast and can retry
// elsewhere. A message without a reply subject (a queue group send in
// optimistic publish mode) cannot be answered, so the subscription
// waits for a queue slot instead of dropping it; only a message still
// buffered when the pool closed at the end of shutdown is dropped, with a
// rate-limited warning.
//
// It returns true when the pool accepted the job.
func submitToPool(pool *workerpool.Pool, eventBus types.EventBus, logger types.Logger, reporter *overloadReporter, msg *types.Msg, job workerpool.Job) bool {
	return SubmitToPoolWait(pool, eventBus, logger, reporter, msg, job, msg.Reply == "")
}

// SubmitToPoolWait is submitToPool with the choice whether the caller waits
// for room in the pool.
func SubmitToPoolWait(pool *workerpool.Pool, eventBus types.EventBus, logger types.Logger, reporter *overloadReporter, msg *types.Msg, job workerpool.Job, wait bool) bool {
	err := pool.Submit(job, wait)
	if err == nil {
		return true
	}

	switch {
	case errors.Is(err, workerpool.ErrOverloaded):
		reporter.reject(pool)
		if msg.Reply != "" {
			replyMsg := frameworkErrorReply(msg.Reply, types.ErrorTypeOverloaded,
				"service overloaded: all workers are busy and the pending queue is full")
			if pubErr := eventBus.PublishMsg(replyMsg); pubErr != nil {
				logger.Error("Failed to publish overloaded response", reporter.withFields("error", pubErr)...)
			}
		}
	case errors.Is(err, workerpool.ErrClosed):
		if msg.Reply != "" {
			replyMsg := frameworkErrorReply(msg.Reply, types.ErrorTypeShuttingDown,
				"service unavailable: the handling instance is shutting down")
			if pubErr := eventBus.PublishMsg(replyMsg); pubErr != nil {
				logger.Error("Failed to publish shutting-down response", reporter.withFields("error", pubErr)...)
			}
		} else {
			reporter.drop(pool)
		}
	default:
		logger.Error("Failed to submit message to worker pool", reporter.withFields("error", err)...)
	}
	return false
}

// SubmitEventToPool hands an event's handler run to the pool. An event is
// never rejected and never answered: the subscription waits for room in the
// pool (back-pressure), whether or not the message carries a reply subject.
//
// An event has no caller waiting for an answer, but it can carry a reply
// subject all the same: one published through JetStream (EventStream) is a
// request whose reply subject is the inbox of the publish acknowledgement.
// Treated as a request, such an event was rejected by a full pool, lost for
// this consumer, and answered with an overloaded error into that inbox, where
// it could arrive before the server's acknowledgement and fail a publish the
// stream had stored. An event still buffered when the pool closed at the end
// of shutdown is dropped, counted and warned about, and not answered either.
//
// It returns true when the pool accepted the job.
func SubmitEventToPool(pool *workerpool.Pool, logger types.Logger, reporter *overloadReporter, job workerpool.Job) bool {
	err := pool.Submit(job, true)
	switch {
	case err == nil:
		return true
	case errors.Is(err, workerpool.ErrClosed):
		reporter.drop(pool)
	default:
		logger.Error("Failed to submit event to worker pool", reporter.withFields("error", err)...)
	}
	return false
}

// detectMiddlewareModules scans all registered modules and builds the middleware chain.
// Middleware modules are detected via type assertion for types.MiddlewareModule.
// The chain is built in registration order.
func (lm *lifecycleManager) detectMiddlewareModules() {
	modules := lm.registry.All()
	middlewares := make([]types.MiddlewareModule, 0)

	// Iterate modules in registration order
	for _, name := range lm.registry.List() {
		module := modules[name]
		if mw, ok := module.(types.MiddlewareModule); ok {
			middlewares = append(middlewares, mw)
			lm.logger.Debug("Detected middleware module", "module", name)
		}
	}

	if len(middlewares) > 0 {
		chain := middleware.NewChain(middlewares)
		lm.mu.Lock()
		lm.middlewareChain = chain
		lm.mu.Unlock()
		lm.logger.Debug("Middleware chain built", "count", len(middlewares))
	}
}

// Start starts all modules in dependency order. A failure after the plugins
// started leaves nothing running: the started modules are stopped in reverse
// order (rollback), then the started middleware in reverse order, then the
// plugins (rollbackStartedInfrastructure).
func (lm *lifecycleManager) Start(ctx context.Context) (err error) {
	// A Stop that an earlier stop or rollback gave up on may still be
	// running: starting the same module beside it would run its Start and
	// its Stop at the same time.
	if abandoned := lm.AbandonedStops(); len(abandoned) > 0 {
		return fmt.Errorf("cannot start while an earlier Stop is still running (%s): %w",
			strings.Join(abandoned, ", "), monoerrors.ErrStopAbandoned)
	}
	if err := lm.checkSelection(); err != nil {
		return err
	}
	// The rollback of this start, should it fail, has a stop budget of its own.
	lm.ResetStopBudget()
	lm.mu.Lock()
	lm.finalStopsGiven = false
	lm.mu.Unlock()

	// A failed Start leaves the event registry as it found it, so that a
	// retried Start registers the same events and consumers once more
	// without finding its own from the failed attempt.
	if cp, ok := lm.eventRegistry.(EventRegistryCheckpointer); ok {
		restoreEvents := cp.Checkpoint()
		defer func() {
			if err != nil {
				restoreEvents()
			}
		}()
	}

	// The channel routers of this start run until it is rolled back or the
	// application stops. Started with the runtime context alone, the
	// routers of a failed start kept running, and beside those of the retry
	// they took the messages of the same out channel for consumer channels
	// nobody reads any more.
	runtimeCtx := lm.GetRuntimeContext()
	if runtimeCtx == nil {
		runtimeCtx = context.Background()
	}
	routerCtx, cancelRouters := context.WithCancel(runtimeCtx)
	defer func() {
		if err != nil {
			cancelRouters()
			return
		}
		lm.mu.Lock()
		lm.cancelRouters = cancelRouters
		lm.mu.Unlock()
	}()

	// Step -1: wait until JetStream answers, so that plugins and modules that
	// use it in Start, and the JetStream setup after them, find it ready even
	// while the servers of a cluster are still electing leaders.
	jetStreamEnabled, err := lm.waitForJetStream(ctx)
	if err != nil {
		return err
	}
	// Every container made from here on is told, and the event registry, so
	// that a stream consumer, cron service or event stream consumer
	// registered without JetStream fails at registration.
	lm.mu.Lock()
	lm.jetStreamEnabled = jetStreamEnabled
	lm.mu.Unlock()
	if setter, ok := lm.eventRegistry.(container.JetStreamAvailabilitySetter); ok {
		setter.SetJetStreamEnabled(jetStreamEnabled)
	}
	// Step -0.5: second sweep (the embedded server's manager did the first
	// right after the server started) over consumers the server may still
	// delete for inactivity before the setup (Step 5) converts them: plugin,
	// middleware and module Start may together take longer than their
	// threshold, which runs from when JetStream elected their leaders.
	if jetStreamEnabled {
		lm.protectNonDurableConsumers(ctx)
	}

	// Step 0: Start plugin modules FIRST (before middleware)
	if err := lm.startPlugins(ctx); err != nil {
		return fmt.Errorf("failed to start plugins: %w", err)
	}

	// What a failed start had started is stopped with one context of its
	// own, made when the first rollback step needs it: ctx has usually ended
	// by then (see RollbackContext), and the steps share one budget.
	var rollback context.Context
	var cancelRollback context.CancelFunc
	rollbackCtx := func() context.Context {
		if rollback == nil {
			rollback, cancelRollback = RollbackContext(ctx)
		}
		return rollback
	}
	defer func() {
		if cancelRollback != nil {
			cancelRollback()
		}
	}()

	// From here on every error return stops what was started: the plugins,
	// and the middleware whose Start succeeded. Modules are rolled back
	// before this runs (see rollback), so the order is modules, middleware,
	// plugins, as in Stop.
	var startedMiddleware []types.MiddlewareModule
	defer func() {
		if err != nil {
			lm.rollbackStartedInfrastructure(rollbackCtx(), startedMiddleware)
		}
	}()

	// Modules started so far, and whether the subscription setup has begun,
	// for the rollback.
	started := []string{}
	subscribing := false

	// A panic of module code that no step below recovers itself must not
	// skip the rollback: it becomes the error of this Start. Deferred last,
	// so it runs before the rollback of the middleware and plugins above.
	defer func() {
		if r := recover(); r != nil {
			lm.logger.Error("Panic during start", "panic", r, "stack", string(debug.Stack()))
			err = fmt.Errorf("%w: during start: %v", monoerrors.ErrModulePanic, r)
			if subscribing {
				lm.undoSubscriptionSetup(rollbackCtx())
			}
			if len(started) > 0 {
				err = lm.rollback(rollbackCtx(), started, err)
			}
		}
	}()

	// Step 1: Detect and build middleware chain
	lm.detectMiddlewareModules()

	// Step 1.5: Inject middleware chain into event registry for consumer registration interception
	if lm.middlewareChain != nil && lm.eventRegistry != nil {
		lm.eventRegistry.SetMiddlewareChain(lm.middlewareChain)
	}

	// Step 2: Start middleware modules FIRST (in registration order). Each
	// gets its own bound container first, with RegisterServices called on
	// it, so that the modules depending on a middleware (audit's
	// "audit-trail" channel service) find its services.
	if lm.middlewareChain != nil {
		for _, mw := range lm.middlewareChain.Middlewares() {
			lm.logger.Info("Starting middleware module", "module", mw.Name())
			if err := lm.startMiddlewareModule(ctx, mw); err != nil {
				return err
			}
			startedMiddleware = append(startedMiddleware, mw)
			// Started again: its final Stop comes with this start's.
			lm.mu.Lock()
			lm.rolledBack = RemoveMiddleware(lm.rolledBack, mw)
			lm.mu.Unlock()
		}
	}

	// Step 3: Get modules in dependency order
	ordered, err := registry.ResolveDependencies(lm.registry)
	if err != nil {
		return fmt.Errorf("failed to resolve dependencies: %w", err)
	}

	lm.logger.Info("Starting modules", "count", len(ordered))

	// Step 3.5: Collect event definitions from EventEmitterModules
	// This happens BEFORE module.Start() so consumers can discover events during their Start()
	if lm.eventRegistry != nil {
		for _, module := range ordered {
			if emitter, ok := module.(types.EventEmitterModule); ok {
				lm.logger.Debug("Collecting event definitions", "module", module.Name())
				eventDefs, err := lm.collectEvents(module.Name(), emitter)
				if err != nil {
					return err
				}
				for _, eventDef := range eventDefs {
					if err := lm.eventRegistry.RegisterEvent(eventDef); err != nil {
						return fmt.Errorf("failed to register event from %s: %w", module.Name(), err)
					}
				}
			}
		}
	}

	// Step 4 with a module selection: prepare every module, start the selected.
	perModule := ordered
	if lm.selection.Enabled() {
		if err := lm.startSelected(ctx, ordered, &started); err != nil {
			return lm.rollback(rollbackCtx(), started, err)
		}
		perModule = nil
	}

	// Step 4: Start each module in dependency order
	for _, module := range perModule {
		// Skip middleware modules (already started)
		if _, ok := module.(types.MiddlewareModule); ok {
			continue
		}

		begun := time.Now()
		if err := lm.startModule(ctx, module); err != nil {
			return lm.rollback(rollbackCtx(), started, err)
		}
		started = append(started, module.Name())

		// The module counts as started before the hooks run: a hook that
		// panics fails the start, and the rollback must stop this module too.
		if err := lm.notifyModuleStarted(ctx, module.Name(), time.Since(begun)); err != nil {
			return lm.rollback(rollbackCtx(), started, err)
		}
	}

	// Step 4.5: Start channel service routers, of the modules and of the
	// plugins (whose containers are kept by alias)
	for moduleName, container := range lm.containers {
		if container != nil && !lm.isIdle(moduleName) {
			container.StartChannelRouters(routerCtx)
			lm.logger.Debug("Started channel routers", "module", moduleName)
		}
	}
	for alias, container := range lm.pluginContainers {
		if container != nil {
			container.StartChannelRouters(routerCtx)
			lm.logger.Debug("Started channel routers", "plugin", alias)
		}
	}

	// Step 5: Setup NATS subscriptions for all modules. On failure, tear down
	// the subscriptions, pools and fetch loops created so far, so no handler
	// keeps running against the modules the rollback is about to stop and a
	// retried Start does not subscribe twice.
	subscribing = true
	if err := lm.setupNATSSubscriptions(ctx); err != nil {
		lm.undoSubscriptionSetup(rollbackCtx())
		return lm.rollback(rollbackCtx(), started, err)
	}

	// Step 6: periodic subscription stats log, when enabled
	lm.startStatsLog()

	lm.logger.Info("All modules started successfully")
	return nil
}

// undoSubscriptionSetup drains and forgets what a failed setupNATSSubscriptions
// had created.
func (lm *lifecycleManager) undoSubscriptionSetup(ctx context.Context) {
	if err := lm.teardownNATSSubscriptions(ctx); err != nil {
		lm.logger.Error("Error tearing down NATS subscriptions after failed setup", "error", err)
	}
	lm.resetSubscriptionState()
}

// startMiddlewareModule registers the services of a middleware module and
// starts it. A panic of either is returned as an error, like that of a
// module's Start (see startModule), so that the caller rolls back what was
// started before it. As with a Start that returned an error, the middleware
// itself is not stopped.
func (lm *lifecycleManager) startMiddlewareModule(ctx context.Context, mw types.MiddlewareModule) (err error) {
	name := mw.Name()
	defer func() {
		if r := recover(); r != nil {
			err = monoerrors.WrapModulePanic(name, "start", r)
			lm.logger.Error("Middleware module panic during start", "module", name, "panic", r, "stack", string(debug.Stack()))
		}
	}()
	if err := lm.checkJetStreamRequired(mw); err != nil {
		return monoerrors.WrapModuleStartFailed(name, err)
	}
	if err := lm.registerMiddlewareServices(mw); err != nil {
		return fmt.Errorf("failed to register services of middleware module %s: %w", name, err)
	}
	if err := mw.Start(ctx); err != nil {
		return fmt.Errorf("failed to start middleware module %s: %w", name, err)
	}
	return nil
}

// collectEvents calls EmitEvents of the module named moduleName and returns a
// panic of it as an error.
func (lm *lifecycleManager) collectEvents(moduleName string, emitter types.EventEmitterModule) (defs []types.BaseEventDefinition, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = monoerrors.WrapModulePanic(moduleName, "emit events", r)
			lm.logger.Error("Module panic in EmitEvents", "module", moduleName, "panic", r, "stack", string(debug.Stack()))
		}
	}()
	return emitter.EmitEvents(), nil
}

// registerMiddlewareServices binds a container to a middleware module and,
// when it implements ServiceProviderModule, calls RegisterServices on it. The
// container is kept with the module containers, so a module that lists the
// middleware in Dependencies() gets a view of it, its channel routers start
// with the modules' and its NATS services are subscribed with theirs. The
// middleware chain is not set on it: a middleware's own registrations are
// not intercepted, as for plugins.
func (lm *lifecycleManager) registerMiddlewareServices(mw types.MiddlewareModule) error {
	name := mw.Name()
	c := container.New(lm.logger.WithModule(name))
	if err := c.BindModule(mw); err != nil {
		return err
	}
	c.SetEventBus(lm.eventBus)
	lm.applyJetStreamAvailability(c)
	if lm.queueGroupOptimisticWindow > 0 {
		c.SetQueueGroupOptimisticWindow(lm.queueGroupOptimisticWindow)
	}
	lm.mu.Lock()
	lm.containers[name] = c
	lm.mu.Unlock()
	if provider, ok := mw.(types.ServiceProviderModule); ok {
		if err := provider.RegisterServices(c); err != nil {
			return err
		}
	}
	return nil
}

// consumedProviders returns the lookup ResolveConsumed uses to find the
// container of the module that provides a consumed contract: a registered
// plugin (plugin containers are kept by alias, the contract names the module)
// or another module. The lock is taken per lookup and never held while the
// module's own methods run.
func (lm *lifecycleManager) consumedProviders(plugins map[string]types.PluginModule) boundary.ProviderLookup {
	return func(moduleName string) (types.ServiceContainer, bool, error) {
		lm.mu.RLock()
		defer lm.mu.RUnlock()
		for alias, plugin := range plugins {
			if plugin.Name() != moduleName {
				continue
			}
			if c, ok := lm.pluginContainers[alias]; ok {
				return c, true, nil
			}
		}
		return lm.containers[moduleName], false, nil
	}
}

// startModule executes the initialization sequence for a single module
func (lm *lifecycleManager) startModule(ctx context.Context, module types.Module) (err error) {
	moduleName := module.Name()
	start := time.Now()

	// Panic recovery; a failed start also drops the module's boundary
	// recorder and scoped bus so that reports and the Stop summary only
	// cover started modules.
	defer func() {
		if r := recover(); r != nil {
			err = monoerrors.WrapModulePanic(moduleName, "start", r)
			lm.logger.Error("Module panic during start", "module", moduleName, "panic", r)
		}
		if err != nil {
			lm.forgetBoundaries(moduleName)
		}
	}()

	if err := lm.prepareModule(module, false); err != nil {
		return err
	}
	return lm.runModuleStart(ctx, module, start)
}

// prepareModule runs the initialization sequence of a module up to, and not
// including, its Start. An idle module (see types.ModuleSelection) is prepared
// the same way, so that its services can be called and its registrations are
// part of the stream plan; its registrations are not shown to middleware,
// since nothing is served here.
func (lm *lifecycleManager) prepareModule(module types.Module, idle bool) error {
	moduleName := module.Name()
	if !idle {
		lm.logger.Info("Starting module", "module", moduleName)

		if err := lm.checkJetStreamRequired(module); err != nil {
			return monoerrors.WrapModuleStartFailed(moduleName, err)
		}
	}

	// Step 0: Create and bind ServiceContainer
	moduleContainer := container.New(lm.logger.WithModule(moduleName))
	if err := moduleContainer.BindModule(module); err != nil {
		return monoerrors.WrapModuleStartFailed(moduleName, err)
	}
	// Always set EventBus on container for RequestReply/QueueGroup/StreamConsumer services
	// regardless of whether the module uses them or not
	moduleContainer.SetEventBus(lm.eventBus)
	lm.applyJetStreamAvailability(moduleContainer)

	// Set queue group optimistic window if configured
	if lm.queueGroupOptimisticWindow > 0 {
		moduleContainer.SetQueueGroupOptimisticWindow(lm.queueGroupOptimisticWindow)
	}

	// Set middleware chain if available (for service registration interception)
	if lm.middlewareChain != nil && !idle {
		moduleContainer.SetMiddlewareChain(lm.middlewareChain)
	}

	lm.mu.Lock()
	lm.containers[moduleName] = moduleContainer
	lm.mu.Unlock()

	// Step 0.5: Inject plugins if UsePluginModule
	plugins := lm.pluginRegistry.All()
	if pluginUser, ok := module.(types.UsePluginModule); ok {
		for alias, plugin := range plugins {
			pluginUser.SetPlugin(alias, plugin)
			lm.logger.Debug("Plugin injected", "module", moduleName, "plugin", alias)
		}
	}

	// Boundary recorder: attributes dependency lookups and records (or, in
	// strict mode, rejects) boundary crossings. See types.ModuleBoundaryReport.
	// A failed start removes it again (see rollback).
	rec := lm.newBoundaryRecorder(module, plugins)

	// Step 1: Set dependency service containers, as read-only attributed views
	if depMod, ok := module.(types.DependentModule); ok {
		// The module's own code (Dependencies, SetDependencyServiceContainer)
		// runs without the lifecycle lock: the containers are looked up
		// under it first. Called under the read lock, a module that asked
		// the application anything from there could wait for good behind a
		// writer that was waiting for this very read lock.
		dependencies := depMod.Dependencies()
		// A dependency listed twice is resolved once (see registry.ResolveDependencies),
		// so its container is also provided only once.
		type dependency struct {
			name      string
			container types.ServiceContainer
		}
		provided := make(map[string]struct{})
		var deps []dependency
		lm.mu.RLock()
		for _, depName := range dependencies {
			if _, dup := provided[depName]; dup {
				continue
			}
			provided[depName] = struct{}{}
			depContainer, exists := lm.containers[depName]
			if !exists {
				lm.mu.RUnlock()
				return monoerrors.WrapModuleStartFailed(moduleName, fmt.Errorf("dependency %s container not found", depName))
			}
			deps = append(deps, dependency{name: depName, container: depContainer})
		}
		lm.mu.RUnlock()
		for _, dep := range deps {
			depMod.SetDependencyServiceContainer(dep.name, container.NewDependencyView(dep.container, dep.name, rec))
		}
	}

	// Step 1.5: Validate declared service contracts (fail fast) and make them
	// the list the module's lookups are checked against. ConsumeServices() is
	// called once, here, after the dependency containers are set.
	if err := rec.ResolveConsumed(module, lm.consumedProviders(plugins)); err != nil {
		return monoerrors.WrapModuleStartFailed(moduleName, err)
	}

	// Step 2: Set EventBus if NATS-aware (scoped to the module's boundaries)
	scopedBus := eventbus.NewScoped(lm.eventBus, rec)
	lm.mu.Lock()
	lm.moduleBuses[moduleName] = scopedBus
	lm.mu.Unlock()
	if natsAware, ok := module.(types.EventBusAwareModule); ok {
		natsAware.SetEventBus(scopedBus)
	}

	// Step 3: Register services if ServiceProvider
	if serviceProvider, ok := module.(types.ServiceProviderModule); ok {
		if err := serviceProvider.RegisterServices(moduleContainer); err != nil {
			return monoerrors.WrapModuleStartFailed(moduleName, err)
		}
	}
	if idle && lm.middlewareChain != nil {
		// Clients of the idle module's services still run the outgoing hooks.
		moduleContainer.SetMiddlewareChain(lm.middlewareChain)
	}

	// Step 4: Register event consumers if EventConsumerModule
	if lm.eventRegistry != nil {
		if eventConsumer, ok := module.(types.EventConsumerModule); ok {
			if idle && lm.middlewareChain != nil {
				lm.eventRegistry.SetMiddlewareChain(nil)
				defer lm.eventRegistry.SetMiddlewareChain(lm.middlewareChain)
			}
			if err := eventConsumer.RegisterEventConsumers(registry.NewScopedEventRegistry(lm.eventRegistry, rec)); err != nil {
				return monoerrors.WrapModuleStartFailed(moduleName, err)
			}
		}
	}

	return nil
}

// runModuleStart calls Start of a prepared module.
func (lm *lifecycleManager) runModuleStart(ctx context.Context, module types.Module, start time.Time) error {
	moduleName := module.Name()
	// Step 5: Start the module
	if err := module.Start(ctx); err != nil {
		return monoerrors.WrapModuleStartFailed(moduleName, err)
	}

	duration := time.Since(start)
	lm.logger.Info("Module started", "module", moduleName, "duration", duration)

	return nil
}

// notifyModuleStarted runs the middleware hooks for module.started and returns
// a panic of one as an error.
func (lm *lifecycleManager) notifyModuleStarted(ctx context.Context, moduleName string, duration time.Duration) (err error) {
	if lm.middlewareChain == nil {
		return nil
	}
	defer func() {
		if r := recover(); r != nil {
			err = monoerrors.WrapModulePanic(moduleName, string(types.ModuleStartedEvent)+" hook", r)
			lm.logger.Error("Middleware hook panic after a module started", "module", moduleName, "panic", r, "stack", string(debug.Stack()))
		}
	}()
	lm.middlewareChain.RunModuleLifecycle(ctx, types.ModuleLifecycleEvent{
		Type:       types.ModuleStartedEvent,
		ModuleName: moduleName,
		Duration:   duration,
		Metadata:   make(map[string]any),
	})
	return nil
}

// setupNATSSubscriptions creates NATS subscriptions for all registered services
func (lm *lifecycleManager) setupNATSSubscriptions(ctx context.Context) error {
	lm.logger.Debug("Setting up NATS subscriptions")

	containers, err := lm.serviceOwners()
	if err != nil {
		return err
	}

	// Containers and their services are set up in name order, so that the
	// same registrations are set up in the same order on every start.
	moduleNames := slices.Sorted(maps.Keys(containers))
	entriesOf := make(map[string][]*types.ServiceEntry, len(containers))
	var streamServices []*types.ServiceEntry
	for _, moduleName := range moduleNames {
		entries := containers[moduleName].Entries()
		sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
		entriesOf[moduleName] = entries
		streamServices = append(streamServices, entries...)
	}

	// Plan the streams before the first one is written: registrations that
	// share a stream each write its configuration, and the plan gives every
	// write the subjects of all of them.
	var streamEvents []types.EventStreamConsumerEntry
	if lm.eventRegistry != nil {
		streamEvents = lm.eventRegistry.StreamConsumerEntries()
	}
	plan, err := NewStreamPlan(StreamRegistrations(streamServices, streamEvents))
	if err != nil {
		return fmt.Errorf("failed to plan stream registrations: %w", err)
	}
	lm.streamPlan = plan
	if err := CheckPinnedDelivery(streamServices, streamEvents); err != nil {
		return fmt.Errorf("failed to plan pinned delivery: %w", err)
	}
	if err := CheckDeadLetterSubjects(streamServices, streamEvents); err != nil {
		return fmt.Errorf("failed to plan dead letters: %w", err)
	}

	// Track cron stream names registered this boot for best-effort orphan
	// detection after all services are set up.
	registeredCronStreams := make(map[string]struct{})

	for _, moduleName := range moduleNames {
		entries := entriesOf[moduleName]
		if lm.isIdle(moduleName) {
			// Known, so not orphaned, but set up by the process that runs it.
			for _, entry := range entries {
				if entry.Type == types.ServiceTypeCron {
					registeredCronStreams[types.CronStreamName(entry.ModuleName, entry.Name)] = struct{}{}
				}
			}
			continue
		}

		for _, entry := range entries {
			switch entry.Type {
			case types.ServiceTypeRequestReply:
				// Capture fields to avoid race conditions in handler closure
				eventBus := lm.eventBus
				logger := lm.logger
				serviceName := entry.Name
				modName := moduleName // Capture module name for error responses
				queueGroup := entry.QueueGroup
				handler := entry.RequestHandler

				// Handlers run on a bounded worker pool: nats.go delivers the
				// subscription's messages one at a time, so a slow call would
				// otherwise delay every later call to this service.
				pool := lm.newPool(entry.Options, true, logger, modName, "request_reply", serviceName, queueGroup)
				reporter := newOverloadReporter(logger, "service", serviceName, "module", modName)
				skew := lm.deadlineSkewAllowance()
				metrics := &endpointMetrics{}

				// handleRequest runs on a pool worker. arrival is when the
				// subscription callback received the message, so the queue
				// wait counts against the caller's deadline.
				handleRequest := func(reqCtx context.Context, msg *types.Msg, arrival time.Time) {
					// Run the handler under the caller's deadline (Mono-Deadline /
					// Mono-Timeout headers). A request whose deadline passed while
					// it waited in the queue is dropped: the caller has given up,
					// so no reply is sent and the handler does not run. The
					// derived context is cancelled when the handler returns.
					decision := requestContext(reqCtx, msg, arrival, time.Now(), skew)
					defer decision.cancel()
					if decision.skewSuspected {
						reporter.clockSkew(decision.deadline, msg)
					}
					if decision.expired {
						reporter.expire(pool)
						metrics.recordExpired(time.Since(arrival))
						return
					}
					ctx := decision.ctx

					// A panic in the handler is recovered into an error, so one bad
					// request cannot take the process down; the caller gets an error
					// reply instead of a timeout. Queue wait (arrival to start) and
					// processing time (start to end) are recorded separately for the
					// services protocol stats.
					start := time.Now()
					response, err := invokeRequestReplyHandler(ctx, handler, msg)
					// The run is counted before the reply goes out: a caller that
					// reads the statistics right after its reply finds it there.
					// The statistics are readable by any client of the server:
					// they get the public text of a panic, not its value.
					metrics.record(start.Sub(arrival), time.Since(start), PublicError(err))
					if err != nil {
						logger.Error("RequestReply handler error",
							append([]any{"service", serviceName, "module", modName, "subject", msg.Subject}, handlerErrorFields(err)...)...)

						// Send error response instead of leaving the client hanging
						if msg.Reply != "" {
							errorMsg := &types.Msg{
								Subject: msg.Reply,
								Header: types.Header{
									types.HeaderError:        []string{"true"},
									types.HeaderErrorMessage: []string{PublicErrorText(err)},
								},
								Data: nil,
							}

							// Add error type classification (optional header). A recovered
							// panic gets the framework's own type so clients can map it to
							// ErrHandlerPanic; other errors use the reflected type name,
							// which is never one of the framework's (HandlerErrorType).
							if errorType := HandlerErrorType(err); errorType != "" {
								errorMsg.Header[types.HeaderErrorType] = []string{errorType}
							}

							if pubErr := eventBus.PublishMsg(errorMsg); pubErr != nil {
								logger.Error("Failed to publish error response", "service", serviceName, "module", modName, "error", pubErr)
							}
						}
						return
					}
					// A message published to the subject without a reply subject:
					// the response has nowhere to go.
					if msg.Reply == "" {
						reporter.replyless()
						return
					}
					// The caller waits for a reply, so it gets one whatever the
					// handler returned: a nil response is an empty reply, and a
					// response that cannot be published (larger than the server's
					// maximum payload) is answered with an error. Before, both
					// left the caller waiting for its timeout.
					if response == nil {
						response = []byte{}
					}
					pubErr := eventBus.Publish(msg.Reply, response)
					if pubErr == nil {
						return
					}
					// The handler ran, but its caller got an error: the
					// statistics count the run, already recorded, as one.
					metrics.recordError(fmt.Errorf("the response could not be sent: %w", pubErr))
					logger.Error("Failed to publish response", "service", serviceName, "module", modName,
						"response_size", len(response), "error", pubErr)
					// The message is the reason alone: the client's
					// ErrReplyFailed already says what happened.
					replyMsg := frameworkErrorReply(msg.Reply, types.ErrorTypeReplyFailed, pubErr.Error())
					if errPubErr := eventBus.PublishMsg(replyMsg); errPubErr != nil {
						logger.Error("Failed to publish error response", "service", serviceName, "module", modName, "error", errPubErr)
					}
				}

				// Create NATS request-reply subscription with queue group for "at most one" delivery
				sub, err := eventBus.QueueSubscribe(entry.Subject, queueGroup, func(reqCtx context.Context, msg *types.Msg) {
					arrival := time.Now()
					SubmitRequestToPool(pool, eventBus, logger, reporter, msg, func() { handleRequest(reqCtx, msg, arrival) })
				})
				if err != nil {
					return fmt.Errorf("failed to subscribe to %s: %w", entry.Subject, err)
				}
				if err := applyPendingLimits(sub, entry.Options, true); err != nil {
					if uerr := sub.Unsubscribe(); uerr != nil {
						logger.Warn("Failed to unsubscribe after pending limit error", "subject", entry.Subject, "error", uerr)
					}
					return fmt.Errorf("failed to set pending limits on %s: %w", entry.Subject, err)
				}

				lm.mu.Lock()
				lm.subscriptions[moduleName] = append(lm.subscriptions[moduleName], sub)
				lm.subRecords = append(lm.subRecords, &subscriptionRecord{
					kind: "request_reply", module: modName, name: serviceName,
					subject: entry.Subject, queueGroup: queueGroup, sub: sub, pool: pool, reporter: reporter, metrics: metrics,
				})
				lm.mu.Unlock()

			case types.ServiceTypeQueueGroup:
				// Create NATS queue group subscription
				// Iterate over all queue group handler pairs
				for _, pair := range entry.QueueHandlers {
					queueGroup := pair.QueueGroup
					handler := pair.Handler
					serviceName := entry.Name
					modName := moduleName
					eventBus := lm.eventBus
					logger := lm.logger

					// One bounded worker pool per queue group subscription,
					// serial unless the pair opted in to concurrency.
					pool := lm.newPool(pair.Options, false, logger, modName, "queue_group", serviceName, queueGroup)
					reporter := newOverloadReporter(logger, "service", serviceName, "queueGroup", queueGroup)
					if len(entry.QueueHandlers) > 1 {
						// Every group receives every message, and the sender is
						// told the message was delivered when any group accepted
						// it (queueGroupClient), so this group's rejection would
						// otherwise go unnoticed.
						reporter.RejectMessage = QueueGroupFanOutRejectMessage
					}

					sub, err := eventBus.QueueSubscribe(entry.Subject, queueGroup, func(reqCtx context.Context, msg *types.Msg) {
						// Hand the message to the pool first: the ACK means
						// "accepted for processing", and a rejected message is
						// answered with an error instead, so the sender can
						// tell the two apart and re-send.
						//
						// If the ACK itself cannot be sent, the sender will
						// time out and re-send, so the handler is skipped to
						// avoid handling the message twice. The job waits for
						// the ACK outcome before deciding, so a worker that
						// picks the message up right away cannot run ahead
						// of a failed ACK.
						ackDone := make(chan struct{})
						var skip atomic.Bool
						accepted := submitToPool(pool, eventBus, logger, reporter, msg, func() {
							<-ackDone
							if skip.Load() {
								return
							}
							if err := invokeMsgHandler(reqCtx, handler, msg); err != nil {
								logger.Error("QueueGroup handler error",
									append([]any{"service", serviceName, "module", modName, "queueGroup", queueGroup, "subject", msg.Subject}, handlerErrorFields(err)...)...)
							}
						})
						if !accepted {
							return
						}
						if msg.Reply == "" {
							close(ackDone) // optimistic publish: nothing to ACK
							return
						}

						// Send ACK before processing completes (fire-and-forget semantics)
						if pubErr := eventBus.Publish(msg.Reply, []byte{}); pubErr != nil {
							skip.Store(true)
							logger.Error("Failed to send ACK for QueueGroup message; handler skipped so the re-sent message is not handled twice",
								"service", serviceName,
								"queueGroup", queueGroup,
								"error", pubErr)
						}
						close(ackDone)
					})
					if err != nil {
						return fmt.Errorf("failed to queue subscribe to %s (queue: %s): %w", entry.Subject, queueGroup, err)
					}
					if err := applyPendingLimits(sub, pair.Options, false); err != nil {
						if uerr := sub.Unsubscribe(); uerr != nil {
							logger.Warn("Failed to unsubscribe after pending limit error", "subject", entry.Subject, "queueGroup", queueGroup, "error", uerr)
						}
						return fmt.Errorf("failed to set pending limits on %s (queue: %s): %w", entry.Subject, queueGroup, err)
					}

					lm.mu.Lock()
					lm.subscriptions[moduleName] = append(lm.subscriptions[moduleName], sub)
					lm.subRecords = append(lm.subRecords, &subscriptionRecord{
						kind: "queue_group", module: modName, name: serviceName,
						subject: entry.Subject, queueGroup: queueGroup, sub: sub, pool: pool, reporter: reporter,
					})
					lm.mu.Unlock()
				}

			case types.ServiceTypeStreamConsumer:
				// Setup JetStream stream consumer. Retried while JetStream is
				// not ready (see retryStreamSetup): the fetch loop starts only
				// after the last JetStream call, so a failed attempt leaves
				// nothing running.
				if err := lm.retryStreamSetup(ctx, "set up stream consumer "+entry.Name, func(ctx context.Context) error {
					return lm.setupStreamConsumer(ctx, entry)
				}); err != nil {
					return fmt.Errorf("failed to setup stream consumer %s: %w", entry.Name, err)
				}

			case types.ServiceTypeCron:
				// Setup server-side cron schedule + durable consumer, retried
				// like a stream consumer.
				if err := lm.retryStreamSetup(ctx, "set up cron service "+entry.Name, func(ctx context.Context) error {
					return lm.setupCronService(ctx, entry)
				}); err != nil {
					return fmt.Errorf("failed to setup cron service %s: %w", entry.Name, err)
				}
				registeredCronStreams[types.CronStreamName(entry.ModuleName, entry.Name)] = struct{}{}
			}
		}
	}

	// Best-effort: warn about cron schedules left orphaned by a removed
	// registration. Only meaningful when cron services are in use.
	if len(registeredCronStreams) > 0 {
		lm.warnOrphanedCronStreams(ctx, registeredCronStreams)
	}

	// Setup event consumer subscriptions from EventRegistry.
	// Uses QueueSubscribe to enable load balancing across multiple consumer instances
	// in the same queue group (defaults to module name if not specified).
	// This ensures only one consumer in the queue group processes each event.
	if lm.eventRegistry != nil {
		consumers := lm.eventRegistry.Entries()
		for _, consumer := range consumers {
			if lm.isIdle(consumer.Module.Name()) {
				continue
			}
			lm.logger.Debug("Setting up event subscription",
				"consumer_module", consumer.Module.Name(),
				"event_module", consumer.EventDef.ModuleName,
				"event", consumer.EventDef.Name,
				"subject", consumer.EventDef.Subject,
				"queue_group", consumer.QueueGroup)

			// Capture handler to avoid closure issues
			handler := consumer.Handler
			eventBus := lm.eventBus
			logger := lm.logger
			eventName := consumer.EventDef.Name
			consumerModule := consumer.Module.Name()
			queueGroup := consumer.QueueGroup

			// One bounded worker pool per event consumer subscription, serial
			// unless the registration opted in to concurrency. A full pool
			// applies back-pressure instead of dropping an event, also one
			// that carries a reply subject (see SubmitEventToPool).
			pool := lm.newPool(consumer.Options, false, logger, consumerModule, "event_consumer", eventName, queueGroup)
			reporter := newOverloadReporter(logger, "consumer_module", consumerModule, "event", eventName)

			sub, err := eventBus.QueueSubscribe(consumer.EventDef.Subject, queueGroup, func(ctx context.Context, msg *types.Msg) {
				SubmitEventToPool(pool, logger, reporter, func() {
					if err := invokeMsgHandler(ctx, handler, msg); err != nil {
						logger.Error("Event consumer handler error",
							append([]any{"consumer_module", consumerModule, "event", eventName, "subject", msg.Subject}, handlerErrorFields(err)...)...)
					}
				})
			})
			if err != nil {
				return fmt.Errorf("failed to subscribe to event %s.%s: %w",
					consumer.EventDef.ModuleName, consumer.EventDef.Name, err)
			}
			if err := applyPendingLimits(sub, consumer.Options, false); err != nil {
				if uerr := sub.Unsubscribe(); uerr != nil {
					logger.Warn("Failed to unsubscribe after pending limit error", "subject", consumer.EventDef.Subject, "error", uerr)
				}
				return fmt.Errorf("failed to set pending limits on event %s.%s: %w",
					consumer.EventDef.ModuleName, consumer.EventDef.Name, err)
			}

			lm.mu.Lock()
			lm.subscriptions[consumer.Module.Name()] = append(lm.subscriptions[consumer.Module.Name()], sub)
			lm.subRecords = append(lm.subRecords, &subscriptionRecord{
				kind: "event_consumer", module: consumerModule, name: consumer.EventDef.ModuleName + "." + eventName,
				subject: consumer.EventDef.Subject, queueGroup: queueGroup, sub: sub, pool: pool, reporter: reporter,
			})
			lm.mu.Unlock()
		}

		// Setup event stream consumers from EventRegistry.
		// These use JetStream durable pull consumers for at-least-once delivery.
		// Durable names are planned for all registrations at once so that legacy
		// durables shared between registrations can be recognized.
		streamConsumers := streamEvents
		if len(streamConsumers) > 0 {
			var durables []eventStreamDurable
			if err := lm.retryJetStream(ctx, "plan event stream consumers", func(ctx context.Context) error {
				var err error
				durables, err = lm.planEventStreamDurables(ctx, streamConsumers)
				return err
			}); err != nil {
				return fmt.Errorf("failed to plan event stream consumers: %w", err)
			}
			for i, entry := range streamConsumers {
				if entry.Module != nil && lm.isIdle(entry.Module.Name()) {
					continue
				}
				if err := lm.retryStreamSetup(ctx, "set up event stream consumer "+entry.EventDef.Name, func(ctx context.Context) error {
					return lm.setupEventStreamConsumer(ctx, entry, durables[i])
				}); err != nil {
					return fmt.Errorf("failed to setup event stream consumer for %s.%s: %w",
						entry.EventDef.ModuleName, entry.EventDef.Name, err)
				}
			}
			// Every consumer is set up, so the legacy migration is finished on
			// each of these streams; later boots only report leftovers.
			// Not for a stream with an idle consumer, whose legacy position
			// only the process that runs it can carry over.
			lm.markLegacyMigrationDone(ctx, streamConsumers, lm.withoutIdleStreams(streamConsumers, durables))
		}
	}

	// Best-effort: give streams that only idle modules consume the subjects back
	// that a process of an earlier version removed.
	lm.restoreIdleStreams(ctx, streamServices, streamEvents)

	// Best-effort: report streams and durable consumers the framework created
	// for a registration that this application no longer has.
	lm.ReportLeftovers(ctx)

	// Services protocol responders, after every request-reply subscription is
	// recorded so stats are never requested for an unknown endpoint.
	if err := lm.setupServiceDiscovery(); err != nil {
		return fmt.Errorf("failed to set up service discovery: %w", err)
	}

	lm.logger.Debug("NATS subscriptions setup complete")
	return nil
}

// Stop stops all modules in reverse dependency order
func (lm *lifecycleManager) Stop(ctx context.Context) error {
	lm.logger.Info("Stopping all modules")
	lm.ResetStopBudget()

	// 1. Stop taking new messages and wait for in-flight handlers, with the
	//    runtime context still live so they can finish their work.
	if err := lm.teardownNATSSubscriptions(ctx); err != nil {
		lm.logger.Error("Error tearing down NATS subscriptions", "error", err)
	}

	// 2. Only now cancel the runtime context: anything still running after the
	//    drain budget is told to stop, and channel routers exit.
	lm.cancelRuntime()
	lm.mu.Lock()
	cancelRouters := lm.cancelRouters
	lm.cancelRouters = nil
	lm.mu.Unlock()
	if cancelRouters != nil {
		cancelRouters()
	}

	// Get modules in reverse dependency order
	ordered, err := registry.ResolveDependencies(lm.registry)
	if err != nil {
		return fmt.Errorf("failed to resolve dependencies: %w", err)
	}

	// Reverse the order for shutdown
	for i, j := 0, len(ordered)-1; i < j; i, j = i+1, j-1 {
		ordered[i], ordered[j] = ordered[j], ordered[i]
	}

	// Stop each regular module (skip middleware modules)
	var errors []error
	for _, module := range ordered {
		// Skip middleware modules (stopped last)
		if _, ok := module.(types.MiddlewareModule); ok {
			continue
		}

		if lm.isIdle(module.Name()) {
			continue
		}

		if err := lm.stopModule(ctx, module); err != nil {
			errors = append(errors, err)
		}
	}

	// Stop middleware modules (in reverse registration order)
	if lm.middlewareChain != nil {
		middlewares := lm.middlewareChain.Middlewares()
		for i := len(middlewares) - 1; i >= 0; i-- {
			mw := middlewares[i]
			if err := lm.stopMiddlewareModule(ctx, mw, false); err != nil {
				errors = append(errors, err)
			}
		}
	}

	// Stop plugin modules LAST (in reverse registration order)
	if err := lm.stopPlugins(ctx); err != nil {
		errors = append(errors, err)
	}

	// Report how modules used their boundaries during the run, then forget
	// them: after Stop there is no started module to report on.
	lm.logBoundarySummary()
	lm.mu.Lock()
	lm.boundaries = make(map[string]*boundary.Recorder)
	lm.moduleBuses = make(map[string]types.EventBus)
	lm.mu.Unlock()

	// Signal shutdown complete
	lm.shutdownOnce.Do(func() {
		close(lm.shutdownCh)
	})

	if len(errors) > 0 {
		return monoerrors.AggregateErrors(errors)
	}

	lm.logger.Info("All modules stopped successfully")
	return nil
}

// stopModule stops a single module with panic recovery. A Stop that does not
// return after its context ended is abandoned (see RunStop), and so is a
// middleware hook called before or after it (see runStopHooks). The error of
// such a hook is returned beside that of the module.
func (lm *lifecycleManager) stopModule(ctx context.Context, module types.Module) (err error) {
	moduleName := module.Name()
	var hookErrs []error
	defer func() {
		if len(hookErrs) > 0 {
			err = errors.Join(append([]error{err}, hookErrs...)...)
		}
	}()

	lm.logger.Info("Stopping module", "module", moduleName)

	// Notify middleware before stopping module
	if lm.middlewareChain != nil {
		event := types.ModuleLifecycleEvent{
			Type:       types.ModuleStoppingEvent,
			ModuleName: moduleName,
			Metadata:   make(map[string]any),
		}
		hookErrs = append(hookErrs, lm.runStopHooks(ctx, event)...)
	}

	panicValue, err := lm.RunStop(ctx, "module", moduleName, module.Stop)
	if panicValue != nil {
		lm.logger.Error("Module panic during stop", "module", moduleName, "panic", panicValue)
		return monoerrors.WrapModulePanic(moduleName, "stop", panicValue)
	}
	if err != nil {
		lm.logger.Error("Module stop failed", "module", moduleName, "error", err)

		// Notify middleware of module stopped with error
		if lm.middlewareChain != nil {
			event := types.ModuleLifecycleEvent{
				Type:       types.ModuleStoppedEvent,
				ModuleName: moduleName,
				Error:      err,
				Metadata:   make(map[string]any),
			}
			hookErrs = append(hookErrs, lm.runStopHooks(ctx, event)...)
		}

		return monoerrors.WrapModuleStopFailed(moduleName, err)
	}

	// Notify middleware of module stopped successfully
	if lm.middlewareChain != nil {
		event := types.ModuleLifecycleEvent{
			Type:       types.ModuleStoppedEvent,
			ModuleName: moduleName,
			Error:      nil,
			Metadata:   make(map[string]any),
		}
		hookErrs = append(hookErrs, lm.runStopHooks(ctx, event)...)
	}

	lm.logger.Info("Module stopped", "module", moduleName)
	return nil
}

// stopMiddlewareModule stops a single middleware module with panic recovery.
// For the rollback of a failed Start, a middleware that can tell it from the
// final stop (types.RollbackAwareMiddleware) gets RollbackStart instead of
// Stop, so that it can be started again. A Stop that does not return after
// its context ended is abandoned (see RunStop).
func (lm *lifecycleManager) stopMiddlewareModule(ctx context.Context, mw types.MiddlewareModule, rollback bool) error {
	moduleName := mw.Name()

	lm.logger.Info("Stopping middleware module", "module", moduleName)

	stop := mw.Stop
	var afterAbandoned func()
	if aware, ok := mw.(types.RollbackAwareMiddleware); ok && rollback {
		stop = aware.RollbackStart
		// A RollbackStart that is abandoned and returns later still owes
		// the middleware its final Stop.
		afterAbandoned = func() { lm.OweFinalStop(mw) }
	}
	panicValue, err := lm.RunStopThen(ctx, "middleware module", moduleName, stop, afterAbandoned)
	if panicValue != nil {
		lm.logger.Error("Middleware module panic during stop", "module", moduleName, "panic", panicValue)
		return monoerrors.WrapModulePanic(moduleName, "stop", panicValue)
	}
	if err != nil {
		lm.logger.Error("Middleware module stop failed", "module", moduleName, "error", err)
		return fmt.Errorf("failed to stop middleware module %s: %w", moduleName, err)
	}

	lm.logger.Info("Middleware module stopped", "module", moduleName)
	return nil
}

// moduleStopReserve is the most of the Stop context's remaining time that the
// drain leaves for module, middleware and plugin Stop. The reserve is the
// smaller of this and a quarter of the remaining time, so a short shutdown
// timeout keeps most of its drain while a long one still leaves modules a
// live context after a stuck handler used the whole drain budget.
const moduleStopReserve = 5 * time.Second

// drainDeadline returns the drain budget for a Stop with the given context:
// the configured drain timeout, capped at the context's remaining time minus
// the module Stop reserve (min(moduleStopReserve, remaining/4)).
func (lm *lifecycleManager) drainDeadline(ctx context.Context) time.Duration {
	budget := lm.drainBudget()
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining < 0 {
			remaining = 0
		}
		capped := remaining - min(moduleStopReserve, remaining/4)
		if capped < budget {
			budget = capped
		}
	}
	return budget
}

// teardownNATSSubscriptions stops the framework from taking new messages and
// waits for the work already accepted to finish.
//
// It cancels the fetch context (stream, event stream and cron loops stop
// fetching) and waits for the fetch loop handlers still in flight while every
// responder is still subscribed, then drains the subscriptions module by
// module in reverse dependency order: a module's subscriptions are drained
// and its worker pools emptied before the modules it depends on are touched,
// so a handler that calls another module's service while finishing still
// finds a responder. Each module's subscriptions are drained concurrently and
// waited for until they are invalid (nats.go's Drain returns before the
// buffered messages have been delivered), then its pools run their in-flight
// and queued handlers. One drain budget (drainDeadline) covers all of it, and
// the runtime context is not cancelled here, so handlers finish with a live
// context. What has not finished when the budget runs out is counted and
// logged.
func (lm *lifecycleManager) teardownNATSSubscriptions(ctx context.Context) error {
	lm.logger.Debug("Tearing down NATS subscriptions")

	// One budget for everything below.
	budget := lm.drainDeadline(ctx)
	drainCtx, cancelDrain := context.WithTimeout(ctx, budget)
	defer cancelDrain()

	// Stop fetch loops from taking new batches (no deletion - durable!). The
	// fetch context is cancelled under the lock so that beginHandler, which
	// checks it under the same lock, cannot admit a handler afterwards.
	lm.mu.Lock()
	if lm.cancelFetch != nil {
		lm.cancelFetch()
	}
	streamConsumers := make(map[string]context.CancelFunc, len(lm.streamConsumers))
	for k, v := range lm.streamConsumers {
		streamConsumers[k] = v
	}
	subscriptions := make(map[string][]types.Subscription, len(lm.subscriptions))
	for k, v := range lm.subscriptions {
		subscriptions[k] = v
	}
	pools := make(map[string][]*workerpool.Pool, len(lm.pools))
	for k, v := range lm.pools {
		pools[k] = v
	}
	lm.mu.Unlock()

	for name, cancel := range streamConsumers {
		lm.logger.Debug("Stopping stream consumer", "service", name)
		cancel()
	}

	// Wait for the handlers the fetch loops are still running, before any
	// subscription is drained: those handlers may call other modules'
	// services and must still find a responder. No new one can be admitted
	// (see beginHandler). The loop goroutines themselves are not waited for:
	// a Fetch blocked on the server returns after at most the fetch timeout
	// and the loop then exits without handling what it fetched.
	loopsRunning := lm.waitInFlightHandlers(drainCtx)
	// Hand the pinned consumers over now rather than after their TTL.
	lm.unpinConsumers(ctx)

	// Drain module by module, dependents first; modules unknown to the
	// registry (plugins) come last, in name order for determinism.
	var subsTotal, notDrained, poolsBusy int
	for _, module := range lm.drainOrder(subscriptions, pools) {
		subs := subscriptions[module]
		subsTotal += len(subs)
		notDrained += drainSubscriptions(drainCtx, lm.logger, module, subs)
		poolsBusy += closeWorkerPools(drainCtx, pools[module])
	}

	switch {
	case notDrained > 0 || poolsBusy > 0 || loopsRunning > 0:
		lm.logger.Warn("Shutdown drain incomplete; stopping modules anyway",
			"subscriptions_not_drained", notDrained,
			"pools_still_busy", poolsBusy,
			"fetch_loop_handlers_still_running", loopsRunning,
			"drain_timeout", budget)
	case ctx.Err() != nil:
		lm.logger.Warn("Drain interrupted by context cancellation")
	default:
		lm.logger.Info("NATS subscriptions teardown complete", "subscriptions", subsTotal)
	}
	return nil
}

// drainOrder returns the modules that own subscriptions or pools in the order
// they are drained: reverse dependency order (dependents before the modules
// they call), then any remaining owner (plugins) in name order.
func (lm *lifecycleManager) drainOrder(subscriptions map[string][]types.Subscription, pools map[string][]*workerpool.Pool) []string {
	owners := make(map[string]bool, len(subscriptions)+len(pools))
	for m := range subscriptions {
		owners[m] = true
	}
	for m := range pools {
		owners[m] = true
	}

	var order []string
	if lm.registry != nil {
		if ordered, err := registry.ResolveDependencies(lm.registry); err == nil {
			for i := len(ordered) - 1; i >= 0; i-- {
				name := ordered[i].Name()
				if owners[name] {
					order = append(order, name)
					delete(owners, name)
				}
			}
		}
	}
	rest := make([]string, 0, len(owners))
	for m := range owners {
		rest = append(rest, m)
	}
	sort.Strings(rest)
	return append(order, rest...)
}

// drainSubscriptions drains one module's subscriptions concurrently and waits,
// until ctx is done, for each to become invalid. It returns the number still
// valid afterwards.
func drainSubscriptions(ctx context.Context, logger types.Logger, module string, subs []types.Subscription) int {
	if len(subs) == 0 {
		return 0
	}
	var wg sync.WaitGroup
	for _, sub := range subs {
		wg.Add(1)
		go func(s types.Subscription) {
			defer wg.Done()
			if err := s.Drain(); err != nil {
				logger.Error("Failed to drain subscription", "module", module, "error", err)
				return
			}
			waitSubscriptionDrained(ctx, s)
		}(sub)
	}
	wg.Wait()

	notDrained := 0
	for _, s := range subs {
		if s.IsValid() {
			notDrained++
		}
	}
	if notDrained == 0 {
		logger.Debug("Subscriptions drained", "module", module, "subscriptions", len(subs))
	}
	return notDrained
}

// waitInFlightHandlers waits until no stream, event stream or cron handler is
// running, or ctx is done. It returns the number still running.
func (lm *lifecycleManager) waitInFlightHandlers(ctx context.Context) int {
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		n := lm.inFlightHandlers.Load()
		if n <= 0 {
			return 0
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return int(lm.inFlightHandlers.Load())
		}
	}
}

// isBenignFetchError reports whether a fetch error only means "no messages
// within the wait", which is not worth an error log line.
//
// Fetch is deliberately bounded with FetchMaxWait rather than a context:
// jetstream.FetchContext keeps the server-side pull request open for its
// default 30s expiry, so messages the server delivers after the context ends
// go to an inbox nobody reads and only come back after AckWait. A Fetch
// blocked on the server therefore returns on its own after at most the fetch
// timeout; Stop does not wait for it (see teardownNATSSubscriptions).
func isBenignFetchError(err error) bool {
	return errors.Is(err, nats.ErrTimeout) || errors.Is(err, jetstream.ErrNoMessages)
}

// drainPollInterval is how often a draining subscription is checked for
// completion.
const drainPollInterval = 10 * time.Millisecond

// waitSubscriptionDrained blocks until the subscription reports it is no
// longer valid (its drain has completed and every buffered message has been
// delivered) or ctx is done.
func waitSubscriptionDrained(ctx context.Context, sub types.Subscription) {
	ticker := time.NewTicker(drainPollInterval)
	defer ticker.Stop()
	for sub.IsValid() {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// closeWorkerPools stops the given worker pools from taking new messages and
// waits for their in-flight and queued handlers to finish, until ctx is done.
// It returns the number of pools that were still busy at that point.
func closeWorkerPools(ctx context.Context, pools []*workerpool.Pool) int {
	if len(pools) == 0 {
		return 0
	}
	var wg sync.WaitGroup
	var stillBusy atomic.Int32
	for _, pool := range pools {
		wg.Add(1)
		go func(p *workerpool.Pool) {
			defer wg.Done()
			if err := p.Close(ctx); err != nil {
				stillBusy.Add(1)
			}
		}(pool)
	}
	wg.Wait()
	return int(stillBusy.Load())
}

// rollback stops all started modules in reverse order
func (lm *lifecycleManager) rollback(ctx context.Context, started []string, originalErr error) error {
	lm.logger.Error("Rolling back module startup", "error", originalErr, "started", len(started))

	// Stop modules in reverse order
	for i := len(started) - 1; i >= 0; i-- {
		moduleName := started[i] //nolint:gosec // G602: bounds are checked by loop condition (i >= 0)
		module, err := lm.registry.Get(moduleName)
		if err != nil {
			lm.logger.Error("Failed to get module during rollback", "module", moduleName, "error", err)
			continue
		}

		if err := lm.stopModule(ctx, module); err != nil {
			lm.logger.Error("Failed to stop module during rollback", "module", moduleName, "error", err)
		}
	}

	return fmt.Errorf("module startup failed, rolled back %d modules: %w", len(started), originalErr)
}

// rollbackStartedInfrastructure stops, after a failed Start, the middleware
// whose Start succeeded (in reverse order) and then every plugin (all of them
// started, or startPlugins would have rolled them back and failed first), and
// forgets the plugin containers, so nothing is left running and a retried
// Start does not start a plugin twice without a Stop in between.
func (lm *lifecycleManager) rollbackStartedInfrastructure(ctx context.Context, startedMiddleware []types.MiddlewareModule) {
	for i := len(startedMiddleware) - 1; i >= 0; i-- {
		mw := startedMiddleware[i]
		err := lm.stopMiddlewareModule(ctx, mw, true)
		if err != nil {
			lm.logger.Error("Failed to stop middleware module during rollback", "module", mw.Name(), "error", err)
		}
		// Stopped through RollbackStart, it still owes its final Stop
		// (see StopRolledBackMiddleware). Not one whose RollbackStart was
		// abandoned: it is still running, and its Stop must not run beside it.
		if _, aware := mw.(types.RollbackAwareMiddleware); aware && !errors.Is(err, monoerrors.ErrStopAbandoned) {
			lm.mu.Lock()
			lm.rolledBack = AppendMiddlewareOnce(lm.rolledBack, mw)
			lm.mu.Unlock()
		}
	}
	lm.rollbackPlugins(ctx, lm.pluginRegistry.List())
}

// lateFinalStopTimeout bounds the final Stop given to a middleware whose
// abandoned RollbackStart returned after the application stopped.
const lateFinalStopTimeout = 5 * time.Second

// OweFinalStop records that mw, whose abandoned RollbackStart has returned,
// is owed its final Stop (see StopRolledBackMiddleware). When the final
// stops were given already, the application has stopped and nothing would
// call it: it is stopped here.
func (lm *lifecycleManager) OweFinalStop(mw types.MiddlewareModule) {
	lm.mu.Lock()
	if !lm.finalStopsGiven {
		lm.rolledBack = AppendMiddlewareOnce(lm.rolledBack, mw)
		lm.mu.Unlock()
		return
	}
	lm.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), lateFinalStopTimeout)
	defer cancel()
	if err := lm.stopMiddlewareModule(ctx, mw, false); err != nil {
		lm.logger.Error("Failed to stop middleware module after its rollback returned", "module", mw.Name(), "error", err)
	}
}

// AppendMiddlewareOnce returns list with mw appended unless it is in it.
func AppendMiddlewareOnce(list []types.MiddlewareModule, mw types.MiddlewareModule) []types.MiddlewareModule {
	for _, have := range list {
		if have == mw {
			return list
		}
	}
	return append(list, mw)
}

// RemoveMiddleware returns list without mw.
func RemoveMiddleware(list []types.MiddlewareModule, mw types.MiddlewareModule) []types.MiddlewareModule {
	kept := list[:0:0]
	for _, have := range list {
		if have != mw {
			kept = append(kept, have)
		}
	}
	return kept
}

// StopRolledBackMiddleware calls Stop on the middleware modules a rollback
// stopped through RollbackStart and that were not started again, in reverse
// registration order. A middleware that was started again is stopped by
// Stop; one whose RollbackStart was abandoned is not among them until it
// has returned (see OweFinalStop).
func (lm *lifecycleManager) StopRolledBackMiddleware(ctx context.Context) error {
	lm.mu.Lock()
	rolledBack := lm.rolledBack
	lm.rolledBack = nil
	lm.finalStopsGiven = true
	lm.mu.Unlock()

	if len(rolledBack) == 0 {
		return nil
	}
	lm.ResetStopBudget()
	// The rollback recorded them in the order it stopped them, the reverse
	// of their registration, which is the order Stop uses.
	var errs []error
	for _, mw := range rolledBack {
		if err := lm.stopMiddlewareModule(ctx, mw, false); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// servesOverNATS reports whether c holds a service that is subscribed over
// NATS: anything but a channel service, which is in-process and has no
// subject.
func servesOverNATS(c types.ServiceContainer) bool {
	for _, e := range c.Entries() {
		if e.Type != types.ServiceTypeChannel {
			return true
		}
	}
	return false
}

// serviceOwners returns the containers whose services are served over NATS,
// keyed by the name their subjects use (services.<name>.<service>): every
// started module and every started plugin (by its Name(), not its alias).
// A plugin that registers services must not share that name with a module
// or with another plugin that registers services, since both would answer on
// the same subjects and queue groups; that fails Start.
func (lm *lifecycleManager) serviceOwners() (map[string]types.ServiceContainer, error) {
	lm.mu.RLock()
	defer lm.mu.RUnlock()
	owners := make(map[string]types.ServiceContainer, len(lm.containers)+len(lm.pluginContainers))
	for k, v := range lm.containers {
		owners[k] = v
	}
	if len(lm.pluginContainers) == 0 {
		return owners, nil
	}
	plugins := lm.pluginRegistry.All()
	pluginOwner := make(map[string]string, len(lm.pluginContainers)) // name -> alias
	for _, alias := range lm.pluginRegistry.List() {
		c, ok := lm.pluginContainers[alias]
		if !ok || c == nil || !servesOverNATS(c) {
			continue
		}
		name := plugins[alias].Name()
		if other, dup := pluginOwner[name]; dup {
			return nil, fmt.Errorf("plugins %q and %q both register services as %q: their subjects (services.%s.<service>) would collide; give the plugins distinct names",
				other, alias, name, name)
		}
		if _, dup := owners[name]; dup {
			return nil, fmt.Errorf("plugin %q registers services as %q, the name of a module: their subjects (services.%s.<service>) would collide; give the plugin a distinct name",
				alias, name, name)
		}
		pluginOwner[name] = alias
		owners[name] = c
	}
	return owners, nil
}

// WaitForShutdown blocks until shutdown signal or context cancellation
func (lm *lifecycleManager) WaitForShutdown(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-lm.shutdownCh:
		return nil
	}
}

// GetRuntimeContext returns the context that is passed to message handlers.
// This context is cancelled when the framework shuts down.
func (lm *lifecycleManager) GetRuntimeContext() context.Context {
	lm.mu.RLock()
	defer lm.mu.RUnlock()
	return lm.runtimeCtx
}

// GetServiceContainer returns the service container for a registered module.
// Returns nil if the module is not found or hasn't been started yet.
func (lm *lifecycleManager) GetServiceContainer(moduleName string) types.ServiceContainer {
	lm.mu.RLock()
	defer lm.mu.RUnlock()
	return lm.containers[moduleName]
}

// GetPlugin returns the plugin registered under the given alias.
// Returns nil if no plugin with that alias exists.
func (lm *lifecycleManager) GetPlugin(alias string) types.PluginModule {
	plugin, err := lm.pluginRegistry.Get(alias)
	if err != nil {
		return nil
	}
	return plugin
}

// GetPluginContainer returns the service container for a registered plugin.
// Returns nil if the plugin is not found or hasn't been started yet.
func (lm *lifecycleManager) GetPluginContainer(alias string) types.ServiceContainer {
	lm.mu.RLock()
	defer lm.mu.RUnlock()
	return lm.pluginContainers[alias]
}

// startPlugins initializes and starts all registered plugins.
// Plugins start before middleware modules and regular modules.
func (lm *lifecycleManager) startPlugins(ctx context.Context) error {
	aliases := lm.pluginRegistry.List()
	if len(aliases) == 0 {
		return nil
	}

	plugins := lm.pluginRegistry.All()
	lm.logger.Info("Starting plugins", "count", len(aliases))

	startedAliases := []string{}

	for _, alias := range aliases {
		plugin := plugins[alias]
		if err := lm.startPlugin(ctx, plugin, alias); err != nil {
			// Rollback already started plugins, with a context that has
			// not ended with the start (see RollbackContext).
			rollbackCtx, cancel := RollbackContext(ctx)
			lm.rollbackPlugins(rollbackCtx, startedAliases)
			cancel()
			return err
		}
		startedAliases = append(startedAliases, alias)
	}

	return nil
}

// startPlugin executes the initialization sequence for a single plugin.
func (lm *lifecycleManager) startPlugin(ctx context.Context, plugin types.PluginModule, alias string) (err error) {
	start := time.Now()

	// Panic recovery
	defer func() {
		if r := recover(); r != nil {
			err = monoerrors.WrapPluginStartFailed(alias, fmt.Errorf("panic: %v", r))
			lm.logger.Error("Plugin panic during start", "alias", alias, "panic", r)
		}
	}()

	lm.logger.Info("Starting plugin", "alias", alias, "module", plugin.Name())

	if err := lm.checkJetStreamRequired(plugin); err != nil {
		return monoerrors.WrapPluginStartFailed(alias, err)
	}

	// Step 0: Create dedicated ServiceContainer for plugin.
	// Note: Middleware chain is NOT set on plugin containers - plugins are
	// explicitly excluded from middleware hooks by design (see pkg/types/plugin.go).
	// This means service registrations in plugins won't be intercepted by middleware.
	pluginContainer := container.New(lm.logger.WithModule(plugin.Name()))
	if err := pluginContainer.BindModule(plugin); err != nil {
		return monoerrors.WrapPluginStartFailed(alias, err)
	}
	pluginContainer.SetEventBus(lm.eventBus)
	lm.applyJetStreamAvailability(pluginContainer)

	// Step 1: Inject container into plugin
	plugin.SetContainer(pluginContainer)

	// Step 1b: Set EventBus on plugin (if EventBusAwareModule)
	if eventBusAware, ok := plugin.(types.EventBusAwareModule); ok {
		eventBusAware.SetEventBus(lm.eventBus)
	}

	lm.mu.Lock()
	lm.pluginContainers[alias] = pluginContainer
	lm.mu.Unlock()

	// Step 2: Register services (if ServiceProviderModule)
	if serviceProvider, ok := plugin.(types.ServiceProviderModule); ok {
		if err := serviceProvider.RegisterServices(pluginContainer); err != nil {
			return monoerrors.WrapPluginStartFailed(alias, err)
		}
	}

	// Step 3: Start the plugin
	if err := plugin.Start(ctx); err != nil {
		return monoerrors.WrapPluginStartFailed(alias, err)
	}

	lm.logger.Info("Plugin started", "alias", alias, "module", plugin.Name(), "duration", time.Since(start))
	return nil
}

// stopPlugins stops all plugins in reverse registration order.
func (lm *lifecycleManager) stopPlugins(ctx context.Context) error {
	aliases := lm.pluginRegistry.List()
	if len(aliases) == 0 {
		return nil
	}

	plugins := lm.pluginRegistry.All()
	var errors []error

	lm.logger.Info("Stopping plugins", "count", len(aliases))

	// Reverse order
	for i := len(aliases) - 1; i >= 0; i-- {
		alias := aliases[i]
		plugin := plugins[alias]

		if err := lm.stopPlugin(ctx, plugin, alias); err != nil {
			errors = append(errors, err)
		}
	}

	if len(errors) > 0 {
		return monoerrors.AggregateErrors(errors)
	}
	return nil
}

// stopPlugin stops a single plugin with panic recovery. A Stop that does not
// return after its context ended is abandoned (see RunStop).
func (lm *lifecycleManager) stopPlugin(ctx context.Context, plugin types.PluginModule, alias string) error {
	lm.logger.Info("Stopping plugin", "alias", alias, "module", plugin.Name())

	panicValue, err := lm.RunStop(ctx, "plugin", alias, plugin.Stop)
	if panicValue != nil {
		lm.logger.Error("Plugin panic during stop", "alias", alias, "panic", panicValue)
		return monoerrors.WrapPluginStopFailed(alias, fmt.Errorf("panic: %v", panicValue))
	}
	if err != nil {
		lm.logger.Error("Plugin stop failed", "alias", alias, "error", err)
		return monoerrors.WrapPluginStopFailed(alias, err)
	}

	lm.logger.Info("Plugin stopped", "alias", alias, "module", plugin.Name())
	return nil
}

// rollbackPlugins stops all started plugins in reverse order during startup failure.
// It also cleans up the pluginContainers map to remove stale references.
func (lm *lifecycleManager) rollbackPlugins(ctx context.Context, startedAliases []string) {
	if len(startedAliases) == 0 {
		return
	}

	lm.logger.Error("Rolling back plugin startup", "started", len(startedAliases))
	plugins := lm.pluginRegistry.All()

	for i := len(startedAliases) - 1; i >= 0; i-- {
		alias := startedAliases[i]
		plugin := plugins[alias]
		if err := lm.stopPlugin(ctx, plugin, alias); err != nil {
			lm.logger.Error("Failed to stop plugin during rollback", "alias", alias, "error", err)
		}
		// Clean up container reference
		lm.mu.Lock()
		delete(lm.pluginContainers, alias)
		lm.mu.Unlock()
	}
}

// setupStreamConsumer sets up a JetStream stream consumer with stream/consumer creation
// and starts the fetch loop goroutine.
func (lm *lifecycleManager) setupStreamConsumer(ctx context.Context, entry *types.ServiceEntry) error {
	cfg := entry.StreamConsumerConfig
	if cfg == nil {
		return fmt.Errorf("stream consumer config is nil for service %s", entry.Name)
	}

	// Get JetStream from EventBus
	es, err := lm.eventBus.EventStream()
	if err != nil {
		return fmt.Errorf("failed to get JetStream from EventBus: %w", err)
	}

	// Create/Update Stream (idempotent)
	// Use the embedded Stream config - subjects are already populated during registration
	streamCfg := lm.sharedStreamConfig(cfg.Stream)
	// Apply defaults for zero values if user didn't specify
	if streamCfg.Retention == 0 {
		streamCfg.Retention = types.LimitsPolicy
	}
	if streamCfg.Storage == 0 {
		streamCfg.Storage = types.FileStorage
	}
	streamCfg.Replicas = lm.streamReplicas(streamCfg.Replicas)
	// A sealed stream is written with the settings sealing switches on.
	streamCfg = SealedStreamConfig(streamCfg)
	// A stream shared with other registrations is written with the subjects
	// of all of them, and marked as created by the framework.
	owner := StreamConsumerServiceOwner(entry)
	streamCfg.Subjects = lm.streamPlan.Subjects(streamCfg.Name, streamCfg.Subjects)
	streamCfg.Metadata = WithRegistrationMarker(streamCfg.Metadata, lm.streamPlan.Marker(streamCfg.Name, owner))
	if streamCfg.Metadata, err = lm.keepLegacyMigrationMarker(ctx, es, streamCfg.Name, streamCfg.Metadata); err != nil {
		return err
	}
	// A rejection the configuration alone does not explain (a setting NATS
	// cannot change, subjects another stream holds, consumer limits an
	// existing consumer exceeds) is returned as an error that does.
	stream, err := lm.WriteStream(ctx, es, streamCfg, owner)
	if err != nil {
		return fmt.Errorf("failed to create stream %s: %w", cfg.Stream.Name, err)
	}
	// On a shared stream, the durables that already exist get their filter
	// before this registration's consumer is created.
	if err := lm.streamPlan.FilterExistingConsumers(ctx, cfg.Stream.Name, stream); err != nil {
		return err
	}

	// Create/Update Consumer (idempotent)
	consumerName := StreamConsumerServiceDurable(entry)
	// On a shared stream the consumer is filtered on the service's own
	// subjects; the marker lets a later start recognise it.
	consumerCfg := lm.streamPlan.FilterConsumer(cfg.Stream.Name, cfg.Stream.Subjects, cfg.Consumer)
	consumerCfg.Metadata = WithRegistrationMarker(consumerCfg.Metadata, owner)
	// Set required fields that must be managed by the framework. The consumer
	// is durable (Name and Durable both sent), so the server keeps it, and its
	// position, across restarts and idle periods; a caller's Name or Durable
	// is replaced.
	consumerCfg.Name = consumerName
	consumerCfg.Durable = consumerName
	if consumerCfg.AckPolicy == 0 {
		consumerCfg.AckPolicy = types.AckExplicitPolicy
	}
	consumerCfg = PinConsumer(consumerCfg, *cfg)
	// On a work-queue stream, a consumer that already covers the subjects is
	// named in the error, with the way out (see ensureStreamConsumer).
	consumer, err := lm.ensureStreamConsumer(ctx, es, cfg.Stream.Name, consumerCfg, entry)
	if err != nil {
		return err
	}
	// A durable that inherits an inactivity threshold from its stream's
	// consumer limits is deleted when it is not pulled for that long.
	lm.WarnInheritedInactiveThreshold(owner, streamCfg, consumerCfg)

	// Before the first message is fetched: advisories are not stored for a
	// consumer nobody watches yet.
	record := NewConsumerRecord("stream_consumer", entry.ModuleName, entry.Name, cfg.Stream.Name, consumerName, cfg.DeadLetter)
	record.PinnedTTL = consumerCfg.PinnedTTL
	deadLetters, err := lm.EnsureDeadLetterConsumers(ctx, es, record)
	if err != nil {
		return err
	}
	lm.watchConsumer(record, deadLetters)

	// Start fetch loop goroutine. The loop context only controls fetching;
	// handlers get the runtime context (see runStreamConsumerLoop).
	loopCtx, cancel := lm.newLoopContext()
	lm.mu.Lock()
	lm.streamConsumers[entry.Name] = cancel
	lm.mu.Unlock()

	go lm.runStreamConsumerLoop(loopCtx, consumer, entry, record)

	lm.logger.Info("Stream consumer started",
		"service", entry.Name,
		"stream", cfg.Stream.Name,
		"consumer", consumerName,
		"batch_size", cfg.Fetch.BatchSize)

	return nil
}

// Default acknowledgement parameters for cron consumers, mirroring the
// stream-consumer defaults so retry behaviour is consistent across services.
const (
	defaultCronAckWait        = 30 * time.Second
	defaultCronMaxDeliver     = 3
	defaultCronFetchWait      = 5 * time.Second
	defaultCronMaxMsgsPerSubj = 256
	defaultCronStreamMaxAge   = 0 // unbounded: deleting the schedule message would stop the schedule
)

// setupCronService provisions the server-side cron schedule and, unless the
// service is deprecated, the durable consumer that delivers each occurrence to
// the handler. It reuses the JetStream machinery behind RegisterStreamConsumer:
// a per-service stream with message scheduling enabled, an idempotently
// (re)published schedule message, and a pull-consumer fetch loop.
func (lm *lifecycleManager) setupCronService(ctx context.Context, entry *types.ServiceEntry) error {
	cfg := entry.CronConfig
	if cfg == nil {
		return fmt.Errorf("cron config is nil for service %s", entry.Name)
	}
	if entry.ScheduleSubject == "" {
		return fmt.Errorf("cron schedule subject is empty for service %s", entry.Name)
	}

	es, err := lm.eventBus.EventStream()
	if err != nil {
		return fmt.Errorf("cron service %q requires JetStream (enable it via WithJetStreamStorageDir): %w", entry.Name, err)
	}

	module := entry.ModuleName
	streamName := types.CronStreamName(module, entry.Name)
	targetSubject := entry.Subject
	scheduleSubject := entry.ScheduleSubject
	controlSubject := types.CronControlSubject(targetSubject)

	// The stream covers the schedule/control sub-subjects plus the concrete
	// target subject the server republishes to. Enabling AllowMsgSchedules makes
	// the server implicitly enable AllowRollup (one schedule per subject) and
	// clear DenyPurge, so neither is set explicitly here. MaxMsgsPerSubject bounds
	// the accumulation of delivered ticks without a stream-wide MaxAge, which
	// could otherwise delete the durable schedule message for infrequent
	// schedules.
	streamCfg := types.StreamConfig{
		Name:              streamName,
		Subjects:          []string{targetSubject, types.CronSubjectsWildcard(targetSubject)},
		Retention:         types.LimitsPolicy,
		Storage:           types.FileStorage,
		AllowMsgSchedules: true,
		MaxMsgsPerSubject: defaultCronMaxMsgsPerSubj,
		MaxAge:            defaultCronStreamMaxAge,
		Replicas:          lm.streamReplicas(cfg.Replicas),
	}
	// A source subject under the service's own subjects is already covered
	// by the wildcard, and a stream rejects subjects that overlap each other,
	// so it is not added a second time. The service's own subjects are never
	// reduced, whatever the source subject is.
	if cfg.SourceSubject != "" && !SubjectCovers(types.CronSubjectsWildcard(targetSubject), cfg.SourceSubject) {
		streamCfg.Subjects = append(streamCfg.Subjects, cfg.SourceSubject)
	}
	if cfg.TTL > 0 {
		streamCfg.AllowMsgTTL = true
	}

	if err := lm.WriteCronStream(ctx, es, streamCfg); err != nil {
		// Subjects another stream holds (the stream of a stream consumer
		// service this cron service replaces, for example) have nothing to
		// do with the server version.
		owner := fmt.Sprintf("cron service %s.%s", module, entry.Name)
		if err = lm.streamPlan.ExplainSubjectsOverlap(ctx, es, streamCfg, owner, err); errors.Is(err, monoerrors.ErrStreamSubjectsOverlap) {
			return fmt.Errorf("failed to create cron schedule stream %q: %w", streamName, err)
		}
		if errors.Is(err, monoerrors.ErrMessageSchedulesNotSupported) {
			return fmt.Errorf("failed to create cron schedule stream: %w", err)
		}
		return fmt.Errorf("failed to create cron schedule stream %q (server may not support message schedules; requires nats-server v2.14+): %w", streamName, err)
	}

	// Deprecated: cancel the schedule and do not start a consumer. The purge is
	// idempotent — the server accepts it even when no schedule exists.
	if cfg.Deprecated {
		if err := lm.purgeCronSchedule(ctx, es, controlSubject, scheduleSubject); err != nil {
			return fmt.Errorf("failed to purge deprecated cron schedule %q: %w", entry.Name, err)
		}
		// The purged schedule of a one-shot service must be published again
		// when the registration is enabled once more.
		if types.IsOneShotCronSchedule(cfg.Schedule) {
			if err := WriteOneShotCronRecord(ctx, es, entry, ""); err != nil {
				return fmt.Errorf("failed to clear the one-shot record of deprecated cron service %q: %w", entry.Name, err)
			}
		}
		lm.logger.Info("Cron service deprecated; schedule purged",
			"service", entry.Name,
			"schedule_subject", scheduleSubject)
		return nil
	}

	// Durable pull consumer filtered on the concrete target subject so it never
	// receives the internal schedule/control messages. Durable makes the server
	// keep it, and its position, regardless of inactivity; ensureCronConsumer
	// decides the deliver policy and start position. It is provisioned before
	// the schedule is published, so on a first deployment no occurrence can
	// fire before the consumer's start position is taken.
	consumerName := CronDurable(entry)
	consumerCfg := types.ConsumerConfig{
		Name:          consumerName,
		Durable:       consumerName,
		FilterSubject: targetSubject,
		AckPolicy:     types.AckExplicitPolicy,
		AckWait:       defaultCronAckWait,
		MaxDeliver:    defaultCronMaxDeliver,
	}
	consumer, err := lm.ensureCronConsumer(ctx, es, streamName, consumerCfg, entry)
	if err != nil {
		return fmt.Errorf("failed to provision cron consumer %q: %w", consumerName, err)
	}

	// Publish the schedule message, unless the stream already holds this
	// schedule (see EnsureCronSchedule): publishing it again restarts an
	// interval.
	published, err := EnsureCronSchedule(ctx, es, streamName, entry)
	if hasJetStreamCode(err, schedulePatternInvalid) {
		return fmt.Errorf("failed to set up cron schedule %q (nats-server 2.12 and 2.13 have message schedules but reject those of cron services, "+
			"which need 2.14 or later: check the version of an external server): %w", entry.Name, err)
	}
	if err != nil {
		return fmt.Errorf("failed to set up cron schedule %q: %w", entry.Name, err)
	}
	if published {
		lm.logger.Info("Cron schedule published",
			"service", entry.Name,
			"stream", streamName,
			"schedule", cfg.Schedule)
	}

	// Key the cancel func by a module-qualified, type-prefixed key so a cron
	// service never collides with a same-named service in another module (or a
	// stream consumer), which would overwrite the cancel func and leak this
	// fetch loop past shutdown.
	record := NewConsumerRecord("cron", module, entry.Name, streamName, consumerName, cfg.DeadLetter)
	deadLetters, err := lm.EnsureDeadLetterConsumers(ctx, es, record)
	if err != nil {
		return err
	}
	lm.watchConsumer(record, deadLetters)

	loopCtx, cancel := lm.newLoopContext()
	consumerKey := fmt.Sprintf("cron-%s-%s", entry.ModuleName, entry.Name)
	lm.mu.Lock()
	lm.streamConsumers[consumerKey] = cancel
	lm.mu.Unlock()

	go lm.runCronConsumerLoop(loopCtx, consumer, entry, record)

	lm.logger.Info("Cron service started",
		"service", entry.Name,
		"stream", streamName,
		"consumer", consumerName,
		"schedule", cfg.Schedule,
		"target_subject", targetSubject)

	return nil
}

// purgeCronSchedule cancels a server-side schedule. The purge must be published
// to a subject different from the schedule subject (here the control subject),
// naming the schedule to purge via the Nats-Scheduler header.
func (lm *lifecycleManager) purgeCronSchedule(ctx context.Context, es types.EventStream, controlSubject, scheduleSubject string) error {
	_, err := es.PublishMsg(ctx, &types.Msg{
		Subject: controlSubject,
		Header: types.Header{
			types.HeaderNatsScheduleNext: []string{types.HeaderNatsScheduleNextPurge},
			types.HeaderNatsScheduler:    []string{scheduleSubject},
		},
	})
	return err
}

// runCronConsumerLoop fetches scheduled occurrences one at a time and dispatches
// each to the handler. Unlike the stream-consumer loop, the framework owns
// acknowledgement here (see dispatchCronTick).
func (lm *lifecycleManager) runCronConsumerLoop(ctx context.Context, consumer jetstream.Consumer, entry *types.ServiceEntry, record *ConsumerRecord) {
	fetchErrs := newFetchErrorReporter(lm.logger, "Cron fetch error", "service", entry.Name)
	fetchErrs.WatchJetStreamConsumer(consumer)
	fetchErrs.total = &record.FetchFailures
	for {
		select {
		case <-ctx.Done():
			lm.logger.Info("Cron consumer loop stopping", "service", entry.Name)
			return
		default:
			if ctx.Err() != nil {
				lm.logger.Info("Cron consumer loop cancelled", "service", entry.Name)
				return
			}

			msgs, err := consumer.Fetch(1, jetstream.FetchMaxWait(defaultCronFetchWait))
			if err != nil {
				if ctx.Err() != nil {
					lm.logger.Info("Cron consumer loop cancelled", "service", entry.Name)
					return
				}
				if !isBenignFetchError(err) {
					fetchErrs.failure(err)
					if !sleepCtx(ctx, fetchErrorBackoff) {
						return
					}
				}
				continue
			}

			delivered := 0
			for msg := range msgs.Messages() {
				delivered++
				if ctx.Err() != nil {
					// Nak the in-flight occurrence so redelivery starts
					// immediately on the next run instead of waiting for AckWait.
					if nakErr := msg.Nak(); nakErr != nil {
						lm.logger.Error("Cron Nak on cancel failed", "service", entry.Name, "error", nakErr)
					}
					return
				}
				// The handler gets the runtime context, not the loop context. An
				// occurrence fetched after shutdown began is Nak'd like the
				// cancelled case above, so it is redelivered promptly.
				hctx, ok := lm.beginHandler(ctx)
				if !ok {
					if nakErr := msg.Nak(); nakErr != nil {
						lm.logger.Error("Cron Nak on shutdown failed", "service", entry.Name, "error", nakErr)
					}
					return
				}
				record.countHandlerError(lm.dispatchCronTick(hctx, entry, eventbus.WrapJetStreamMsg(msg)))
				lm.endHandler()
			}

			// A failed fetch that returned nothing backs off, so a server
			// answering at once with an error does not make the loop spin.
			if batchErr := msgs.Error(); batchErr != nil && !isBenignFetchError(batchErr) {
				fetchErrs.failure(batchErr)
				if delivered == 0 && !sleepCtx(ctx, fetchErrorBackoff) {
					return
				}
			} else {
				fetchErrs.success()
			}
		}
	}
}

// dispatchCronTick invokes the cron handler and acknowledges the occurrence on
// the handler's behalf: Ack on nil, Nak on error (including a recovered panic).
// While the handler runs the server is told that the occurrence is in
// progress, so one that takes longer than AckWait is not delivered again
// (see KeepCronOccurrence). It returns the handler's error, already logged.
func (lm *lifecycleManager) dispatchCronTick(ctx context.Context, entry *types.ServiceEntry, msg *types.Msg) error {
	stopProgress := KeepCronOccurrence(msg, lm.cronProgressEvery(), lm.logger,
		"service", entry.Name, "module", entry.ModuleName, "subject", entry.Subject)
	err := lm.invokeCronHandler(ctx, entry, msg)
	stopProgress()
	if err != nil {
		lm.logger.Error("Cron handler error",
			append([]any{"service", entry.Name, "module", entry.ModuleName, "subject", entry.Subject}, handlerErrorFields(err)...)...)
		if nakErr := msg.Nak(); nakErr != nil {
			lm.logger.Error("Cron Nak failed", "service", entry.Name, "error", nakErr)
		}
		return err
	}
	if ackErr := msg.Ack(); ackErr != nil {
		lm.logger.Error("Cron Ack failed", "service", entry.Name, "error", ackErr)
	}
	return nil
}

// invokeCronHandler calls the handler, converting a panic into an error (with
// its stack) so the loop survives and the occurrence is Nak'd and redelivered.
func (lm *lifecycleManager) invokeCronHandler(ctx context.Context, entry *types.ServiceEntry, msg *types.Msg) (err error) {
	defer recoverHandlerPanic(&err)
	return entry.CronHandler(ctx, msg)
}

// cronStreamNamesLister is the optional capability used to enumerate streams for
// best-effort orphan detection. The concrete NatsJetStream implements it.
type cronStreamNamesLister interface {
	StreamNames(ctx context.Context) ([]string, error)
}

// warnOrphanedCronStreams logs a warning for any framework-managed cron stream
// that has no matching registration this boot (a schedule that may still be
// firing server-side because its RegisterCronService call was removed without
// first setting Deprecated). It never deletes anything.
func (lm *lifecycleManager) warnOrphanedCronStreams(ctx context.Context, registered map[string]struct{}) {
	es, err := lm.eventBus.EventStream()
	if err != nil {
		return
	}
	lister, ok := es.(cronStreamNamesLister)
	if !ok {
		return
	}
	// Note: this enumerates every stream in the JetStream account once at
	// startup. It is best-effort and only runs when cron services are in use.
	names, err := lister.StreamNames(ctx)
	if err != nil {
		lm.logger.Debug("Could not list streams for cron orphan check", "error", err)
		return
	}
	for _, name := range names {
		if !strings.HasPrefix(name, types.CronStreamNamePrefix) {
			continue
		}
		if _, ok := registered[name]; !ok {
			lm.logger.Warn("Orphaned cron schedule stream detected (no matching registration); it may still be firing. To retire it cleanly, re-add the service with Deprecated:true to purge the schedule, or delete the stream manually",
				"stream", name)
		}
	}
}

// setupEventStreamConsumer sets up a JetStream stream consumer for an event
// and starts the fetch loop goroutine.
//
// durable carries the stable durable name and the legacy durables it replaces
// (see planEventStreamDurables). Before the fetch loop starts, legacy durables
// are removed from work-queue streams and, on other streams, their position is
// carried over to the stable durable. On a stream already marked as migrated,
// the marker is kept and leftover legacy consumers are only reported.
func (lm *lifecycleManager) setupEventStreamConsumer(ctx context.Context, entry types.EventStreamConsumerEntry, durable eventStreamDurable) error {
	cfg := entry.Config

	// Get JetStream from EventBus
	es, err := lm.eventBus.EventStream()
	if err != nil {
		return fmt.Errorf("failed to get JetStream from EventBus: %w", err)
	}

	// Create/Update Stream (idempotent)
	// Stream.Subjects is already set to eventDef.Subject during registration.
	// Writing the configuration replaces the stream's metadata, so a migrated
	// stream gets its migration marker re-applied.
	owner := eventStreamOwner(entry)
	streamCfg := lm.plannedEventStreamConfig(lm.sharedStreamConfig(cfg.Stream), durable.migrated, owner)
	// A rejection the configuration alone does not explain (a setting NATS
	// cannot change, subjects another stream holds, consumer limits an
	// existing consumer exceeds) is returned as an error that does.
	stream, err := lm.WriteStream(ctx, es, streamCfg, owner)
	if err != nil {
		return fmt.Errorf("failed to create stream %s: %w", cfg.Stream.Name, err)
	}
	// On a shared stream, the durables that already exist get their filter
	// before this registration's consumer is created.
	if err := lm.streamPlan.FilterExistingConsumers(ctx, cfg.Stream.Name, stream); err != nil {
		return err
	}

	// Create/Update Consumer (idempotent)
	// The durable name depends only on the consuming module and the event (see
	// types.EventStreamConsumerName), so it is the same on every boot.
	consumerName := durable.name
	// On a stream shared with other events or services the consumer is
	// filtered on the event's own subject; the marker lets a later start
	// recognise it.
	consumerCfg := lm.streamPlan.FilterConsumer(cfg.Stream.Name, cfg.Stream.Subjects, cfg.Consumer)
	consumerCfg.Metadata = WithRegistrationMarker(consumerCfg.Metadata, owner)
	// Set required fields that must be managed by the framework. Durable makes
	// the server keep the consumer regardless of inactivity; a consumer with a
	// Name only is non-durable and is deleted after 5s without pull requests.
	consumerCfg.Name = consumerName
	consumerCfg.Durable = consumerName
	if consumerCfg.AckPolicy == 0 {
		consumerCfg.AckPolicy = types.AckExplicitPolicy
	}
	consumerCfg = PinConsumer(consumerCfg, cfg)

	// An EventStream without consumer management skips the migration.
	store, migrate := es.(eventConsumerStore)
	if migrate && streamCfg.Retention == types.WorkQueuePolicy && len(durable.legacy) > 0 {
		if err := lm.removeWorkQueueLegacyDurables(ctx, store, cfg.Stream.Name, consumerCfg, durable); err != nil {
			return err
		}
		durable.legacy = nil
	}

	// A filter the consumer was given while its stream was shared is kept
	// once the stream is no longer shared.
	if consumerCfg, err = KeepExistingFilter(ctx, stream, cfg.Stream.Subjects, consumerCfg); err != nil {
		return err
	}

	// Settings NATS cannot change on an existing consumer are kept as they
	// are, with a warning; the configuration applied is the one the legacy
	// position carry-over below works with.
	consumer, consumerCfg, err := lm.UpdateKeepingImmutable(ctx, es, cfg.Stream.Name, consumerCfg, owner,
		func(c types.ConsumerConfig) (jetstream.Consumer, error) {
			return es.CreateOrUpdateConsumer(ctx, cfg.Stream.Name, c)
		})
	if err != nil {
		// On a work-queue stream, a consumer that already covers the
		// subjects is named, with the way out.
		err = lm.streamPlan.ExplainWorkQueueConflict(ctx, stream, cfg.Stream.Name, consumerName, callerFilters(consumerCfg), owner, err)
		return fmt.Errorf("failed to create consumer %s: %w", consumerName, err)
	}

	if migrate && len(durable.legacy) > 0 {
		if err := lm.carryOverLegacyPosition(ctx, store, cfg.Stream.Name, consumer, consumerCfg, streamCfg.Retention, durable); err != nil {
			return err
		}
	}
	lm.warnLeftoverLegacyNames(cfg.Stream.Name, streamCfg.Retention, durable)
	// A durable that inherits an inactivity threshold from its stream's
	// consumer limits is deleted when it is not pulled for that long. Said
	// after the last JetStream call, so a retried step says it once.
	lm.WarnInheritedInactiveThreshold(owner, streamCfg, consumerCfg)

	consumerModule := ""
	if entry.Module != nil {
		consumerModule = entry.Module.Name()
	}
	record := NewConsumerRecord("event_stream_consumer", consumerModule, entry.EventDef.ModuleName+"."+entry.EventDef.Name,
		cfg.Stream.Name, consumerName, cfg.DeadLetter)
	record.PinnedTTL = consumerCfg.PinnedTTL
	deadLetters, err := lm.EnsureDeadLetterConsumers(ctx, es, record)
	if err != nil {
		return err
	}
	lm.watchConsumer(record, deadLetters)

	// Start fetch loop goroutine. The loop context only controls fetching;
	// handlers get the runtime context (see runEventStreamConsumerLoop).
	loopCtx, cancel := lm.newLoopContext()
	// Use sequence ID for unique key to avoid collision with other consumers
	consumerKey := fmt.Sprintf("event-stream-%d", entry.SequenceID)
	lm.mu.Lock()
	lm.streamConsumers[consumerKey] = cancel
	lm.mu.Unlock()

	go lm.runEventStreamConsumerLoop(loopCtx, consumer, entry, record)

	lm.logger.Info("Event stream consumer started",
		"event_module", entry.EventDef.ModuleName,
		"event", entry.EventDef.Name,
		"version", entry.EventDef.Version,
		"stream", cfg.Stream.Name,
		"consumer", consumerName,
		"sequence_id", entry.SequenceID,
		"batch_size", cfg.Fetch.BatchSize)

	return nil
}

// runEventStreamConsumerLoop runs the fetch loop for an event stream consumer.
// It continuously fetches batches of messages and calls the handler.
func (lm *lifecycleManager) runEventStreamConsumerLoop(
	ctx context.Context,
	consumer jetstream.Consumer,
	entry types.EventStreamConsumerEntry,
	record *ConsumerRecord,
) {
	defer record.loopEnded()
	cfg := entry.Config
	eventName := entry.EventDef.ModuleName + "." + entry.EventDef.Name
	consumerModule := ""
	if entry.Module != nil {
		consumerModule = entry.Module.Name()
	}

	fetchErrs := newFetchErrorReporter(lm.logger, "Fetch error", "event", eventName)
	fetchErrs.WatchJetStreamConsumer(consumer)
	fetchErrs.total = &record.FetchFailures
	for {
		select {
		case <-ctx.Done():
			lm.logger.Info("Event stream consumer loop stopping", "event", eventName)
			return
		default:
			// Check context cancellation first (shutdown signal takes priority)
			if ctx.Err() != nil {
				lm.logger.Info("Event stream consumer loop cancelled", "event", eventName)
				return
			}

			// Fetch batch with timeout
			msgs, err := consumer.Fetch(cfg.Fetch.BatchSize, fetchOptions(record, cfg.Fetch.Timeout)...)
			if err != nil {
				// Context cancellation takes priority (shutdown signal)
				if ctx.Err() != nil {
					lm.logger.Info("Event stream consumer loop cancelled", "event", eventName)
					return
				}

				// Fetch timeout is expected when no messages are available - don't log as error
				if !isBenignFetchError(err) {
					fetchErrs.failure(err)
					// Context-aware backoff to allow quick shutdown
					if !sleepCtx(ctx, fetchErrorBackoff) {
						lm.logger.Info("Event stream consumer loop cancelled during backoff", "event", eventName)
						return
					}
				}
				continue
			}

			// Collect messages into slice with pre-allocation for better memory efficiency
			batch := make([]*types.Msg, 0, cfg.Fetch.BatchSize)
			batch = record.collect(msgs.Messages(), batch)

			// Check for fetch errors; a failed fetch that returned nothing
			// backs off (see runStreamConsumerLoop).
			if batchErr := msgs.Error(); batchErr != nil && !isBenignFetchError(batchErr) {
				fetchErrs.failure(batchErr)
				if len(batch) == 0 && !sleepCtx(ctx, fetchErrorBackoff) {
					lm.logger.Info("Event stream consumer loop cancelled during backoff", "event", eventName)
					return
				}
			} else {
				fetchErrs.success()
			}

			if len(batch) == 0 {
				continue
			}

			// Call handler with the runtime context (see runStreamConsumerLoop).
			// A panic is recovered into an error; acknowledgement stays with the
			// handler, so whatever it did not Ack is redelivered after AckWait.
			hctx, ok := lm.beginHandler(ctx)
			if !ok {
				lm.logger.Info("Event stream consumer loop stopping; batch fetched after shutdown began is left for redelivery",
					"event", eventName, "batch_size", len(batch))
				lm.returnLateBatch(record, batch)
				return
			}
			stopKeepPinned := lm.keepPinned(consumer, record, cfg.Fetch.Timeout)
			err = invokeBatchHandler(hctx, entry.Handler, batch)
			stopKeepPinned()
			record.countHandlerError(err)
			lm.TerminateUndecodable(hctx, record, err)
			lm.endHandler()
			if err != nil {
				lm.logger.Error("Event stream consumer handler error",
					append([]any{"event", eventName, "consumer_module", consumerModule, "subject", entry.EventDef.Subject, "batch_size", len(batch)}, handlerErrorFields(err)...)...)
			}
		}
	}
}

// runStreamConsumerLoop runs the fetch loop for a stream consumer.
// It continuously fetches batches of messages and calls the handler.
func (lm *lifecycleManager) runStreamConsumerLoop(
	ctx context.Context,
	consumer jetstream.Consumer,
	entry *types.ServiceEntry,
	record *ConsumerRecord,
) {
	defer record.loopEnded()
	cfg := entry.StreamConsumerConfig
	fetchErrs := newFetchErrorReporter(lm.logger, "Fetch error", "service", entry.Name)
	fetchErrs.WatchJetStreamConsumer(consumer)
	fetchErrs.total = &record.FetchFailures

	for {
		select {
		case <-ctx.Done():
			lm.logger.Info("Stream consumer loop stopping", "service", entry.Name)
			return
		default:
			// Check context cancellation first (shutdown signal takes priority)
			if ctx.Err() != nil {
				lm.logger.Info("Stream consumer loop cancelled", "service", entry.Name)
				return
			}

			// Fetch batch with timeout
			msgs, err := consumer.Fetch(cfg.Fetch.BatchSize, fetchOptions(record, cfg.Fetch.Timeout)...)
			if err != nil {
				// Context cancellation takes priority (shutdown signal)
				if ctx.Err() != nil {
					lm.logger.Info("Stream consumer loop cancelled", "service", entry.Name)
					return
				}

				// Fetch timeout is expected when no messages are available - don't log as error
				if !isBenignFetchError(err) {
					fetchErrs.failure(err)
					// Context-aware backoff to allow quick shutdown
					if !sleepCtx(ctx, fetchErrorBackoff) {
						lm.logger.Info("Stream consumer loop cancelled during backoff", "service", entry.Name)
						return
					}
				}
				continue
			}

			// Collect messages into slice with pre-allocation for better memory efficiency
			batch := make([]*types.Msg, 0, cfg.Fetch.BatchSize)
			batch = record.collect(msgs.Messages(), batch)

			// Check for fetch errors. A failed fetch that returned nothing
			// backs off: the server may answer at once (no responders while
			// the consumer has no leader), and the loop must not spin.
			if batchErr := msgs.Error(); batchErr != nil && !isBenignFetchError(batchErr) {
				fetchErrs.failure(batchErr)
				if len(batch) == 0 && !sleepCtx(ctx, fetchErrorBackoff) {
					lm.logger.Info("Stream consumer loop cancelled during backoff", "service", entry.Name)
					return
				}
			} else {
				fetchErrs.success()
			}

			if len(batch) == 0 {
				continue
			}

			// Call handler with the runtime context (not the loop context: at
			// shutdown the loop stops fetching first while the handler keeps a
			// live context until the drain is over). A batch fetched after
			// shutdown began is left unacknowledged for redelivery. A panic is
			// recovered into an error; acknowledgement stays with the handler,
			// so whatever it did not Ack is redelivered after AckWait.
			hctx, ok := lm.beginHandler(ctx)
			if !ok {
				lm.logger.Info("Stream consumer loop stopping; batch fetched after shutdown began is left for redelivery",
					"service", entry.Name, "batch_size", len(batch))
				lm.returnLateBatch(record, batch)
				return
			}
			stopKeepPinned := lm.keepPinned(consumer, record, cfg.Fetch.Timeout)
			err = invokeBatchHandler(hctx, entry.StreamConsumerHandler, batch)
			stopKeepPinned()
			record.countHandlerError(err)
			lm.TerminateUndecodable(hctx, record, err)
			lm.endHandler()
			if err != nil {
				lm.logger.Error("Handler error",
					append([]any{"service", entry.Name, "module", entry.ModuleName, "subject", entry.Subject, "batch_size", len(batch)}, handlerErrorFields(err)...)...)
			}
		}
	}
}

// GetMiddlewareHook returns a function that can be called to run middleware lifecycle events.
// This is used to wire the registry to the middleware chain.
func (lm *lifecycleManager) GetMiddlewareHook() func(ctx context.Context, event types.ModuleLifecycleEvent) {
	return func(ctx context.Context, event types.ModuleLifecycleEvent) {
		// Use read lock to safely access middlewareChain (prevents data race)
		lm.mu.RLock()
		chain := lm.middlewareChain
		lm.mu.RUnlock()

		if chain != nil {
			chain.RunModuleLifecycle(ctx, event)
		}
	}
}

// getErrorTypeName extracts a clean error type name using reflection.
// It returns the type name in lowercase with "Error" suffix removed.
// For example: *errors.ServiceError -> "service", *errors.TimeoutError -> "timeout"
// Returns empty string if the error type cannot be determined.
func getErrorTypeName(err error) string {
	if err == nil {
		return ""
	}

	// Get the underlying type, handling pointers
	t := reflect.TypeOf(err)
	if t == nil {
		return ""
	}
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}

	// Get the type name and format it
	typeName := t.Name()
	if typeName == "" {
		return ""
	}

	// Remove "Error" suffix and convert to lowercase
	typeName = strings.TrimSuffix(typeName, "Error")
	return strings.ToLower(typeName)
}

// applyJetStreamAvailability tells a container the lifecycle created whether
// JetStream is enabled (see container.JetStreamAvailabilitySetter).
func (lm *lifecycleManager) applyJetStreamAvailability(c types.ServiceContainer) {
	setter, ok := c.(container.JetStreamAvailabilitySetter)
	if !ok {
		return
	}
	lm.mu.RLock()
	enabled := lm.jetStreamEnabled
	lm.mu.RUnlock()
	setter.SetJetStreamEnabled(enabled)
}

// checkJetStreamRequired fails a module, middleware or plugin that
// implements types.JetStreamRequiredModule and needs JetStream while the
// application runs without it, before anything of it is started.
func (lm *lifecycleManager) checkJetStreamRequired(m types.Module) error {
	lm.mu.RLock()
	enabled := lm.jetStreamEnabled
	lm.mu.RUnlock()
	return container.CheckJetStreamRequired(m, enabled)
}

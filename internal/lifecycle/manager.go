// Package lifecycle provides lifecycle management for modules, coordinating
// initialization and shutdown sequences in dependency order.
package lifecycle

import (
	"context"
	"time"

	"github.com/go-monolith/mono/pkg/types"
)

// LifecycleManager coordinates module lifecycle.
//
// Manages the complete module initialization and shutdown sequence including:
// - Module initialization in dependency order
// - Event definition collection from EventEmitterModules
// - NATS subscription setup (including event consumers)
// - Graceful shutdown in reverse dependency order
// - NATS subscription teardown
//
// See docs/spec/monolith-framework/design.md Lifecycle Manager Module section.
type LifecycleManager interface {
	// Start starts all modules in dependency order
	Start(ctx context.Context) error

	// Stop stops all modules in reverse dependency order
	Stop(ctx context.Context) error

	// StopRolledBackMiddleware calls Stop on the middleware modules that the
	// rollback of a failed Start stopped through RollbackStart and that
	// were not started again. Their rollback left open what only their
	// final Stop gives up (the log of the built-in audit and access log
	// middleware); the application calls this when it stops without having
	// started again. It does nothing when there is none.
	StopRolledBackMiddleware(ctx context.Context) error

	// WaitForShutdown blocks until shutdown signal or context cancellation
	WaitForShutdown(ctx context.Context) error

	// GetRuntimeContext returns the context that is passed to message handlers.
	// This context is cancelled when the framework shuts down.
	GetRuntimeContext() context.Context

	// GetMiddlewareHook returns a function that can be called to run middleware lifecycle events.
	// This is used to wire the registry to the middleware chain.
	GetMiddlewareHook() func(ctx context.Context, event types.ModuleLifecycleEvent)

	// GetServiceContainer returns the service container for a registered module.
	// Returns nil if the module is not found or hasn't been started yet.
	GetServiceContainer(moduleName string) types.ServiceContainer

	// GetPlugin returns the plugin registered under the given alias.
	// Returns nil if no plugin with that alias exists.
	GetPlugin(alias string) types.PluginModule

	// GetPluginContainer returns the service container for a registered plugin.
	// Returns nil if the plugin is not found or hasn't been started yet.
	GetPluginContainer(alias string) types.ServiceContainer

	// SetDefaultServiceConcurrency sets the MaxConcurrency applied to request-reply,
	// queue group and event consumer subscriptions whose options leave it at 0.
	// Must be called before Start.
	SetDefaultServiceConcurrency(n int)

	// SetDrainTimeout sets how long Stop waits for subscriptions to drain and
	// in-flight handlers to finish before cancelling the runtime context and
	// stopping modules. Values <= 0 select types.DefaultShutdownDrainTimeout.
	// Must be called before Stop.
	SetDrainTimeout(d time.Duration)

	// SetDeadlineSkewAllowance sets the clock skew tolerated when a request-reply
	// handler decides that the caller's deadline has passed. Values <= 0 select
	// types.DefaultDeadlineSkewAllowance. Must be called before Start.
	SetDeadlineSkewAllowance(d time.Duration)
	// SetJetStreamReadyTimeout bounds the JetStream wait before plugins and
	// modules start and each retried JetStream setup step. Values <= 0 select
	// types.DefaultJetStreamReadyTimeout. Must be called before Start.
	SetJetStreamReadyTimeout(d time.Duration)
	// SetJetStreamDefaultReplicas sets the replica count of framework-created
	// streams whose configuration leaves Replicas at 0. Values <= 0 mean 1.
	// Must be called before Start.
	SetJetStreamDefaultReplicas(n int)
	// SetStatsLogInterval sets the period of the Debug log that reports
	// SubscriptionStats while running; 0 disables it. Must be called before Start.
	SetStatsLogInterval(d time.Duration)

	// SubscriptionStats returns a snapshot of every pooled subscription.
	SubscriptionStats() []types.SubscriptionStats

	// StreamConsumerStats returns a snapshot of every pull consumer, with one
	// JetStream request each, within StatsTimeout.
	StreamConsumerStats(ctx context.Context) []types.StreamConsumerStats

	// StreamHealth returns a snapshot of every stream the pull consumers read
	// from, with one JetStream request each, within StatsTimeout.
	StreamHealth(ctx context.Context) []types.StreamHealth

	// SetServiceDiscovery enables the NATS services protocol responders for
	// request-reply services; nil disables them. Must be called before Start.
	SetServiceDiscovery(cfg *types.ServiceDiscoveryConfig)

	// SetStrictModuleBoundaries makes boundary violations fail with
	// ErrModuleBoundaryViolation instead of being recorded. Must be called
	// before Start.
	SetStrictModuleBoundaries(strict bool)

	// SetStateless says that JetStream is provided by the other servers of the
	// cluster, so that Start waits for them instead of taking JetStream for
	// disabled while no route is up yet. settle waits, for a few seconds at
	// most, until the routes to them have settled, and reports whether they
	// have. Must be called before Start.
	SetStateless(settle func(ctx context.Context) bool)

	// ModuleBoundaries returns the boundary report of every started module.
	ModuleBoundaries() []types.ModuleBoundaryReport

	// ModuleEventBus returns the scoped event bus handed to a started module,
	// or nil.
	ModuleEventBus(moduleName string) types.EventBus
}

// LifecycleEvent represents a module lifecycle event.
type LifecycleEvent struct {
	Module string
	Event  string // "starting", "started", "stopping", "stopped", "failed"
	// Timestamp time.Time
	Error error
}

// Implementation complete - see manager_impl.go
// - LifecycleManager interface implemented
// - Start() method with dependency ordering and rollback
// - Stop() method with reverse dependency ordering
// - Panic recovery for Start() and Stop()
// - Module initialization sequence (steps 0-5)
// - NATS subscription lifecycle management
// - Graceful shutdown with signals (signals.go)
// - Comprehensive unit tests (manager_test.go)

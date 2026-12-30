package types

import (
	"context"
	"fmt"
	"time"
)

// MonoFramework is the main entry point for the monolith framework.
// It manages module lifecycle, configuration, and inter-module communication.
//
// See docs/spec/foundation.md for detailed design documentation.
type MonoFramework interface {
	// Register adds a module to the framework
	Register(module Module) error

	// RegisterPlugin registers a plugin module with an alias.
	// The alias uniquely identifies the plugin and can differ from the module name.
	// This allows multiple instances of the same plugin type under different aliases.
	// Must be called before Start().
	//
	// Plugins start before middleware modules and stop after all other modules.
	// They are excluded from the dependency graph and middleware hooks.
	//
	// Example:
	//
	//	err := app.RegisterPlugin(storagePlugin, "primary-storage")
	//	err = app.RegisterPlugin(backupPlugin, "backup-storage")
	RegisterPlugin(plugin PluginModule, alias string) error

	// Plugin returns the plugin registered under the given alias.
	// Returns nil if no plugin with that alias exists.
	Plugin(alias string) PluginModule

	// Start initializes and starts the framework and all registered modules
	Start(ctx context.Context) error

	// Stop gracefully shuts down all modules and the framework
	Stop(ctx context.Context) error

	// Services returns the service container of a module
	Services(moduleName string) ServiceContainer

	// EventBus returns the event bus used by a module
	EventBus(moduleName string) EventBus

	// Modules returns list of registered module names
	Modules() []string

	// SubscriptionStats returns a snapshot of every framework-managed NATS
	// subscription (request-reply services, queue groups, event consumers):
	// the NATS client buffer counters (pending, dropped, delivered) together
	// with the worker pool behind it (active, queued, rejected, expired).
	// Use it to export metrics or to find where a slow service's messages
	// wait. It returns nil before Start and after Stop.
	SubscriptionStats() []SubscriptionStats

	// StreamConsumerStats returns a snapshot of every pull consumer the
	// framework runs (stream consumer services, event stream consumers, cron
	// services): how far it is behind, what awaits acknowledgement, whether it
	// still exists, and this instance's counters (handler errors, failed
	// fetches, messages given up after MaxDeliver).
	//
	// It makes one JetStream request per consumer, so call it at the rate of a
	// metrics scrape, not on a hot path. It returns within about 5 seconds, or
	// when ctx ends if that is earlier; a consumer that could not be read has
	// Error set. It returns nil before Start and after Stop.
	StreamConsumerStats(ctx context.Context) []StreamConsumerStats

	// StreamHealth returns a snapshot of every stream those consumers read
	// from: its size, lost data, replicas and sources. It makes one JetStream
	// request per stream and is bounded like StreamConsumerStats. It is not
	// part of Health().Healthy, for the reason JetStream.Available is not.
	StreamHealth(ctx context.Context) []StreamHealth

	// ModuleBoundaries returns, for every started module, how it used its
	// declared boundaries: the dependency services it looked up, the declared
	// dependencies it never used, the consumed contracts it has not used so
	// far, and the boundary crossings it attempted (mutating a dependency's
	// container, addressing the service subject of an undeclared module,
	// looking up a dependency service missing from its ConsumeServices()).
	// It returns nil before Start and after Stop.
	// With WithStrictModuleBoundaries the crossings fail instead and the
	// report lists none.
	ModuleBoundaries() []ModuleBoundaryReport

	// Health returns the aggregated health status of the framework and all modules
	Health(ctx context.Context) FrameworkHealth

	// Logger returns the framework's internal logger.
	// Modules can use this to obtain a logger instance for their own logging needs.
	Logger() Logger
}

// MonoFrameworkState represents the current state of the framework
type MonoFrameworkState int

const (
	StateCreated MonoFrameworkState = iota
	StateStarting
	StateRunning
	StateStopping
	StateStopped
)

// String returns a human-readable string representation of the framework state.
func (s MonoFrameworkState) String() string {
	switch s {
	case StateCreated:
		return "Created"
	case StateStarting:
		return "Starting"
	case StateRunning:
		return "Running"
	case StateStopping:
		return "Stopping"
	case StateStopped:
		return "Stopped"
	default:
		return fmt.Sprintf("Unknown(%d)", s)
	}
}

// FrameworkHealth represents the aggregated health status of the framework.
// It includes the overall framework state, NATS health, and health of all modules.
type FrameworkHealth struct {
	// Healthy indicates if the framework AND all modules are healthy.
	// This is true only if the framework is running, NATS is healthy,
	// and all modules that implement HealthCheckableModule report healthy.
	Healthy bool `json:"healthy"`

	// State represents the current framework lifecycle state
	State MonoFrameworkState `json:"state"`

	// NATSHealthy indicates if the NATS server is operational
	NATSHealthy bool `json:"nats_healthy"`

	// JetStream reports whether JetStream is usable on this server; nil when
	// JetStream is not enabled (or the framework is not running). It is not
	// part of Healthy: in a cluster JetStream is unavailable on every server
	// while the cluster has no quorum, so including it would mark the
	// surviving servers unhealthy (and have them restarted) when one is lost.
	// A readiness check that must not route JetStream-dependent traffic to
	// this server can include JetStream.Available itself.
	JetStream *JetStreamHealth `json:"jetstream,omitempty"`

	// Modules contains health status of each registered module, keyed by module name.
	// Modules that don't implement HealthCheckableModule will have SupportsHealth=false.
	Modules map[string]ModuleHealth `json:"modules"`

	// Timestamp is when this health check was performed
	Timestamp time.Time `json:"timestamp"`

	// Message provides additional context if the framework is unhealthy.
	// Empty if Healthy is true.
	Message string `json:"message,omitempty"`
}

// JetStreamHealth is the JetStream part of FrameworkHealth, read from the
// embedded server without a network request. A stateless server
// (WithNATSStateless) asks its cluster, and leaves MetaLeader and ClusterSize
// empty.
type JetStreamHealth struct {
	// Available is true when JetStream can serve requests from this server:
	// it is enabled and, in a cluster, the meta group has a leader.
	Available bool `json:"available"`
	// Clustered is true when JetStream runs in clustered mode.
	Clustered bool `json:"clustered"`
	// MetaLeader is the server name of the meta group leader in a cluster;
	// empty while there is none (no quorum).
	MetaLeader string `json:"meta_leader,omitempty"`
	// ClusterSize is the number of JetStream servers the meta group knows.
	ClusterSize int `json:"cluster_size,omitempty"`
	// Message explains why JetStream is not available; empty otherwise.
	Message string `json:"message,omitempty"`
}

// ModuleHealth represents health status of a single module.
type ModuleHealth struct {
	// Name is the module identifier (matches Module.Name())
	Name string `json:"name"`

	// Healthy indicates if the module is operating normally.
	// Always true if SupportsHealth is false (module doesn't implement HealthCheckableModule).
	Healthy bool `json:"healthy"`

	// Message provides human-readable status description
	Message string `json:"message,omitempty"`

	// Details contains additional debugging information from the module's Health() method.
	// Nil if SupportsHealth is false.
	Details map[string]any `json:"details,omitempty"`

	// SupportsHealth indicates if the module implements HealthCheckableModule.
	// If false, the Healthy field is meaningless (always true) and Details will be nil.
	SupportsHealth bool `json:"supports_health"`

	// Idle is true for a registered module that this process does not run
	// (see ModuleSelection). It is not checked and does not count.
	Idle bool `json:"idle,omitempty"`
}

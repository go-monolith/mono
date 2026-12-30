package mono

import (
	"fmt"

	"github.com/go-monolith/mono/internal/app"
	"github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

// NewMonoApplication creates a new MonoFramework application instance with the given options.
//
// The monolith application is created with sensible defaults that can be overridden using
// functional options. If no logger is provided, a default logger is created.
// If no audit logger is provided, audit logging is disabled (uses io.Discard).
//
// Example:
//
//	app, err := mono.NewMonoApplication(
//	    mono.WithNATSPort(4222),
//	    mono.WithShutdownTimeout(30*time.Second),
//	    mono.WithLogLevel(mono.LogLevelDebug),
//	)
//	if err != nil {
//	    log.Fatal(err)
//	}
//	defer app.Stop(context.Background())
//
// See docs/spec/foundation.md for detailed documentation.
func NewMonoApplication(opts ...MonoFrameworkOption) (MonoApplication, error) {
	// Start with default configuration
	cfg := defaultConfig()

	// Apply all options in order, stopping on first error
	for _, opt := range opts {
		if err := opt(cfg); err != nil {
			return nil, fmt.Errorf("failed to apply option: %w", err)
		}
	}

	// Cross-field validation, once every option has been applied. An unset
	// drain timeout follows the shutdown timeout; an explicit one must fit in it.
	switch {
	case cfg.ShutdownDrainTimeout <= 0:
		cfg.ShutdownDrainTimeout = min(types.DefaultShutdownDrainTimeout, cfg.ShutdownTimeout)
	case cfg.ShutdownDrainTimeout > cfg.ShutdownTimeout:
		return nil, errors.WrapInvalidConfiguration(0, "WithShutdownDrainTimeout", cfg.ShutdownDrainTimeout,
			fmt.Sprintf("drain timeout must not exceed the shutdown timeout (%s)", cfg.ShutdownTimeout))
	}

	if cfg.DeploymentNATS != nil {
		cfg.NATSOptions = clientOnlyOptions(cfg.NATSOptions, cfg.DeploymentNATS)
	}
	if cfg.ModuleSelection.Enabled() && cfg.NATSOptions.DontListen {
		return nil, errors.WrapInvalidConfiguration(0, "WithModuleSelection", cfg.ModuleSelection,
			"the modules left out can't be reached: the embedded NATS server does not listen (WithNATSDontListen)")
	}

	if err := validateExternalServerOptions(cfg.NATSOptions); err != nil {
		return nil, err
	}
	if err := applyStateless(&cfg.NATSOptions); err != nil {
		return nil, err
	}
	if err := validateClusterOptions(cfg.NATSOptions); err != nil {
		return nil, err
	}
	if ct := cfg.NATSOptions.ClientTLS; ct != nil {
		switch {
		case cfg.NATSOptions.AutoTLS != nil:
			return nil, errors.WrapInvalidConfiguration(0, "WithNATSClientTLS", ct.CertFile,
				"client TLS cannot be combined with WithNATSAutoTLS: both configure the client listener's certificate")
		case cfg.NATSOptions.DontListen:
			return nil, errors.WrapInvalidConfiguration(0, "WithNATSClientTLS", ct.CertFile,
				"client TLS cannot be combined with WithNATSDontListen: there is no client listener to protect")
		}
	}
	// An external server may be a cluster: the server checks the replicas.
	if cfg.JetStreamDefaultReplicas > 1 && cfg.NATSOptions.ClusterName == "" && cfg.NATSOptions.ConfigFile == "" &&
		cfg.NATSOptions.External == nil {
		return nil, errors.WrapInvalidConfiguration(0, "WithJetStreamDefaultReplicas", cfg.JetStreamDefaultReplicas,
			"more than one replica requires clustering (WithNATSClustering or a cluster{} block in a NATS config file)")
	}

	// Call internal app directly to create framework.
	// Both packages share types from pkg/types, so we can pass config structs directly.
	frameworkAppInstance, err := app.CreateFrameworkAppInstance(cfg.Logger, cfg.LoggerOptions, cfg.NATSOptions, app.Settings{
		QueueGroupOptimisticWindow: cfg.QueueGroupOptimisticWindow,
		DefaultServiceConcurrency:  cfg.DefaultServiceConcurrency,
		ShutdownTimeout:            cfg.ShutdownTimeout,
		ShutdownDrainTimeout:       cfg.ShutdownDrainTimeout,
		DeadlineSkewAllowance:      cfg.DeadlineSkewAllowance,
		JetStreamReadyTimeout:      cfg.JetStreamReadyTimeout,
		JetStreamDefaultReplicas:   cfg.JetStreamDefaultReplicas,
		StatsLogInterval:           cfg.SubscriptionStatsLogInterval,
		ServiceDiscovery:           cfg.ServiceDiscovery,
		StrictModuleBoundaries:     cfg.StrictModuleBoundaries,
		ModuleSelection:            cfg.ModuleSelection,
		Stateless:                  cfg.NATSOptions.Stateless,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create framework: %w", err)
	}

	return frameworkAppInstance, nil
}

// clientOnlyOptions returns the options of a client of ext: what applies to a
// client connection, without the settings of the embedded server.
func clientOnlyOptions(o types.NATSOptions, ext *types.ExternalNATSConfig) types.NATSOptions {
	return types.NATSOptions{
		StartupReadyTimeout: o.StartupReadyTimeout,
		ClientName:          o.ClientName,
		ClientOptions:       o.ClientOptions,
		External:            ext,
	}
}

// applyStateless drops the JetStream storage of a stateless embedded server
// (WithNATSStateless), and rejects one that has no cluster to rely on. With a
// config file the embedded server checks the merged cluster{} block instead.
func applyStateless(o *types.NATSOptions) error {
	if !o.Stateless {
		return nil
	}
	if o.ConfigFile == "" && (o.ClusterName == "" || len(o.ClusterRoutes) == 0) {
		return errors.WrapInvalidConfiguration(0, "WithNATSStateless", o.ClusterName,
			"a stateless server (MONO_NATS_STATELESS) keeps its data on the other servers of a cluster: it needs WithNATSClustering with their routes. "+
				"To use the NATS server of a single application, set MONO_NATS_URL instead")
	}
	if o.DontListen {
		return errors.WrapInvalidConfiguration(0, "WithNATSStateless", true,
			"it cannot be combined with WithNATSDontListen: the server joins a cluster, so it has to listen")
	}
	o.JetStreamEnabled, o.JetStreamDir = false, ""
	o.JetStreamSyncInterval, o.JetStreamSyncAlways = 0, false
	return nil
}

// validateExternalServerOptions rejects the options of the embedded server
// when the application is a client of an external one
// (WithNATSExternalServer): they would be ignored silently otherwise.
func validateExternalServerOptions(o types.NATSOptions) error {
	if o.External == nil {
		return nil
	}
	conflicts := []struct {
		set    bool
		option string
	}{
		{o.HostSet, "WithNATSHost"},
		{o.PortSet, "WithNATSPort"},
		{o.DontListen, "WithNATSDontListen"},
		{o.UseInProcessConn, "WithNATSInProcessConn"},
		{o.ConfigFile != "", "WithNATSConfigFile"},
		{o.LogDebug || o.LogTrace || o.LogSysTrace, "WithNATSLogging"},
		{o.MaxPayloadSet, "WithNATSMaxPayload"},
		{o.ClusterName != "", "WithNATSClustering"},
		{o.Stateless, "WithNATSStateless"},
		{o.ServerName != "", "WithNATSServerName"},
		{o.ClusterUsername != "" || o.ClusterPassword != "", "WithNATSClusterAuth"},
		{o.ClusterTLSCertFile != "" || o.ClusterTLSKeyFile != "" || o.ClusterTLSCAFile != "", "WithNATSClusterTLS"},
		{o.SystemAccountUsername != "" || o.SystemAccountPassword != "", "WithNATSSystemAccount"},
		{o.ClientTLS != nil, "WithNATSClientTLS"},
		{o.AutoTLS != nil, "WithNATSAutoTLS"},
		{o.JetStreamEnabled || o.JetStreamDir != "", "WithJetStreamStorageDir"},
		{o.JetStreamDomain != "", "WithJetStreamDomain"},
		{o.JetStreamSyncInterval != 0, "WithJetStreamSyncInterval"},
		{o.JetStreamSyncAlways, "WithJetStreamSyncAlways"},
	}
	for _, c := range conflicts {
		if c.set {
			return errors.WrapInvalidConfiguration(0, "WithNATSExternalServer", c.option,
				c.option+" configures the embedded NATS server and cannot be combined with WithNATSExternalServer: "+
					"the application starts no server")
		}
	}
	return nil
}

// validateClusterOptions checks the clustering options against each other.
// A NATS config file may provide what the options leave out (server_name, a
// cluster{} block), so with one the checks are made at Start instead, on the
// merged configuration.
func validateClusterOptions(o types.NATSOptions) error {
	if o.ConfigFile != "" {
		return nil
	}
	clustered := o.ClusterName != ""
	if o.ClusterTLSCertFile != "" && !clustered {
		return errors.WrapInvalidConfiguration(0, "WithNATSClusterTLS", o.ClusterTLSCertFile,
			"cluster TLS requires WithNATSClustering")
	}
	if (o.ClusterUsername != "" || o.ClusterPassword != "") && !clustered {
		return errors.WrapInvalidConfiguration(0, "WithNATSClusterAuth", o.ClusterUsername,
			"cluster credentials require WithNATSClustering")
	}
	if clustered && o.JetStreamEnabled && o.ServerName == "" {
		return errors.WrapInvalidConfiguration(0, "WithNATSServerName", "",
			"clustered JetStream requires a server name that is unique within the cluster and stable across restarts")
	}
	if clustered && o.JetStreamEnabled && len(o.ClusterRoutes) == 0 {
		return errors.WrapInvalidConfiguration(0, "WithNATSClustering", o.ClusterName,
			"clustered JetStream requires at least one route: list the cluster's servers, this one included")
	}
	return nil
}

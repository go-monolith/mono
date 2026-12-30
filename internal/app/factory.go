package app

import (
	"fmt"
	"os"

	internallogger "github.com/go-monolith/mono/internal/logger"
	"github.com/go-monolith/mono/internal/nats"
	"github.com/go-monolith/mono/pkg/types"
)

// CreateFrameworkAppInstance creates a new MonoFramework instance with the given configuration.
// This is called directly by pkg/mono.NewMonoApplication().
//
// Parameters:
//   - logger: Optional custom logger. If nil, a default logger is created based on loggerOpts.
//   - loggerOpts: Logger configuration options (level, format, output, etc.)
//   - natsOpts: NATS server configuration options
//   - settings: framework-level tunables (queue group optimistic window, default
//     service concurrency, shutdown and drain timeouts)
//
// Returns the created MonoFramework or an error if creation fails.
func CreateFrameworkAppInstance(logger types.Logger, loggerOpts types.LoggerOptions, natsOpts types.NATSOptions, settings Settings) (types.MonoFramework, error) {
	// Initialize logger if not provided
	if logger == nil {
		var err error
		logger, err = createDefaultLogger(loggerOpts)
		if err != nil {
			return nil, fmt.Errorf("failed to create default logger: %w", err)
		}
	}

	// Convert public NATS options to internal NATS options
	internalNatsOpts := buildNATSOptions(natsOpts)

	// Call internal framework constructor with config
	fwApp, err := NewFrameworkAppInstance(logger, settings, internalNatsOpts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create framework: %w", err)
	}

	return fwApp, nil
}

// createDefaultLogger creates a logger using the provided logger options.
func createDefaultLogger(opts types.LoggerOptions) (types.Logger, error) {
	// If UseDefault is true, a custom logger was set via WithCustomLogger
	// and we should have already caught this case (cfg.Logger != nil)
	// This is a safety check
	if opts.UseDefault {
		return internallogger.NewDefaultLogger(), nil
	}

	// Set output to stdout if not specified
	output := opts.Output
	if output == nil {
		output = os.Stdout
	}

	// Create logger factory with options
	factory, err := internallogger.NewLoggerFactory(
		internallogger.WithLogLevel(opts.Level),
		internallogger.WithLogFormat(opts.Format),
		internallogger.WithOutput(output),
		internallogger.WithAddSource(opts.AddSource),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create logger factory: %w", err)
	}

	// Create framework level logger with an empty module name
	return factory.NewLogger(""), nil
}

// Default values for NATS options - used to detect explicit overrides when config file is used.
const (
	defaultNATSHost       = "127.0.0.1"
	defaultNATSPort       = 4222
	defaultNATSMaxPayload = int32(1024 * 1024) // 1 MB
)

// buildNATSOptions converts NATSOptions to internal nats.NATSOption slice.
func buildNATSOptions(cfg types.NATSOptions) []nats.NATSOption {
	if cfg.External != nil {
		return buildExternalNATSOptions(cfg)
	}
	var opts []nats.NATSOption

	// Track if a config file is being used - when using a config file,
	// we only add other options if they differ from defaults (i.e., explicitly set)
	hasConfigFile := cfg.ConfigFile != ""

	// Add config file first so other options can override its settings
	if hasConfigFile {
		opts = append(opts, nats.WithConfigFile(cfg.ConfigFile))
	}

	// Add Host and Port configuration. With a config file they override the
	// file only when they were given by an option. That is what HostSet and
	// PortSet say; a value that differs from the default counts as given too,
	// for a configuration that was not built by the options. Comparing with
	// the default alone dropped an explicit WithNATSHost("127.0.0.1"), and
	// the server then listened on all interfaces.
	if cfg.Host != "" && (!hasConfigFile || cfg.HostSet || cfg.Host != defaultNATSHost) {
		opts = append(opts, nats.WithHost(cfg.Host))
	}
	if cfg.Port > 0 && (!hasConfigFile || cfg.PortSet || cfg.Port != defaultNATSPort) {
		opts = append(opts, nats.WithPort(cfg.Port))
	}

	// Add DontListen if enabled
	if cfg.DontListen {
		opts = append(opts, nats.WithDontListen())
	}

	// Add UseInProcessConn if enabled.
	//
	// AutoTLS forces it on: the framework's own client dials the loopback
	// address, which cannot satisfy hostname verification against a
	// public-domain certificate. Doing it here rather than inside the manager
	// keeps the translated options an honest reflection of behaviour.
	// Client TLS forces it on as well: the framework's own client does not
	// dial the TLS listener (it would need a certificate for the loopback
	// address and, with client certificates required, one of its own).
	if cfg.UseInProcessConn || cfg.AutoTLS != nil || cfg.ClientTLS != nil {
		opts = append(opts, nats.WithInProcessConn())
	}

	if cfg.ClientTLS != nil {
		opts = append(opts, nats.WithClientTLS(cfg.ClientTLS))
	}

	// Add AutoTLS (ACME) configuration if enabled
	if cfg.AutoTLS != nil {
		opts = append(opts, nats.WithAutoTLS(cfg.AutoTLS))
	}

	// Client connection name and extra client options
	if cfg.ClientName != "" {
		opts = append(opts, nats.WithClientName(cfg.ClientName))
	}
	if len(cfg.ClientOptions) > 0 {
		opts = append(opts, nats.WithClientOptions(cfg.ClientOptions...))
	}

	// Add JetStream configuration if enabled
	if cfg.JetStreamEnabled {
		// Use configured directory or empty string for default
		opts = append(opts, nats.WithJetStream(cfg.JetStreamDir))
	}

	if cfg.Stateless {
		opts = append(opts, nats.WithStateless())
	}

	// Add JetStream domain if configured
	if cfg.JetStreamDomain != "" {
		opts = append(opts, nats.WithJetStreamDomain(cfg.JetStreamDomain))
	}

	if cfg.JetStreamSyncAlways {
		opts = append(opts, nats.WithJetStreamSyncAlways())
	} else if cfg.JetStreamSyncInterval != 0 {
		opts = append(opts, nats.WithJetStreamSyncInterval(cfg.JetStreamSyncInterval))
	}

	// Add clustering configuration if configured
	if cfg.ClusterName != "" {
		opts = append(opts, nats.WithClustering(
			cfg.ClusterName,
			cfg.ClusterHost,
			cfg.ClusterPort,
			cfg.ClusterRoutes,
		))
	}

	if cfg.ServerName != "" {
		opts = append(opts, nats.WithServerName(cfg.ServerName))
	}
	if cfg.ClusterUsername != "" || cfg.ClusterPassword != "" {
		opts = append(opts, nats.WithClusterAuth(cfg.ClusterUsername, cfg.ClusterPassword))
	}
	if cfg.ClusterTLSCertFile != "" || cfg.ClusterTLSKeyFile != "" || cfg.ClusterTLSCAFile != "" {
		opts = append(opts, nats.WithClusterTLS(cfg.ClusterTLSCertFile, cfg.ClusterTLSKeyFile, cfg.ClusterTLSCAFile))
	}
	if cfg.SystemAccountUsername != "" || cfg.SystemAccountPassword != "" {
		opts = append(opts, nats.WithSystemAccount(cfg.SystemAccountUsername, cfg.SystemAccountPassword))
	}

	// Add max payload if configured. With a config file, only when it was
	// given by an option (see Host and Port above).
	if cfg.MaxPayload > 0 && (!hasConfigFile || cfg.MaxPayloadSet || cfg.MaxPayload != defaultNATSMaxPayload) {
		opts = append(opts, nats.WithMaxPayload(cfg.MaxPayload))
	}

	// Add ready timeout if configured
	if cfg.StartupReadyTimeout > 0 {
		opts = append(opts, nats.WithStartupReadyTimeout(cfg.StartupReadyTimeout))
	}

	// Add logging configuration if any logging flag is enabled
	if cfg.LogDebug || cfg.LogTrace || cfg.LogSysTrace {
		opts = append(opts, nats.WithLogging(cfg.LogDebug, cfg.LogTrace, cfg.LogSysTrace))
	}

	return opts
}

// buildExternalNATSOptions converts the options of a client of an external
// NATS server (WithNATSExternalServer). Only the client settings apply: the
// options of the embedded server were rejected by NewMonoApplication, and
// their defaults (host, port) are not passed, so the manager can refuse any
// that a direct caller sets.
func buildExternalNATSOptions(cfg types.NATSOptions) []nats.NATSOption {
	opts := []nats.NATSOption{nats.WithExternalServer(cfg.External)}
	if cfg.ClientName != "" {
		opts = append(opts, nats.WithClientName(cfg.ClientName))
	}
	if len(cfg.ClientOptions) > 0 {
		opts = append(opts, nats.WithClientOptions(cfg.ClientOptions...))
	}
	if cfg.StartupReadyTimeout > 0 {
		opts = append(opts, nats.WithStartupReadyTimeout(cfg.StartupReadyTimeout))
	}
	return opts
}

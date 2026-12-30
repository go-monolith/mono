package mono

import (
	"fmt"
	"io"
	"maps"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	natsmgr "github.com/go-monolith/mono/internal/nats"
	"github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
	"github.com/nats-io/nats.go"
)

// MonoFrameworkOption is a functional option for configuring the framework.
//
// Options follow the functional options pattern for clean, composable configuration.
// Each option validates its parameters and returns an error if validation fails.
//
// Example:
//
//	app, err := mono.NewMonoApplication(
//	    mono.WithNATSPort(4222),
//	    mono.WithShutdownTimeout(30*time.Second),
//	    mono.WithLogger(myLogger),
//	)
//
// See docs/spec/foundation.md for detailed documentation.
type MonoFrameworkOption func(*types.MonoFrameworkConfig) error

// DefaultConfig returns a MonoFrameworkConfig with sensible defaults.
// This is primarily useful for testing.
func DefaultConfig() *types.MonoFrameworkConfig {
	return defaultConfig()
}

// defaultConfig returns a MonoFrameworkConfig with sensible defaults.
func defaultConfig() *types.MonoFrameworkConfig {
	return &types.MonoFrameworkConfig{
		NATSOptions: types.NATSOptions{
			Host:                "127.0.0.1",
			Port:                4222,
			StartupReadyTimeout: 10 * time.Second,
		},
		LoggerOptions: types.LoggerOptions{
			Level:      types.LogLevelInfo,
			Format:     types.LogFormatText,
			Output:     nil, // Will use os.Stdout if not set
			AddSource:  false,
			UseDefault: false,
		},
		Logger:                     nil, // Will use default logger if not set
		ShutdownTimeout:            30 * time.Second,
		ShutdownDrainTimeout:       0, // derived: DefaultShutdownDrainTimeout capped at ShutdownTimeout
		QueueGroupOptimisticWindow: 0, // Disabled by default
	}
}

// WithNATSPort sets the NATS server port.
// The port must be between 1024 and 65535.
//
// Example:
//
//	mono.NewMonoApplication(mono.WithNATSPort(4222))
func WithNATSPort(port int) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if port < 1024 || port > 65535 {
			return errors.WrapInvalidConfiguration(0, "WithNATSPort", port,
				"port must be between 1024 and 65535")
		}
		cfg.NATSOptions.Port = port
		cfg.NATSOptions.PortSet = true
		return nil
	}
}

// WithNATSHost sets the NATS server host address (default 127.0.0.1).
// The host cannot be empty. It overrides the host of a config file
// (WithNATSConfigFile), also when it is the default.
//
// Example:
//
//	mono.NewMonoApplication(mono.WithNATSHost("0.0.0.0"))
func WithNATSHost(host string) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if host == "" {
			return errors.WrapInvalidConfiguration(0, "WithNATSHost", host,
				"host cannot be empty")
		}
		cfg.NATSOptions.Host = host
		cfg.NATSOptions.HostSet = true
		return nil
	}
}

// WithNATSDontListen prevents the NATS server from listening on TCP.
// Useful for embedded servers that only need in-process connections.
//
// IMPORTANT: When DontListen is enabled, you MUST also enable UseInProcessConn
// via WithNATSInProcessConn(), otherwise the server will start but be unreachable.
//
// Example:
//
//	mono.NewMonoApplication(
//	    mono.WithNATSDontListen(),
//	    mono.WithNATSInProcessConn(), // Required when using DontListen
//	)
func WithNATSDontListen() MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		cfg.NATSOptions.DontListen = true
		return nil
	}
}

// WithNATSInProcessConn enables in-process client connections instead of TCP.
// This uses net.Pipe() for direct client-server communication without network overhead.
// Typically used with WithNATSDontListen() for fully in-process NATS communication.
//
// Example:
//
//	mono.NewMonoApplication(
//	    mono.WithNATSDontListen(),
//	    mono.WithNATSInProcessConn(),
//	)
func WithNATSInProcessConn() MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		cfg.NATSOptions.UseInProcessConn = true
		return nil
	}
}

// WithNATSConfigFile sets the path to a NATS server configuration file.
// The file is processed using NATS server.ProcessConfigFile() when
// NewMonoApplication starts the embedded server.
//
// When both a config file and programmatic options (like WithNATSPort) are specified,
// the config file provides base settings and programmatic options override them.
// This allows using a standard NATS config file while customizing specific settings.
// WithNATSHost, WithNATSPort and WithNATSMaxPayload override the file whenever
// they are used, also with a value that equals the framework default.
//
// Listen address: without a config file the client listener binds 127.0.0.1.
// With a config file that sets no host (or listen), and without WithNATSHost,
// nats-server's own default applies and the listener accepts connections on
// every interface; this is logged at Warn when the server starts. Use
// WithNATSHost("127.0.0.1"), or set the host in the file, to keep the client
// port private.
//
// The path cannot be empty. File existence and validity are checked when
// NewMonoApplication starts the embedded server, not when the option is applied.
//
// Example:
//
//	// Use config file only
//	mono.NewMonoApplication(
//	    mono.WithNATSConfigFile("/etc/nats/server.conf"),
//	)
//
//	// Config file with programmatic overrides
//	mono.NewMonoApplication(
//	    mono.WithNATSConfigFile("/etc/nats/server.conf"),
//	    mono.WithNATSPort(4333), // Overrides port from config file
//	)
func WithNATSConfigFile(path string) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if path == "" {
			return errors.WrapInvalidConfiguration(0, "WithNATSConfigFile", path,
				"config file path cannot be empty")
		}
		cfg.NATSOptions.ConfigFile = path
		return nil
	}
}

// WithNATSAutoTLS enables automatic ACME (Let's Encrypt) TLS certificates for
// the embedded NATS server's client listener.
//
// Scope: client-to-server connections only. Cluster routes, gateways,
// leafnodes, websocket and MQTT listeners are unaffected and stay plaintext
// unless configured separately - see types.AutoTLSConfig for why an ACME
// certificate does not fit the route path.
//
// The framework starts an HTTP listener (":80" by default, see
// AutoTLSConfig.HTTPChallengeAddr) that answers ACME http-01 challenges for the
// whole lifetime of the application - renewals re-run the challenge - and
// installs a lazily-populated tls.Config on the NATS client port. Certificates
// are renewed in the background with no restart or reload.
//
// External clients must connect with tls:// using one of the configured domain
// names, which is what ServerInfo().ClientURL reports. Connecting by IP address
// fails: the certificate is selected from the TLS SNI extension, which nats.go
// derives from the URL host.
//
// Enabling AutoTLS makes TLS mandatory for external clients - plaintext TCP
// connections are rejected - so it is a breaking change for an existing
// deployment with plaintext clients.
//
// It also switches the framework's own internal NATS client to an in-process
// connection: a loopback TCP dial could not satisfy hostname verification
// against a public-domain certificate. This is transparent to modules.
//
// Only the http-01 challenge is supported. See docs/spec/foundation.md.
//
// Example:
//
//	app, err := mono.NewMonoApplication(
//	    mono.WithNATSHost("0.0.0.0"),
//	    mono.WithNATSAutoTLS(types.AutoTLSConfig{
//	        Domains:   []string{"nats.example.com"},
//	        Email:     "ops@example.com",
//	        CacheDir:  "/var/lib/mono/acme",
//	        AcceptTOS: true,
//	    }),
//	)
func WithNATSAutoTLS(autoTLS types.AutoTLSConfig) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if err := autoTLS.Validate(); err != nil {
			return errors.WrapInvalidConfiguration(0, "WithNATSAutoTLS", autoTLS.Domains, err.Error())
		}
		cfg.NATSOptions.AutoTLS = autoTLS.Clone()
		return nil
	}
}

// WithServiceDiscovery exposes the application's request-reply services
// through the NATS services protocol (the protocol behind nats.go/micro), so
// `nats micro ls`, `nats micro info <module>` and `nats micro stats <module>`
// work against the application with no extra code. One service is exposed
// per module that owns request-reply services, with one endpoint per service.
// Stats include the standard per-endpoint fields and, in the data field,
// mono's queue wait time, expired and rejected counts and pool state.
//
// Discovery is opt-in because it adds subscriptions. The framework answers
// the control subjects itself and keeps its own subscriptions, worker pools
// and Mono-Error headers for the traffic; it does not route requests through
// nats.go/micro.
//
// Example:
//
//	mono.NewMonoApplication(mono.WithServiceDiscovery(mono.ServiceDiscoveryConfig{
//	    Version:     "1.4.2",
//	    Description: "orders API",
//	}))
func WithServiceDiscovery(cfg ...types.ServiceDiscoveryConfig) MonoFrameworkOption {
	return func(c *types.MonoFrameworkConfig) error {
		var sd types.ServiceDiscoveryConfig
		if len(cfg) > 0 {
			sd = cfg[0]
		}
		if sd.Version != "" && !semVerRegexp.MatchString(sd.Version) {
			return errors.WrapInvalidConfiguration(0, "WithServiceDiscovery", sd.Version,
				"version must be semantic (for example 1.2.3); the NATS services protocol rejects other forms")
		}
		if sd.Metadata != nil {
			sd.Metadata = maps.Clone(sd.Metadata)
		}
		c.ServiceDiscovery = &sd
		return nil
	}
}

// semVerRegexp is the version pattern the NATS services protocol accepts.
var semVerRegexp = regexp.MustCompile(`^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-((?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*)(?:\.(?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*))*))?(?:\+([0-9a-zA-Z-]+(?:\.[0-9a-zA-Z-]+)*))?$`)

// WithSubscriptionStatsLogInterval enables a periodic Debug log of
// MonoFramework.SubscriptionStats: for every request-reply, queue group and
// event consumer subscription, the NATS client buffer (pending, dropped,
// delivered) and the worker pool behind it (active, queued, rejected,
// expired). Zero (the default) disables it. Applications that export metrics
// should call SubscriptionStats themselves instead.
//
// The stats of every pull consumer (StreamConsumerStats) are logged as well, at
// the cost of one JetStream request per consumer and interval.
//
// Example:
//
//	mono.NewMonoApplication(mono.WithSubscriptionStatsLogInterval(30*time.Second))
func WithSubscriptionStatsLogInterval(d time.Duration) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if d < 0 {
			return errors.WrapInvalidConfiguration(0, "WithSubscriptionStatsLogInterval", d, "interval must not be negative")
		}
		cfg.SubscriptionStatsLogInterval = d
		return nil
	}
}

// WithNATSClientName sets the name the framework's NATS client connection
// reports to the server (nats.Name). It shows up in the server's /connz
// monitoring endpoint and logs, so connections can be attributed to an
// application. Default: "mono".
//
// Example:
//
//	mono.NewMonoApplication(mono.WithNATSClientName("orders-api"))
func WithNATSClientName(name string) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if name == "" {
			return errors.WrapInvalidConfiguration(0, "WithNATSClientName", name, "client name cannot be empty")
		}
		cfg.NATSOptions.ClientName = name
		return nil
	}
}

// WithNATSClientOptions adds nats.go options to the framework's client
// connection (reconnect wait, ping interval, a custom error handler, ...).
//
// The framework always applies its own defaults first: the connection name,
// an error handler that routes slow-consumer and other client errors to the
// framework logger, disconnect/reconnect/closed handlers that log connection
// events, and a drain timeout. Options given here are applied after them, so
// they can add to or override those defaults.
//
// An option that sets TLS, nats.Options.TLSConfig included, requires TLS: the
// connection fails with nats.ErrSecureConnWanted when the server has none.
//
// Example:
//
//	mono.NewMonoApplication(mono.WithNATSClientOptions(
//	    nats.ReconnectWait(2*time.Second),
//	    nats.PingInterval(20*time.Second),
//	))
func WithNATSClientOptions(opts ...nats.Option) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		for i, opt := range opts {
			if opt == nil {
				return errors.WrapInvalidConfiguration(0, "WithNATSClientOptions", i, "client option cannot be nil")
			}
		}
		cfg.NATSOptions.ClientOptions = append(cfg.NATSOptions.ClientOptions, opts...)
		return nil
	}
}

// WithShutdownTimeout sets the graceful shutdown timeout. It bounds the
// lifecycle part of Stop (drain, in-flight handlers, module and plugin Stop)
// when the context passed to Stop has no deadline of its own; a context with a
// deadline is used as is. The drain keeps a reserve of the remaining time (5s,
// or a quarter of it when that is smaller) for module Stop. The timeout must be at least 1 second to allow proper cleanup, and at
// least WithShutdownDrainTimeout.
//
// Example:
//
//	mono.NewMonoApplication(mono.WithShutdownTimeout(30*time.Second))
func WithShutdownTimeout(timeout time.Duration) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if timeout < time.Second {
			return errors.WrapInvalidConfiguration(0, "WithShutdownTimeout", timeout,
				"timeout must be at least 1 second")
		}
		cfg.ShutdownTimeout = timeout
		return nil
	}
}

// WithLogger sets a custom logger for the framework, used instead of the
// built-in one: the level, format, output and source options are then
// ignored. The logger cannot be nil. WithLogger and WithCustomLogger are
// equivalent; use either.
//
// The logger implements Logger, whose With, WithModule and WithError return a
// Logger, so a *slog.Logger needs a small adapter.
//
// To enable NATS server logging, use WithNATSLogging in addition to this option.
//
// Example:
//
//	type slogLogger struct{ *slog.Logger }
//
//	func (l slogLogger) With(args ...any) mono.Logger    { return slogLogger{l.Logger.With(args...)} }
//	func (l slogLogger) WithModule(m string) mono.Logger { return slogLogger{l.Logger.With("module", m)} }
//	func (l slogLogger) WithError(err error) mono.Logger { return slogLogger{l.Logger.With("error", err)} }
//
//	logger := slogLogger{slog.New(slog.NewJSONHandler(os.Stdout, nil))}
//	mono.NewMonoApplication(mono.WithLogger(logger))
func WithLogger(logger types.Logger) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if logger == nil {
			return errors.WrapInvalidConfiguration(0, "WithLogger", nil,
				"logger cannot be nil")
		}
		cfg.Logger = logger
		return nil
	}
}

// WithNATSLogging configures NATS server logging flags.
// All flags are disabled by default.
// When any flag is enabled, NATS server logs are routed through the framework's
// logging system with a "nats-server" component identifier.
//
// Parameters:
//   - debug: enables debug-level logging (verbose operational info)
//   - trace: enables trace-level logging (message tracing)
//   - sysTrace: enables system trace logging (internal NATS operations)
//
// This option is independent of WithLogger and can be used with either a
// custom logger or the default framework logger.
//
// Example:
//
//	mono.NewMonoApplication(
//	    mono.WithLogger(logger),
//	    mono.WithNATSLogging(true, false, false),  // Enable debug logging only
//	)
func WithNATSLogging(debug, trace, sysTrace bool) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		cfg.NATSOptions.LogDebug = debug
		cfg.NATSOptions.LogTrace = trace
		cfg.NATSOptions.LogSysTrace = sysTrace
		return nil
	}
}

// WithLogLevel sets the log level for the framework logger.
// Valid levels are: LogLevelDebug, LogLevelInfo, LogLevelWarn, LogLevelError.
//
// Example:
//
//	mono.NewMonoApplication(mono.WithLogLevel(mono.LogLevelDebug))
func WithLogLevel(level types.LogLevel) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if level < types.LogLevelDebug || level > types.LogLevelError {
			return errors.WrapInvalidConfiguration(0, "WithLogLevel", level,
				"invalid log level")
		}
		cfg.LoggerOptions.Level = level
		return nil
	}
}

// WithLogFormat sets the log format (JSON or Text).
// Valid formats are: LogFormatJSON, LogFormatText.
//
// Example:
//
//	mono.NewMonoApplication(mono.WithLogFormat(mono.LogFormatJSON))
func WithLogFormat(format types.LogFormat) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if format != types.LogFormatJSON && format != types.LogFormatText {
			return errors.WrapInvalidConfiguration(0, "WithLogFormat", format,
				"invalid log format")
		}
		cfg.LoggerOptions.Format = format
		return nil
	}
}

// WithLogOutput sets the output writer for logs.
// The writer cannot be nil.
//
// Example:
//
//	var buf bytes.Buffer
//	mono.NewMonoApplication(mono.WithLogOutput(&buf))
func WithLogOutput(w io.Writer) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if w == nil {
			return errors.WrapInvalidConfiguration(0, "WithLogOutput", nil,
				"output writer cannot be nil")
		}
		cfg.LoggerOptions.Output = w
		return nil
	}
}

// WithLogSource enables/disables source file and line number in log entries.
// When enabled, logs will include the file:line where the log was called.
//
// Example:
//
//	mono.NewMonoApplication(mono.WithLogSource(true))
func WithLogSource(enable bool) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		cfg.LoggerOptions.AddSource = enable
		return nil
	}
}

// WithCustomLogger allows injection of a custom logger instance.
// This bypasses the logger factory and uses the provided logger directly.
// The logger cannot be nil. It is equivalent to WithLogger, which shows how
// to adapt a *slog.Logger.
//
// Example:
//
//	customLogger := myLoggerFactory.NewLogger("application")
//	mono.NewMonoApplication(mono.WithCustomLogger(customLogger))
func WithCustomLogger(logger types.Logger) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if logger == nil {
			return errors.WrapInvalidConfiguration(0, "WithCustomLogger", nil,
				"logger cannot be nil")
		}
		cfg.Logger = logger
		cfg.LoggerOptions.UseDefault = true // Mark that custom logger is in use
		return nil
	}
}

// WithJetStreamDomain sets the JetStream domain for the NATS server.
// The domain cannot be empty.
//
// Example:
//
//	mono.NewMonoApplication(mono.WithJetStreamDomain("production"))
func WithJetStreamDomain(domain string) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if domain == "" {
			return errors.WrapInvalidConfiguration(0, "WithJetStreamDomain", domain,
				"JetStream domain cannot be empty")
		}
		cfg.NATSOptions.JetStreamDomain = domain
		return nil
	}
}

// WithJetStreamStorageDir sets the JetStream storage directory.
// The directory path cannot be empty.
//
// Example:
//
//	mono.NewMonoApplication(mono.WithJetStreamStorageDir("./data/jetstream"))
func WithJetStreamStorageDir(dir string) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if dir == "" {
			return errors.WrapInvalidConfiguration(0, "WithJetStreamStorageDir", dir,
				"storage directory cannot be empty")
		}
		cfg.NATSOptions.JetStreamEnabled = true
		cfg.NATSOptions.JetStreamDir = dir
		return nil
	}
}

// WithJetStreamSyncInterval sets how often the embedded server syncs JetStream
// data to disk, at least types.MinJetStreamSyncInterval (100ms). The default is
// nats-server's 2 minutes.
//
// JetStream acknowledges a publish once the data is handed to the operating
// system. It survives a crash of the application, but until the next sync a
// power loss or a kernel crash can lose it. The interval bounds that window; it
// adds next to nothing to a publish. It matters most for a stream with one
// replica, since with three the other servers hold a copy.
//
// It requires JetStream and overrides sync_interval of a NATS config file. The
// last of WithJetStreamSyncInterval and WithJetStreamSyncAlways counts.
//
// Example:
//
//	mono.NewMonoApplication(
//	    mono.WithJetStreamStorageDir("./data/jetstream"),
//	    mono.WithJetStreamSyncInterval(10*time.Second),
//	)
func WithJetStreamSyncInterval(d time.Duration) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if d < types.MinJetStreamSyncInterval {
			return errors.WrapInvalidConfiguration(0, "WithJetStreamSyncInterval", d,
				fmt.Sprintf("sync interval must be at least %v; use WithJetStreamSyncAlways to sync every write", types.MinJetStreamSyncInterval))
		}
		cfg.NATSOptions.JetStreamSyncInterval = d
		cfg.NATSOptions.JetStreamSyncAlways = false
		return nil
	}
}

// WithJetStreamSyncAlways makes the embedded server sync JetStream data to disk
// before it acknowledges a publish, so that an acknowledged message survives a
// power loss. Every publish then waits for the disk: expect about a tenth of
// the throughput of a single publisher, more or less depending on the disk. See
// WithJetStreamSyncInterval, which bounds the loss at a much lower cost.
//
// It requires JetStream and overrides sync_interval of a NATS config file.
//
// Example:
//
//	mono.NewMonoApplication(
//	    mono.WithJetStreamStorageDir("./data/jetstream"),
//	    mono.WithJetStreamSyncAlways(),
//	)
func WithJetStreamSyncAlways() MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		cfg.NATSOptions.JetStreamSyncAlways = true
		cfg.NATSOptions.JetStreamSyncInterval = 0
		return nil
	}
}

// WithNATSClustering enables NATS clustering with the specified configuration.
//
// Parameters:
//   - clusterName: Name of the NATS cluster (must not be empty)
//   - clusterHost: Host address for cluster communication (e.g., "127.0.0.1")
//   - clusterPort: Port for cluster communication (e.g., 6222), must be between 1024 and 65535
//   - routes: URLs to other cluster nodes (e.g., "nats://node1:6222")
//
// Without JetStream, a seed node (the first node in a cluster) may have no
// routes and the other nodes point to the seed node's cluster URL. With
// JetStream, every server must list the same routes (all servers, its own
// included: a server ignores the route to itself) and set WithNATSServerName;
// NewMonoApplication returns an error otherwise. In Kubernetes, use the fully
// qualified names of a StatefulSet's pods behind a headless Service
// (<pod>.<service>.<namespace>.svc.cluster.local). A route must have the form
// nats://[user:password@]host:port; WithNATSClusterAuth adds the credentials.
//
// With a NATS config file (WithNATSConfigFile), the values are merged into the
// file's cluster{} block: name, host and port come from here, routes are added
// to the file's cluster.routes (the server uses both lists), and the file's
// other cluster settings (authorization, TLS, permissions, pool size,
// compression) apply. Before v0.2.0 they were silently dropped.
//
// Do not enable clustering on a storage directory that already holds JetStream
// data from a standalone server: about 30s after a clustered server recovers,
// nats-server deletes every local stream and consumer the cluster's meta
// layer does not know. Start the cluster on empty storage and move the data
// with backup and restore, mirrors or sources.
//
// Example (seed node):
//
//	mono.NewMonoApplication(
//	    mono.WithNATSClustering("my-cluster", "127.0.0.1", 6222, nil),
//	)
//
// Example (non-seed node):
//
//	mono.NewMonoApplication(
//	    mono.WithNATSClustering("my-cluster", "127.0.0.1", 6223, []string{"nats://127.0.0.1:6222"}),
//	)
func WithNATSClustering(clusterName, clusterHost string, clusterPort int, routes []string) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if clusterName == "" {
			return errors.WrapInvalidConfiguration(0, "WithNATSClustering", clusterName,
				"cluster name cannot be empty")
		}
		if clusterHost == "" {
			return errors.WrapInvalidConfiguration(0, "WithNATSClustering", clusterHost,
				"cluster host cannot be empty")
		}
		if clusterPort < 1024 || clusterPort > 65535 {
			return errors.WrapInvalidConfiguration(0, "WithNATSClustering", clusterPort,
				"cluster port must be between 1024 and 65535")
		}
		// Validate route format. A route is never quoted in the error: it may
		// carry credentials.
		for i, route := range routes {
			if route == "" {
				return errors.WrapInvalidConfiguration(0, "WithNATSClustering", route,
					fmt.Sprintf("cluster route at index %d cannot be empty", i))
			}
			if err := natsmgr.ValidateRouteURL(i, route); err != nil {
				return errors.WrapInvalidConfiguration(0, "WithNATSClustering", fmt.Sprintf("routes[%d]", i), err.Error())
			}
		}
		cfg.NATSOptions.ClusterName = clusterName
		cfg.NATSOptions.ClusterHost = clusterHost
		cfg.NATSOptions.ClusterPort = clusterPort
		// Defensive copy to prevent unintended slice sharing
		if len(routes) > 0 {
			cfg.NATSOptions.ClusterRoutes = make([]string, len(routes))
			copy(cfg.NATSOptions.ClusterRoutes, routes)
		} else {
			cfg.NATSOptions.ClusterRoutes = nil
		}
		return nil
	}
}

// WithNATSServerName sets the name of the embedded NATS server (server_name).
// With a NATS config file that also sets server_name, the two must be equal
// (see below).
//
// Clustered JetStream (WithNATSClustering together with JetStream) requires a
// server name, and it must be:
//
//   - unique within the cluster (and across a supercluster or leafnodes that
//     share JetStream): JetStream identifies every RAFT peer, of the meta group
//     and of each stream and consumer, by server name, so two servers with the
//     same name break placement and leader election. nats-server closes a
//     route from a server reporting its own name ("Remote server has a
//     duplicate name");
//   - stable across restarts: a server's stored JetStream state belongs to its
//     name, so a restarted server must come back under the same name.
//
// The framework checks only that a name is set and is valid (not empty, no
// whitespace); uniqueness and stability come from the deployment. A
// Kubernetes StatefulSet pod name (my-app-0, my-app-1, ...) is both; a
// Deployment's generated pod name is unique but changes on every restart, and
// a random value is neither. NewMonoApplication returns an error when
// clustering and JetStream are both configured programmatically without a
// server name and without a config file that could provide one.
//
// Renaming a JetStream server makes it a new peer, and the cluster removes the
// local replicas assigned to the old name. When a NATS config file also sets
// server_name, NewMonoApplication (which starts the embedded server) fails
// unless the two are equal, rather than renaming the server silently.
//
// Example:
//
//	mono.NewMonoApplication(
//	    mono.WithNATSServerName(os.Getenv("POD_NAME")),
//	    mono.WithNATSClustering("orders", "0.0.0.0", 6222, routes),
//	    mono.WithJetStreamStorageDir("/data/jetstream"),
//	)
func WithNATSServerName(name string) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if err := natsmgr.ValidateServerName(name); err != nil {
			return errors.WrapInvalidConfiguration(0, "WithNATSServerName", name, err.Error())
		}
		cfg.NATSOptions.ServerName = name
		return nil
	}
}

// WithNATSClusterAuth requires the given credentials from every cluster route
// and presents them on the routes this server opens.
//
// nats-server only sends the credentials written in a route's URL, so the
// framework adds them to every route URL that has none (routes from
// WithNATSClustering and from a config file alike). The credentials are also
// redacted from the framework's logs and errors. They are only safe on a
// trusted network unless the route listener also uses TLS, which a cluster{}
// block in a NATS config file can configure.
//
// Requires clustering, from WithNATSClustering or a config file; neither value
// may be empty. They replace the user and password of a config file's
// cluster.authorization block. Load the password from a secret, never from
// code.
//
// Example:
//
//	mono.NewMonoApplication(
//	    mono.WithNATSClustering("orders", "0.0.0.0", 6222, routes),
//	    mono.WithNATSClusterAuth("route", os.Getenv("NATS_ROUTE_PASSWORD")),
//	)
func WithNATSClusterAuth(username, password string) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if username == "" {
			return errors.WrapInvalidConfiguration(0, "WithNATSClusterAuth", username,
				"cluster username cannot be empty")
		}
		if password == "" {
			return errors.WrapInvalidConfiguration(0, "WithNATSClusterAuth", "<redacted>",
				"cluster password cannot be empty")
		}
		cfg.NATSOptions.ClusterUsername = username
		cfg.NATSOptions.ClusterPassword = password
		return nil
	}
}

// WithNATSClusterTLS makes the routes between the servers of a cluster use
// mutual TLS. Each server presents certFile/keyFile (PEM), requires a
// certificate from every peer, and accepts only peers whose certificate is
// signed by the CA in caFile. On a route it opens, the peer's certificate must
// also match the route URL's host, so the certificate needs a DNS name (or IP
// SAN) for every route host, for example the wildcard
// *.<headless-service>.<namespace>.svc.cluster.local in Kubernetes. Usable as
// both server and client: include both extended key usages (or none).
//
// The certificate and key are read again when the files change (checked at
// most every 10 seconds, on the next route handshake), so a renewed
// certificate, such as a Kubernetes Secret updated by cert-manager, is used
// for new routes without a restart; routes already established keep their
// session. A change of CA needs a restart.
//
// Route TLS and WithNATSClusterAuth combine: TLS encrypts the routes and
// authenticates peers by certificate, the password is checked on top. All
// servers of a cluster must agree: a server with TLS and one without cannot
// route to each other, so turning it on for a running cluster takes a restart
// of every server (or a blue-green cutover).
//
// Requires clustering (WithNATSClustering or a config file); none of the
// paths may be empty. It cannot be combined with a cluster { tls {} } block in
// a NATS config file. Unreadable or invalid files, or a certificate not
// signed by the CA in caFile for both TLS server and client use, make
// NewMonoApplication fail when the embedded server starts. Any certificate
// the CA signs can join the cluster: use a CA dedicated to the routes. The
// client listener is not affected (see WithNATSClientTLS and
// WithNATSAutoTLS).
//
// Example:
//
//	mono.NewMonoApplication(
//	    mono.WithNATSClustering("orders", "0.0.0.0", 6222, routes),
//	    mono.WithNATSClusterTLS("/etc/nats-route-tls/tls.crt", "/etc/nats-route-tls/tls.key", "/etc/nats-route-tls/ca.crt"),
//	)
func WithNATSClusterTLS(certFile, keyFile, caFile string) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		for _, f := range []struct{ name, value string }{{"certificate", certFile}, {"key", keyFile}, {"CA", caFile}} {
			if f.value == "" {
				return errors.WrapInvalidConfiguration(0, "WithNATSClusterTLS", "",
					"cluster TLS "+f.name+" file cannot be empty")
			}
		}
		cfg.NATSOptions.ClusterTLSCertFile = certFile
		cfg.NATSOptions.ClusterTLSKeyFile = keyFile
		cfg.NATSOptions.ClusterTLSCAFile = caFile
		return nil
	}
}

// WithNATSClientTLS makes the client listener (client-to-server
// connections) require TLS with a certificate from files: CertFile/KeyFile
// (PEM) is presented to clients, and with ClientCAFile set every client must
// present a certificate signed by a CA in that file (mutual TLS). The
// certificate must allow TLS server use and name the host clients dial, for
// example the DNS name of a Kubernetes Service. A client that first connected
// by host name verifies the servers of a cluster it discovers by IP address
// against that host name, so the Service name covers the pods behind it.
//
// The certificate and key are read again when the files change (checked at
// most every 10 seconds, on the next connection), so a renewed certificate,
// such as a Kubernetes Secret updated by cert-manager, is used for new
// connections without a restart; connections already established keep their
// session. The client CA is read once: replacing it needs a restart (add the
// new CA to the file next to the old one first, so clients with either keep
// connecting). Clients renew their own certificate with
// helper.NATSClientTLS.
//
// Without ClientCAFile the listener encrypts but does not authenticate: any
// client that reaches the port connects without credentials, with the
// global account, as without TLS. A client certificate authenticates a client
// but does not authorize it:
// every client with a valid certificate gets the permissions of the account
// it connects to (the global account unless a NATS config file defines
// users), including JetStream and the service discovery subjects. Restrict
// who can reach the port (a Kubernetes NetworkPolicy, for example) and who
// gets a certificate.
//
// ClientCAFile must not share a CA with the routes (NewMonoApplication fails
// if a client CA is, or chains to, a route CA, or the other way round):
// every server accepts any certificate from the route CA as a cluster peer,
// so a client holding one could join the cluster.
//
// The framework's own client connects in-process (as with WithNATSAutoTLS),
// without TLS. Plaintext TCP clients are refused. It cannot be combined with
// WithNATSAutoTLS, WithNATSDontListen, or a NATS config file with a
// top-level tls {} block, allow_non_tls (it would let plaintext clients in)
// or ocsp (stapling needs the certificate in the file's tls {} block). The
// route CA check covers WithNATSClusterTLS and a config file's
// cluster { tls {} } block alike. Unreadable or invalid files, a certificate that has expired or
// does not allow server use make NewMonoApplication fail when the embedded
// server starts. Routes are not affected (see WithNATSClusterTLS).
//
// Example:
//
//	mono.NewMonoApplication(
//	    mono.WithNATSHost("0.0.0.0"),
//	    mono.WithNATSClientTLS(types.ClientTLSConfig{
//	        CertFile:     "/etc/nats-client-tls/tls.crt",
//	        KeyFile:      "/etc/nats-client-tls/tls.key",
//	        ClientCAFile: "/etc/nats-client-tls/ca.crt",
//	    }),
//	)
func WithNATSClientTLS(clientTLS types.ClientTLSConfig) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if err := clientTLS.Validate(); err != nil {
			return errors.WrapInvalidConfiguration(0, "WithNATSClientTLS", clientTLS.CertFile, err.Error())
		}
		cfg.NATSOptions.ClientTLS = clientTLS.Clone()
		return nil
	}
}

// WithNATSExternalServer makes the application a client of an external NATS
// server or cluster instead of starting an embedded one (client-only mode).
// The framework connects to ext.URLs with the credentials (a .creds file, or
// a username and password) and TLS settings of ext, and runs every module on
// that connection: services, events, stream consumers, cron services and the
// JetStream plugins work as with the embedded server, with the same module
// code. The application starts no NATS server, opens no listener and writes
// no JetStream data to local disk; streams, consumers and KV buckets live on
// the external server.
//
// Whether JetStream is available is the external server's decision: Start
// waits for it (WithJetStreamReadyTimeout) and fails a module that requires
// it when the account has none. The initial connection is retried while no
// server is reachable, for at most WithStartupReadyTimeout (default 10s); an
// authentication or TLS failure fails at once. Once connected the client
// reconnects without limit (override with nats.MaxReconnects in
// WithNATSClientOptions).
//
// With RequireTLS (or a tls:// URL, CAFile or CertFile) every connection uses
// TLS, and a server that does not offer it is refused. The framework does not
// require TLS by itself: production deployments should set RequireTLS.
//
// The options that configure the embedded server cannot be combined with it
// (NewMonoApplication fails): WithNATSHost, WithNATSPort, WithNATSDontListen,
// WithNATSInProcessConn, WithNATSConfigFile, WithNATSLogging,
// WithNATSMaxPayload (the server decides), WithNATSClustering,
// WithNATSServerName, WithNATSClusterAuth, WithNATSClusterTLS,
// WithNATSSystemAccount, WithNATSClientTLS, WithNATSAutoTLS,
// WithJetStreamStorageDir and WithJetStreamDomain. WithNATSClientName,
// WithNATSClientOptions, WithStartupReadyTimeout and the JetStream timing and
// replica options apply. The configuration is validated (see
// types.ExternalNATSConfig.Validate) and copied.
//
// Example:
//
//	mono.NewMonoApplication(
//	    mono.WithNATSExternalServer(types.ExternalNATSConfig{
//	        URLs:       []string{"tls://nats.internal:4222"},
//	        CredsFile:  "/etc/nats/app.creds",
//	        CAFile:     "/etc/nats/ca.crt",
//	        RequireTLS: true,
//	    }),
//	)
func WithNATSExternalServer(ext types.ExternalNATSConfig) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if err := ext.Validate(); err != nil {
			return errors.WrapInvalidConfiguration(0, "WithNATSExternalServer", "<redacted>", err.Error())
		}
		cfg.NATSOptions.External = ext.Clone()
		return nil
	}
}

// WithNATSSystemAccount adds a user of the NATS system account ($SYS) to the
// embedded server, for operator tooling: `nats server report jetstream`,
// `nats server raft peer-remove` (removing a server from the JetStream meta
// group, which retiring servers for good requires, for example at the end of
// a blue-green cutover) and the other system requests.
//
// Clients without credentials keep working as before, in the global account
// where the application's streams and consumers live: nats-server requires a
// password only from the system account user as long as no other accounts and
// no client authorization are configured. A client that sends credentials (a
// URL with user info, a token, nats.UserInfo in WithNATSClientOptions) used to
// be accepted regardless; it is now checked and rejected unless they are the
// system account user's, so remove leftover credentials from client URLs. Enabling the option on a running
// cluster one server at a time is safe, since every server uses the same
// default system account. The user can connect wherever the client listener
// is reachable, so keep that listener private (WithNATSHost("127.0.0.1"), a
// port-forward for operators) and load the password from a secret, never from
// code. The password is not logged.
//
// Neither value may be empty. A NATS config file that configures accounts,
// system_account, an authorization block or an operator is rejected when the
// embedded server starts (NewMonoApplication returns the error): add the
// system account user to that file instead.
//
// Example:
//
//	mono.NewMonoApplication(
//	    mono.WithNATSSystemAccount("admin", os.Getenv("NATS_SYSTEM_PASSWORD")),
//	)
func WithNATSSystemAccount(username, password string) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if username == "" {
			return errors.WrapInvalidConfiguration(0, "WithNATSSystemAccount", username,
				"system account username cannot be empty")
		}
		if password == "" {
			return errors.WrapInvalidConfiguration(0, "WithNATSSystemAccount", "<redacted>",
				"system account password cannot be empty")
		}
		cfg.NATSOptions.SystemAccountUsername = username
		cfg.NATSOptions.SystemAccountPassword = password
		return nil
	}
}

// WithNATSMaxPayload sets the maximum payload size for NATS messages.
// The size must be between 1KB (1024 bytes) and 8MB (8388608 bytes).
//
// Example:
//
//	mono.NewMonoApplication(mono.WithNATSMaxPayload(2 * 1024 * 1024)) // 2 MB
func WithNATSMaxPayload(bytes int32) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		const minPayload = 1024    // 1 KB
		const maxPayload = 8388608 // 8 MB

		if bytes < minPayload {
			return errors.WrapInvalidConfiguration(0, "WithNATSMaxPayload", bytes,
				fmt.Sprintf("max payload must be at least %d bytes (1 KB), got %d", minPayload, bytes))
		}
		if bytes > maxPayload {
			return errors.WrapInvalidConfiguration(0, "WithNATSMaxPayload", bytes,
				fmt.Sprintf("max payload must be at most %d bytes (8 MB), got %d", maxPayload, bytes))
		}
		cfg.NATSOptions.MaxPayload = bytes
		cfg.NATSOptions.MaxPayloadSet = true
		return nil
	}
}

// WithStartupReadyTimeout sets the maximum time to wait for the NATS server to be ready.
// The timeout must be between 3 seconds and 60 seconds. Default is 10 seconds.
//
// Example:
//
//	mono.NewMonoApplication(mono.WithStartupReadyTimeout(15 * time.Second))
func WithStartupReadyTimeout(timeout time.Duration) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if timeout < 3*time.Second || timeout > 60*time.Second {
			return errors.WrapInvalidConfiguration(0, "WithStartupReadyTimeout", timeout,
				fmt.Sprintf("ready timeout must be between 3s and 60s, got %s", timeout))
		}
		cfg.NATSOptions.StartupReadyTimeout = timeout
		return nil
	}
}

// WithQueueGroupOptimisticWindow enables optimistic publish mode for queue group services.
//
// When set to a duration > 0, queue group clients will use request-reply (with ACK) for
// the first send, then switch to fire-and-forget publish for subsequent sends within the
// specified window. This improves performance while maintaining service availability detection.
//
// The window must be at least 100 milliseconds to be meaningful. Common values are 1-5 seconds.
// When set to 0 (default), optimistic mode is disabled and all sends use ACK.
//
// Example:
//
//	mono.NewMonoApplication(mono.WithQueueGroupOptimisticWindow(1 * time.Second))
func WithQueueGroupOptimisticWindow(window time.Duration) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if window != 0 && window < 100*time.Millisecond {
			return errors.WrapInvalidConfiguration(0, "WithQueueGroupOptimisticWindow", window,
				"window must be 0 (disabled) or at least 100ms")
		}
		cfg.QueueGroupOptimisticWindow = window
		return nil
	}
}

// WithShutdownDrainTimeout sets how long Stop waits for subscriptions to drain
// and for in-flight handlers to finish before it cancels the runtime context
// and stops modules. When not set, the drain timeout is
// types.DefaultShutdownDrainTimeout (30s, the nats.go drain default) capped
// at the shutdown timeout. At Stop the budget is further reduced by the module
// Stop reserve (5s, or a quarter of the remaining time when that is smaller),
// so WithShutdownTimeout(5*time.Second) alone yields a 3.75s drain. An
// explicit value must be positive and must not exceed WithShutdownTimeout,
// which is checked once all options are applied.
//
// Keep it below the orchestrator's termination grace period (Kubernetes
// defaults to 30s), with room for module Stop, so a stuck handler cannot
// cause the process to be killed before modules have stopped cleanly.
//
// Example:
//
//	mono.NewMonoApplication(
//	    mono.WithShutdownDrainTimeout(10*time.Second),
//	    mono.WithShutdownTimeout(20*time.Second),
//	)
func WithShutdownDrainTimeout(timeout time.Duration) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if timeout <= 0 {
			return errors.WrapInvalidConfiguration(0, "WithShutdownDrainTimeout", timeout,
				"drain timeout must be positive")
		}
		cfg.ShutdownDrainTimeout = timeout
		return nil
	}
}

// WithDeadlineSkewAllowance sets the clock skew tolerated when a request-reply
// handler decides whether the caller's deadline has already passed.
//
// Request-reply clients send the caller's deadline in the Mono-Deadline header
// (absolute Unix milliseconds) and the remaining time in Mono-Timeout. On the
// handling instance a request whose deadline passed by more than the allowance
// while it waited in the queue is dropped without running the handler (the
// caller has given up); otherwise the handler runs with a context that expires
// at the caller's deadline. When the two headers disagree by more than the
// allowance (the clocks are out of step) the clock-independent Mono-Timeout is
// used and a warning is logged. Default: types.DefaultDeadlineSkewAllowance
// (250ms). Set it to the largest clock difference you expect between callers
// and this instance.
//
// Example:
//
//	mono.NewMonoApplication(mono.WithDeadlineSkewAllowance(time.Second))
func WithDeadlineSkewAllowance(d time.Duration) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if d < 0 {
			return errors.WrapInvalidConfiguration(0, "WithDeadlineSkewAllowance", d,
				"skew allowance must not be negative")
		}
		cfg.DeadlineSkewAllowance = d
		return nil
	}
}

// WithJetStreamReadyTimeout bounds how long the framework waits for JetStream
// while it starts.
//
// Start waits, before it starts plugins and modules, until JetStream answers.
// It then retries each step of setting up the streams and consumers of stream
// consumer, cron and event stream consumer services while it fails with an
// error that can clear by itself: a timeout, no responders, "JetStream system
// temporarily unavailable", no peers for placement yet, a stream or consumer
// that is offline. Any other error fails Start at once. Each wait or retried
// step is bounded by d (and by the Start context).
//
// In a single server JetStream answers at once and nothing is retried. In a
// cluster, JetStream has no leader until a quorum of the servers is routed, a
// replicated stream or consumer can only be updated once its replicas are
// current, and a restarted server must catch up first; servers that start
// together therefore wait for each other here instead of failing and
// restarting. Default: types.DefaultJetStreamReadyTimeout (2 minutes). d must
// be positive.
//
// Example:
//
//	mono.NewMonoApplication(mono.WithJetStreamReadyTimeout(5 * time.Minute))
func WithJetStreamReadyTimeout(d time.Duration) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if d <= 0 {
			return errors.WrapInvalidConfiguration(0, "WithJetStreamReadyTimeout", d,
				"JetStream ready timeout must be positive")
		}
		cfg.JetStreamReadyTimeout = d
		return nil
	}
}

// WithJetStreamDefaultReplicas sets the number of replicas of the streams the
// framework creates for services whose configuration leaves Replicas at 0:
// the streams of stream consumer services (StreamConsumerConfig.Stream), of
// event stream consumers, and of cron services (CronServiceConfig.Replicas).
// Their consumers follow the stream unless their own Replicas is set.
//
// Without it these streams have one replica, so in a cluster each lives on a
// single server and is unavailable while that server is down; a cron schedule
// stops firing. Use 3 (or 5) in a cluster of at least as many servers: a
// replicated stream keeps working while fewer than half of its replicas are
// down, so 2 replicas tolerate no loss. n must be between 1 and
// types.MaxJetStreamReplicas (5), and above 1 requires clustering (from
// WithNATSClustering or a config file). Raising it updates existing streams:
// nats-server adds the replicas to a stream in place.
//
// Example:
//
//	mono.NewMonoApplication(
//	    mono.WithNATSClustering("orders", "0.0.0.0", 6222, routes),
//	    mono.WithJetStreamDefaultReplicas(3),
//	)
func WithJetStreamDefaultReplicas(n int) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if n < 1 || n > types.MaxJetStreamReplicas {
			return errors.WrapInvalidConfiguration(0, "WithJetStreamDefaultReplicas", n,
				fmt.Sprintf("replicas must be between 1 and %d", types.MaxJetStreamReplicas))
		}
		cfg.JetStreamDefaultReplicas = n
		return nil
	}
}

// WithDefaultServiceConcurrency sets the number of handlers that may run at
// once for each request-reply service whose own options leave MaxConcurrency
// at 0.
//
// nats.go delivers a subscription's messages one at a time, so the framework
// runs handlers on a bounded worker pool per subscription (see ServiceOptions).
// Without this option a request-reply pool holds runtime.GOMAXPROCS(0)*4
// workers. Pass 1 to run request-reply handlers serially, as versions before
// worker pools did; a single registration can still override the default with
// WithMaxConcurrency. Queue group services and event consumers are serial
// unless their own registration sets MaxConcurrency, so this default does not
// affect them.
//
// The value must be at least 1.
//
// Example:
//
//	mono.NewMonoApplication(mono.WithDefaultServiceConcurrency(16))
func WithDefaultServiceConcurrency(n int) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if n < 1 {
			return errors.WrapInvalidConfiguration(0, "WithDefaultServiceConcurrency", n,
				"concurrency must be at least 1")
		}
		cfg.DefaultServiceConcurrency = n
		return nil
	}
}

// WithStrictModuleBoundaries makes module boundary violations fail instead of
// being recorded. A violation is a call that crosses a boundary the module did
// not declare: registering on, unregistering from or otherwise mutating a
// dependency's ServiceContainer, asking for a channel service under another
// module's name, or publishing to, requesting or subscribing to the
// services.<module>.<service> subject of a module that is neither itself, one
// of its Dependencies() nor a plugin (which bypasses the port, the dependency
// container, altogether), or, for a module that implements
// ServiceConsumerModule, looking up a dependency service that is not in its
// ConsumeServices() list or sending to that service's subject on the event
// bus. With this option such a call returns ErrModuleBoundaryViolation (void
// container methods become no-ops). An undeclared use fails when the module
// makes the call, not at startup (except for a lookup made in
// SetDependencyServiceContainer, which fails the start of the module), so
// complete every ConsumeServices() list (the default mode reports what is
// missing) before turning the option on.
//
// Without it, the default, the call goes through, is warned once per module,
// kind, dependency and subject, and is reported by MonoApplication.ModuleBoundaries() and in the
// Stop log, so an existing application keeps working while the report shows
// where its modules step outside their declared boundaries. Turn the option on
// once the report is clean, and in tests.
//
// Example:
//
//	mono.NewMonoApplication(mono.WithStrictModuleBoundaries())
func WithStrictModuleBoundaries() MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		cfg.StrictModuleBoundaries = true
		return nil
	}
}

// WithModuleSelection sets the module selection of this process: which of the
// registered modules it runs (see types.ModuleSelection). The choice is made at
// runtime, when the application starts, not when it is built, so one binary
// serves every selection. Register every module as usual; the ones left out are
// run by another process of the same application on the same NATS.
func WithModuleSelection(sel types.ModuleSelection) MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		if len(sel.Only) > 0 && len(sel.Except) > 0 {
			return errors.WrapInvalidConfiguration(0, "WithModuleSelection", sel, "Only and Except cannot be combined")
		}
		cfg.ModuleSelection = types.ModuleSelection{Only: slices.Clone(sel.Only), Except: slices.Clone(sel.Except)}
		return nil
	}
}

// WithNATSStateless makes the embedded NATS server join the cluster of
// WithNATSClustering without JetStream storage and without a vote. Streams,
// consumers and schedules work as usual, on the servers of the cluster that
// store the data. The process can therefore be started and stopped freely, for
// example by an autoscaler: the number of servers that JetStream needs for a
// majority does not change. Without the option a server that joins becomes a
// voting member, and stays one after it has stopped.
//
// The other options may stay those of the storing applications.
// WithJetStreamStorageDir and the JetStream sync options are ignored, and
// nothing is written to disk. Start waits up to WithJetStreamReadyTimeout until
// the cluster answers, and fails when no server of it stores data. It cannot be
// combined with WithNATSDontListen.
//
// Every server of a cluster connects to every other one, so the number of
// connections grows with the square of the number of servers, and a stateless
// server needs the cluster port and the cluster's credentials. For the workers
// of a module selection a client is recommended instead (MONO_NATS_URL,
// WithNATSExternalServer). A single storing application needs it, since it
// cannot form a cluster.
//
// Example:
//
//	mono.NewMonoApplication(
//	    mono.WithNATSServerName(os.Getenv("POD_NAME")),
//	    mono.WithNATSClustering("shop", "0.0.0.0", 6222, routes),
//	    mono.WithNATSStateless(),
//	)
func WithNATSStateless() MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		cfg.NATSOptions.Stateless = true
		return nil
	}
}

// WithDeploymentFromEnv reads the module selection of this process, and the NATS
// it connects to, from environment variables when the application is created.
// One binary with one main.go can so be deployed whole or as separately scaled
// groups of modules:
//
//	MONO_MODULES         modules to run, comma separated (all others idle)
//	MONO_MODULES_EXCEPT  modules not to run (all others active)
//	MONO_NATS_STATELESS  true: join the cluster of WithNATSClustering without
//	                     storage and without a vote (see WithNATSStateless)
//	MONO_NATS_URL        connect to this NATS instead of embedding a server;
//	                     the options of the embedded server are then ignored
//	MONO_NATS_CREDS, MONO_NATS_USER, MONO_NATS_PASSWORD, MONO_NATS_CA,
//	MONO_NATS_CERT, MONO_NATS_KEY   credentials and TLS files for it
//
// Credentials or TLS files without MONO_NATS_URL are an error. An unset or empty
// variable changes nothing, so with none of them set the application runs every
// module, as without this option.
func WithDeploymentFromEnv() MonoFrameworkOption {
	return func(cfg *types.MonoFrameworkConfig) error {
		only, err := envList("MONO_MODULES")
		if err != nil {
			return err
		}
		except, err := envList("MONO_MODULES_EXCEPT")
		if err != nil {
			return err
		}
		urls, err := envList("MONO_NATS_URL")
		if err != nil {
			return err
		}
		if v := strings.TrimSpace(os.Getenv("MONO_NATS_STATELESS")); v != "" {
			stateless, err := strconv.ParseBool(v)
			switch {
			case err != nil:
				return errors.WrapInvalidConfiguration(0, "MONO_NATS_STATELESS", v, "it must be true or false")
			case stateless && len(urls) > 0:
				return errors.WrapInvalidConfiguration(0, "MONO_NATS_STATELESS", v,
					"it cannot be combined with MONO_NATS_URL: with a URL the process is a client and has no server")
			}
			cfg.NATSOptions.Stateless = stateless
		}
		if sel := (types.ModuleSelection{Only: only, Except: except}); sel.Enabled() {
			if err := WithModuleSelection(sel)(cfg); err != nil {
				return err
			}
		}
		if len(urls) == 0 {
			// The URL was forgotten: the process would embed a server of its
			// own, which nothing else connects to, and look healthy.
			for _, name := range []string{
				"MONO_NATS_CREDS", "MONO_NATS_USER", "MONO_NATS_PASSWORD", "MONO_NATS_CA", "MONO_NATS_CERT", "MONO_NATS_KEY",
			} {
				if os.Getenv(name) != "" {
					return errors.WrapInvalidConfiguration(0, name, "<redacted>", "it needs MONO_NATS_URL, which is not set")
				}
			}
			return nil
		}
		ext := types.ExternalNATSConfig{
			URLs:      urls,
			CredsFile: os.Getenv("MONO_NATS_CREDS"),
			Username:  os.Getenv("MONO_NATS_USER"),
			Password:  os.Getenv("MONO_NATS_PASSWORD"),
			CAFile:    os.Getenv("MONO_NATS_CA"),
			CertFile:  os.Getenv("MONO_NATS_CERT"),
			KeyFile:   os.Getenv("MONO_NATS_KEY"),
		}
		if err := ext.Validate(); err != nil {
			return errors.WrapInvalidConfiguration(0, "MONO_NATS_URL", "<redacted>", err.Error())
		}
		cfg.DeploymentNATS = ext.Clone()
		return nil
	}
}

// envList returns the comma-separated items of an environment variable, without
// surrounding spaces and empty items. A value with separators only is an error,
// since taking it for an unset one would run every module.
func envList(name string) ([]string, error) {
	value := os.Getenv(name)
	var items []string
	for _, item := range strings.Split(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			items = append(items, item)
		}
	}
	if len(items) == 0 && strings.TrimSpace(value) != "" {
		return nil, errors.WrapInvalidConfiguration(0, name, value, "the list is empty")
	}
	return items, nil
}

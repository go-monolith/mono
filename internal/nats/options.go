package nats

import (
	"fmt"
	"strings"
	"time"
	"unicode"

	"github.com/go-monolith/mono/pkg/types"
	natsgo "github.com/nats-io/nats.go"
)

// NATSOption is a functional option for NATS configuration.
type NATSOption func(*NATSConfig) error

// NATSConfig holds NATS server configuration.
type NATSConfig struct {
	Host             string
	Port             int
	DontListen       bool
	UseInProcessConn bool
	JetStreamEnabled bool
	Stateless        bool // no JetStream storage here; the cluster's other servers have it
	JetStreamDomain  string
	StorageDir       string
	// SyncInterval and SyncAlways set when JetStream data is synced to disk;
	// zero and false leave it to the config file or to nats-server.
	SyncInterval   time.Duration
	SyncAlways     bool
	ClusterEnabled bool
	ClusterName    string
	ClusterHost    string
	ClusterPort    int
	ClusterRoutes  []string
	// ServerName is the server_name of the embedded server; empty leaves it
	// to the config file or to nats-server.
	ServerName string
	// ClusterUsername and ClusterPassword authenticate routes: the server
	// requires them from every route and sends them on the routes it opens
	// whose URL carries no credentials of its own.
	ClusterUsername string
	ClusterPassword string
	// SystemAccountUsername and SystemAccountPassword add a user of the
	// system account ($SYS); empty adds none. See applySystemAccount.
	SystemAccountUsername string
	SystemAccountPassword string
	// ClusterTLSCertFile, ClusterTLSKeyFile and ClusterTLSCAFile make the
	// routes use mutual TLS; empty adds none. See applyClusterTLS.
	ClusterTLSCertFile string
	ClusterTLSKeyFile  string
	ClusterTLSCAFile   string
	MaxPayload         int32
	// StartupReadyTimeout is the maximum time to wait for the NATS server to be ready for connections.
	// Defaults to 10 seconds.
	StartupReadyTimeout time.Duration

	// NATS server logging flags (passed to SetLoggerV2)
	LogDebug    bool // Enable debug-level NATS server logging
	LogTrace    bool // Enable trace-level NATS server logging
	LogSysTrace bool // Enable system trace logging (internal NATS operations)

	// ConfigFile is the path to a NATS server configuration file.
	// When specified, the file is processed using server.ProcessConfigFile() during Start().
	// Programmatic options override settings from the config file.
	ConfigFile string

	// Tracking flags to distinguish between default values and explicitly set values.
	// These are used to properly handle config file + programmatic option merging.
	//
	// When using a config file, we need to know if Host/Port were explicitly set
	// via programmatic options (should override config file) or still at defaults
	// (should use config file values). Host/Port specifically need tracking because:
	// 1. They are synced back to m.config for client connection URL construction
	// 2. They have non-zero defaults that would otherwise always override config file
	//
	// MaxPayload is tracked for the second reason. Other fields (DontListen,
	// etc.) default to their zero value or are additive (JetStream,
	// Clustering), so they need no tracking.
	HostSet       bool // true if Host was explicitly set via WithHost option
	PortSet       bool // true if Port was explicitly set via WithPort option
	MaxPayloadSet bool // true if MaxPayload was explicitly set via WithMaxPayload option

	// AutoTLS holds the ACME certificate configuration for the client
	// listener. Nil means AutoTLS is disabled; the pointer itself is the
	// "explicitly set" marker, so no companion AutoTLSSet flag is needed.
	AutoTLS *types.AutoTLSConfig

	// ClientTLS enables TLS on the client listener with certificate files.
	// Nil means disabled. See applyClientTLS.
	ClientTLS *types.ClientTLSConfig

	// ClientName is the connection name reported to the server (nats.Name),
	// visible in /connz and server logs. Empty selects DefaultClientName.
	ClientName string

	// ClientOptions are extra nats.go options for the framework's client
	// connection, applied after the framework defaults so they can override
	// them (reconnect wait, ping interval, a custom error handler, ...).
	ClientOptions []natsgo.Option

	// External makes the manager a client of an external NATS server or
	// cluster: Start connects to it and starts no server. Nil means the
	// embedded server. See external.go.
	External *types.ExternalNATSConfig
}

// DefaultClientName is the connection name used when none is configured.
const DefaultClientName = "mono"

// DefaultNATSConfig returns a NATSConfig with sensible defaults.
func DefaultNATSConfig() *NATSConfig {
	return &NATSConfig{
		Host:                "127.0.0.1",
		Port:                4222,
		DontListen:          false,
		UseInProcessConn:    false,
		JetStreamEnabled:    false,
		JetStreamDomain:     "",
		StorageDir:          "./jetstream",
		ClusterEnabled:      false,
		ClusterName:         "",
		ClusterHost:         "",
		ClusterPort:         0,
		ClusterRoutes:       []string{},
		MaxPayload:          1024 * 1024,      // 1 MB default
		StartupReadyTimeout: 10 * time.Second, // 10 seconds default
		LogDebug:            false,            // Disabled by default
		LogTrace:            false,            // Disabled by default
		LogSysTrace:         false,            // Disabled by default
	}
}

// WithHost sets the NATS server host address.
func WithHost(host string) NATSOption {
	return func(cfg *NATSConfig) error {
		if host == "" {
			return fmt.Errorf("host cannot be empty")
		}
		cfg.Host = host
		cfg.HostSet = true
		return nil
	}
}

// WithPort sets the NATS server port.
func WithPort(port int) NATSOption {
	return func(cfg *NATSConfig) error {
		if port < 1024 || port > 65535 {
			return fmt.Errorf("port must be between 1024 and 65535")
		}
		cfg.Port = port
		cfg.PortSet = true
		return nil
	}
}

// WithDontListen prevents the server from listening on TCP.
// Useful for embedded servers that only need in-process connections.
// Note: When enabled, WithInProcessConn must also be used.
func WithDontListen() NATSOption {
	return func(cfg *NATSConfig) error {
		cfg.DontListen = true
		return nil
	}
}

// WithInProcessConn enables in-process client connections instead of TCP.
// This uses net.Pipe() for direct client-server communication without network overhead.
// Can be used independently or required when DontListen is enabled.
func WithInProcessConn() NATSOption {
	return func(cfg *NATSConfig) error {
		cfg.UseInProcessConn = true
		return nil
	}
}

// WithJetStream enables JetStream with the specified storage directory.
func WithJetStream(storageDir string) NATSOption {
	return func(cfg *NATSConfig) error {
		cfg.JetStreamEnabled = true
		if storageDir != "" {
			cfg.StorageDir = storageDir
		}
		return nil
	}
}

// WithJetStreamDomain sets the JetStream domain.
func WithJetStreamDomain(domain string) NATSOption {
	return func(cfg *NATSConfig) error {
		if domain == "" {
			return fmt.Errorf("JetStream domain cannot be empty")
		}
		cfg.JetStreamDomain = domain
		return nil
	}
}

// WithJetStreamSyncInterval sets how often JetStream data is synced to disk.
func WithJetStreamSyncInterval(d time.Duration) NATSOption {
	return func(cfg *NATSConfig) error {
		if d < types.MinJetStreamSyncInterval {
			return fmt.Errorf("JetStream sync interval must be at least %v, got %v", types.MinJetStreamSyncInterval, d)
		}
		cfg.SyncInterval, cfg.SyncAlways = d, false
		return nil
	}
}

// WithJetStreamSyncAlways syncs JetStream data to disk on every write.
func WithJetStreamSyncAlways() NATSOption {
	return func(cfg *NATSConfig) error {
		cfg.SyncInterval, cfg.SyncAlways = 0, true
		return nil
	}
}

// WithStateless runs the server without JetStream storage, whatever WithJetStream
// or the config file says: requests go to the other servers of its cluster.
func WithStateless() NATSOption {
	return func(cfg *NATSConfig) error {
		cfg.Stateless = true
		return nil
	}
}

// WithClustering enables clustering with the specified cluster name, host, port, and routes.
// For a seed node, routes can be empty/nil. For non-seed nodes, routes should point to seed nodes.
func WithClustering(clusterName, clusterHost string, clusterPort int, routes []string) NATSOption {
	return func(cfg *NATSConfig) error {
		if clusterName == "" {
			return fmt.Errorf("cluster name cannot be empty")
		}
		if clusterHost == "" {
			return fmt.Errorf("cluster host cannot be empty")
		}
		if clusterPort < 1024 || clusterPort > 65535 {
			return fmt.Errorf("cluster port must be between 1024 and 65535")
		}
		for i, route := range routes {
			if err := ValidateRouteURL(i, route); err != nil {
				return err
			}
		}
		cfg.ClusterEnabled = true
		cfg.ClusterName = clusterName
		cfg.ClusterHost = clusterHost
		cfg.ClusterPort = clusterPort
		// Defensive copy to prevent unintended slice sharing
		if len(routes) > 0 {
			cfg.ClusterRoutes = make([]string, len(routes))
			copy(cfg.ClusterRoutes, routes)
		}
		return nil
	}
}

// WithServerName sets the server_name of the embedded NATS server. It must not
// be empty or contain whitespace (nats-server itself rejects spaces; the
// framework also rejects tabs and newlines).
func WithServerName(name string) NATSOption {
	return func(cfg *NATSConfig) error {
		if err := ValidateServerName(name); err != nil {
			return err
		}
		cfg.ServerName = name
		return nil
	}
}

// ValidateServerName reports whether name is usable as a NATS server_name:
// not empty and without whitespace.
func ValidateServerName(name string) error {
	if name == "" {
		return fmt.Errorf("server name cannot be empty")
	}
	if strings.IndexFunc(name, unicode.IsSpace) >= 0 {
		return fmt.Errorf("server name %q must not contain whitespace", name)
	}
	return nil
}

// WithClusterAuth sets the credentials of the cluster routes. Neither may be
// empty.
func WithClusterAuth(username, password string) NATSOption {
	return func(cfg *NATSConfig) error {
		if username == "" || password == "" {
			return fmt.Errorf("cluster username and password cannot be empty")
		}
		cfg.ClusterUsername = username
		cfg.ClusterPassword = password
		return nil
	}
}

// WithSystemAccount adds a user of the system account ($SYS) with the given
// credentials. Neither may be empty.
func WithSystemAccount(username, password string) NATSOption {
	return func(cfg *NATSConfig) error {
		if username == "" || password == "" {
			return fmt.Errorf("system account username and password cannot be empty")
		}
		cfg.SystemAccountUsername = username
		cfg.SystemAccountPassword = password
		return nil
	}
}

// WithClusterTLS makes the cluster routes use mutual TLS with the given
// certificate, key and CA files. None may be empty.
func WithClusterTLS(certFile, keyFile, caFile string) NATSOption {
	return func(cfg *NATSConfig) error {
		if certFile == "" || keyFile == "" || caFile == "" {
			return fmt.Errorf("cluster TLS certificate, key and CA files cannot be empty")
		}
		cfg.ClusterTLSCertFile = certFile
		cfg.ClusterTLSKeyFile = keyFile
		cfg.ClusterTLSCAFile = caFile
		return nil
	}
}

// WithMaxPayload sets the maximum payload size in bytes.
func WithMaxPayload(bytes int32) NATSOption {
	return func(cfg *NATSConfig) error {
		const minPayload = 1024
		const maxPayload = 8388608
		if bytes < minPayload {
			return fmt.Errorf("max payload must be at least %d bytes (1 KB), got %d", minPayload, bytes)
		}
		if bytes > maxPayload {
			return fmt.Errorf("max payload must be at most %d bytes (8 MB), got %d", maxPayload, bytes)
		}
		cfg.MaxPayload = bytes
		cfg.MaxPayloadSet = true
		return nil
	}
}

// WithLogging configures NATS server logging through the framework logger.
// When any flag is enabled, NATS server logs are routed to the framework's logger.
//
// Parameters:
//   - debug: enables debug-level logging (verbose operational info)
//   - trace: enables trace-level logging (message tracing)
//   - sysTrace: enables system trace logging (internal NATS operations)
func WithLogging(debug, trace, sysTrace bool) NATSOption {
	return func(cfg *NATSConfig) error {
		cfg.LogDebug = debug
		cfg.LogTrace = trace
		cfg.LogSysTrace = sysTrace
		return nil
	}
}

// WithStartupReadyTimeout sets the maximum time to wait for the NATS server to be ready for connections.
// The timeout must be between 3 seconds and 60 seconds.
func WithStartupReadyTimeout(timeout time.Duration) NATSOption {
	return func(cfg *NATSConfig) error {
		if timeout < 3*time.Second || timeout > 60*time.Second {
			return fmt.Errorf("ready timeout must be between 3s and 60s, got %s", timeout)
		}
		cfg.StartupReadyTimeout = timeout
		return nil
	}
}

// WithConfigFile sets the path to a NATS server configuration file.
// The file is processed using server.ProcessConfigFile() during Start().
//
// Override behavior:
//   - Host/Port: Programmatic options (WithHost/WithPort) override config file values.
//     If not explicitly set, config file values are used for client connection.
//   - MaxPayload: WithMaxPayload overrides the config file value; otherwise the
//     file's value is kept.
//   - A file that sets no host makes the server listen on all interfaces
//     (nats-server's default) unless WithHost is used; this is logged at Warn.
//   - DontListen: Only applied if explicitly enabled (default is false).
//   - JetStream/Clustering: Programmatic options override or merge with config file settings.
//
// The path cannot be empty. File existence and validity are checked during Start().
func WithConfigFile(path string) NATSOption {
	return func(cfg *NATSConfig) error {
		if path == "" {
			return fmt.Errorf("config file path cannot be empty")
		}
		cfg.ConfigFile = path
		return nil
	}
}

// WithClientName sets the name the framework's client connection reports to the
// server, so /connz and server logs can tell which application it belongs to.
func WithClientName(name string) NATSOption {
	return func(cfg *NATSConfig) error {
		if name == "" {
			return fmt.Errorf("client name cannot be empty")
		}
		cfg.ClientName = name
		return nil
	}
}

// WithClientOptions appends nats.go options for the framework's client
// connection. They are applied after the framework defaults (connection name,
// error and connection event handlers, drain timeout), so they can add to or
// override them.
func WithClientOptions(opts ...natsgo.Option) NATSOption {
	return func(cfg *NATSConfig) error {
		for i, opt := range opts {
			if opt == nil {
				return fmt.Errorf("client option %d cannot be nil", i)
			}
		}
		cfg.ClientOptions = append(cfg.ClientOptions, opts...)
		return nil
	}
}

// WithClientTLS enables TLS on the client listener with the certificate and
// key files of clientTLS, requiring client certificates when its
// ClientCAFile is set. The configuration is validated and copied.
func WithClientTLS(clientTLS *types.ClientTLSConfig) NATSOption {
	return func(cfg *NATSConfig) error {
		if err := clientTLS.Validate(); err != nil {
			return err
		}
		cfg.ClientTLS = clientTLS.Clone()
		return nil
	}
}

// WithAutoTLS enables automatic ACME (Let's Encrypt) certificate management for
// the NATS client listener.
//
// The configuration is validated immediately and stored as a deep copy, so
// later mutation of the caller's Domains slice cannot affect the framework.
func WithAutoTLS(autoTLS *types.AutoTLSConfig) NATSOption {
	return func(cfg *NATSConfig) error {
		if autoTLS == nil {
			return fmt.Errorf("AutoTLS config cannot be nil")
		}
		if err := autoTLS.Validate(); err != nil {
			return fmt.Errorf("invalid AutoTLS configuration: %w", err)
		}
		cfg.AutoTLS = autoTLS.Clone()
		return nil
	}
}

// WithExternalServer makes the manager a client of the external NATS server
// or cluster of ext instead of starting an embedded server. The
// configuration is validated and copied. Options of the embedded server
// cannot be combined with it (NewNATSManager fails).
func WithExternalServer(ext *types.ExternalNATSConfig) NATSOption {
	return func(cfg *NATSConfig) error {
		if err := ext.Validate(); err != nil {
			return err
		}
		cfg.External = ext.Clone()
		return nil
	}
}

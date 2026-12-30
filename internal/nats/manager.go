// Package nats provides NATS server management including embedded server startup,
// client connections, and JetStream configuration.
package nats

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// NATSManager manages the embedded NATS server, or the connection to an
// external one in client-only mode (WithExternalServer).
//
// See docs/spec/monolith-framework/design.md NATS Server Manager Module section.
type NATSManager interface {
	// Start starts the embedded NATS server
	Start(ctx context.Context) error

	// Stop gracefully stops the NATS server
	Stop(ctx context.Context) error

	// Connection returns a client connection to the embedded server
	Connection() (*nats.Conn, error)

	// JetStream returns a JetStream client if enabled
	JetStream() (jetstream.JetStream, error)

	// ServerInfo returns information about the running server
	ServerInfo() ServerInfo

	// JetStreamHealth reports the JetStream state of the embedded server, or
	// of the account on the external server in client-only mode (a request
	// bounded by ctx); nil when the server is not running or JetStream is
	// not enabled.
	JetStreamHealth(ctx context.Context) *types.JetStreamHealth

	// StopConsumerProtection stops the consumer protection the manager runs
	// after the server starts (see package jsprotect) and waits for it to
	// end. The application calls it when Start begins: from then on the
	// lifecycle protects and converts the consumers itself. Safe to call more
	// than once.
	StopConsumerProtection()

	// SettleRoutes waits until the embedded server has a route to every
	// configured server and no more routes are being set up, for at most a few
	// seconds, and reports whether that happened. See routes.go.
	SettleRoutes(ctx context.Context) bool
}

// ServerInfo contains information about the running NATS server.
type ServerInfo struct {
	Host             string
	Port             int
	ClientURL        string
	ClusterURL       string
	JetStreamEnabled bool
}

// natsManager implements NATSManager interface.
type natsManager struct {
	config *NATSConfig
	server *server.Server
	conn   *nats.Conn
	js     jetstream.JetStream
	mu     sync.RWMutex
	logger types.Logger

	// autoTLS is non-nil only while the server is running with AutoTLS
	// enabled; it owns the ACME challenge listener.
	autoTLS *autoTLS

	// protectStop stops the background consumer protection (see protect.go)
	// and protectDone is closed when it has ended; nil without JetStream.
	protectStop chan struct{}
	protectDone chan struct{}

	// routeCount is the number of different servers in the configured routes.
	routeCount int

	// routeCheckStop ends WarnSharedRouteNames; nil without routes.
	routeCheckStop context.CancelFunc

	// external is true while the manager is connected to an external
	// server (client-only mode); server is nil then.
	external bool
}

// NewNATSManager creates a new NATS manager with the given options.
func NewNATSManager(logger types.Logger, opts ...NATSOption) (NATSManager, error) {
	config := DefaultNATSConfig()
	for _, opt := range opts {
		if err := opt(config); err != nil {
			return nil, fmt.Errorf("failed to apply NATS option: %w", err)
		}
	}

	if config.External != nil {
		if err := validateExternalConfig(config); err != nil {
			return nil, err
		}
		return &natsManager{config: config, logger: logger}, nil
	}

	// Validate configuration constraints
	if config.DontListen && !config.UseInProcessConn {
		return nil, fmt.Errorf("invalid configuration: when DontListen is enabled, UseInProcessConn must also be enabled")
	}
	if config.AutoTLS != nil && config.DontListen {
		return nil, fmt.Errorf("invalid configuration: AutoTLS cannot be combined with DontListen: there is no TCP listener for the certificate to protect")
	}
	// buildNATSOptions turns UseInProcessConn on whenever AutoTLS is set, so
	// the public API cannot reach this. It guards a direct caller of this
	// package: without it, the TCP branch of Start would dial plaintext
	// nats:// against a listener that now requires TLS, and the only symptom
	// would be an opaque connection failure.
	if config.AutoTLS != nil && !config.UseInProcessConn {
		return nil, fmt.Errorf("invalid configuration: AutoTLS requires UseInProcessConn: " +
			"the framework's own client cannot satisfy hostname verification over a loopback TCP dial")
	}
	if config.ClientTLS != nil {
		switch {
		case config.AutoTLS != nil:
			return nil, fmt.Errorf("invalid configuration: client TLS (WithNATSClientTLS) cannot be combined with AutoTLS: " +
				"both configure the client listener's certificate")
		case config.DontListen:
			return nil, fmt.Errorf("invalid configuration: client TLS cannot be combined with DontListen: " +
				"there is no TCP listener for the certificate to protect")
		case !config.UseInProcessConn:
			// As for AutoTLS, buildNATSOptions turns UseInProcessConn on: the
			// framework's own client would need a certificate for the
			// loopback address and, with client certificates required, one
			// of its own.
			return nil, fmt.Errorf("invalid configuration: client TLS requires UseInProcessConn: " +
				"the framework's own client does not dial the TLS listener")
		}
	}

	return &natsManager{
		config: config,
		logger: logger,
	}, nil
}

// Start starts the embedded NATS server.
func (m *natsManager) Start(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.server != nil || m.external {
		return fmt.Errorf("NATS server already started")
	}
	if m.config.External != nil {
		return m.startExternal(ctx)
	}

	// Set to true only on the successful path at the end of Start. The
	// AutoTLS cleanup below keys off it so that no future early return can
	// forget to release the challenge listener.
	startupOK := false

	// Create NATS server options - either from config file or defaults
	var opts *server.Options
	if m.config.ConfigFile != "" {
		var err error
		opts, err = server.ProcessConfigFile(m.config.ConfigFile)
		if err != nil {
			return fmt.Errorf("failed to process NATS config file %q: %w", m.config.ConfigFile, RedactConfigError(err))
		}
		m.logger.Info("NATS config file loaded", "path", m.config.ConfigFile)

		// A tls{} block in the config file and AutoTLS both want to own
		// opts.TLSConfig. Checking the parsed result rather than rejecting
		// every config file keeps unrelated settings (max_payload, limits)
		// compatible with AutoTLS.
		if m.config.AutoTLS != nil && opts.TLSConfig != nil {
			return fmt.Errorf("NATS config file %q defines a tls{} block, which conflicts with AutoTLS; remove one of the two", m.config.ConfigFile)
		}
		// AutoTLS makes TLS mandatory for every TCP client; allow_non_tls
		// would let a client connect and publish in plaintext beside it.
		if m.config.AutoTLS != nil && opts.AllowNonTLS {
			return fmt.Errorf("NATS config file %q sets allow_non_tls, which cannot be combined with AutoTLS: "+
				"it lets plaintext clients in beside the TLS ones", m.config.ConfigFile)
		}

		// Sync framework config from the config file values (for fields not programmatically set)
		// This ensures client connection uses correct host/port from config file
		// Only sync if the value was NOT explicitly set via programmatic options
		if !m.config.HostSet && opts.Host != "" {
			m.config.Host = opts.Host
		}
		if !m.config.PortSet && opts.Port != 0 {
			m.config.Port = opts.Port
		}

		// JetStream enabled by a jetstream{} block is treated as if it was
		// enabled by WithJetStream: the client, the log, the consumer
		// protection pass, JetStream() and ServerInfo all follow it. The
		// file's store_dir and domain are kept unless they were given
		// programmatically (WithJetStream with a directory enables JetStream
		// itself and overrides store_dir below).
		if opts.JetStream && !m.config.JetStreamEnabled {
			m.config.JetStreamEnabled = true
			m.config.StorageDir = opts.StoreDir
		}
		if m.config.JetStreamDomain == "" {
			m.config.JetStreamDomain = opts.JetStreamDomain
		}
	} else {
		opts = &server.Options{}
	}

	// A config file without a host, and no WithHost: nats-server's default
	// applies, which is every interface, not the framework's loopback
	// default. It is reported at Warn once the server has started.
	fileLeavesHostOpen := m.config.ConfigFile != "" && !m.config.HostSet && opts.Host == "" && !m.config.DontListen

	// Apply host/port configuration
	// When using config file: only apply if explicitly set (programmatic override)
	// When not using config file: always apply from m.config (includes defaults)
	if m.config.ConfigFile != "" {
		// Config file mode: only override if explicitly set
		if m.config.HostSet {
			opts.Host = m.config.Host
		}
		if m.config.PortSet {
			opts.Port = m.config.Port
		}
	} else {
		// No config file: always apply m.config values (defaults or programmatic)
		if m.config.Host != "" {
			opts.Host = m.config.Host
		}
		if m.config.Port > 0 {
			opts.Port = m.config.Port
		}
	}
	// DontListen is only applied if explicitly enabled (default is false)
	if m.config.DontListen {
		opts.DontListen = true
	}
	// MaxPayload: with a config file, only apply it when it was given by
	// WithMaxPayload, so that the default does not override the file. A value
	// that differs from the default (1MB) counts as given too, for a
	// configuration that was not built by the options.
	defaultMaxPayload := int32(1024 * 1024)
	if m.config.ConfigFile != "" {
		if m.config.MaxPayload > 0 && (m.config.MaxPayloadSet || m.config.MaxPayload != defaultMaxPayload) {
			opts.MaxPayload = m.config.MaxPayload
		}
	} else {
		if m.config.MaxPayload > 0 {
			opts.MaxPayload = m.config.MaxPayload
		}
	}

	// Always set NoSigs for embedded server to prevent signal handling conflicts
	opts.NoSigs = true

	// Configure AutoTLS (ACME) if enabled. The challenge listener is started
	// below, before the NATS server is created, because calling
	// autocert.Manager.HTTPHandler is what enables the http-01 challenge type
	// in the first place.
	if m.config.AutoTLS != nil {
		at, err := newAutoTLS(m.config.AutoTLS, m.logger)
		if err != nil {
			return err
		}
		m.autoTLS = at
		opts.TLSConfig = at.tlsConfig()
		opts.TLSTimeout = autoTLSHandshakeTimeout
	}

	// A stateless server stores nothing, also when the file has a jetstream{}
	// block.
	if m.config.Stateless {
		opts.JetStream, m.config.JetStreamEnabled = false, false
	}

	// Configure JetStream if enabled
	if m.config.JetStreamEnabled {
		opts.JetStream = true
		opts.StoreDir = m.config.StorageDir
		if m.config.JetStreamDomain != "" {
			opts.JetStreamDomain = m.config.JetStreamDomain
		}
		// The option replaces what the file says, "always" included.
		if m.config.SyncAlways {
			opts.SyncAlways = true
		} else if m.config.SyncInterval != 0 {
			opts.SyncAlways = false
			opts.SyncInterval = m.config.SyncInterval
		}
	} else if m.config.SyncAlways || m.config.SyncInterval != 0 {
		return fmt.Errorf("%w: a JetStream sync setting (WithJetStreamSyncInterval, WithJetStreamSyncAlways) requires JetStream: "+
			"enable it with WithJetStreamStorageDir or a jetstream{} block of the NATS config file", monoerrors.ErrInvalidConfiguration)
	}

	// Configure clustering if enabled. The programmatic values are merged
	// into a cluster{} block from the config file instead of replacing it, so
	// settings only the file can express (TLS, pool size, permissions) stay.
	if m.config.ClusterEnabled {
		opts.Cluster.Name = m.config.ClusterName
		opts.Cluster.Host = m.config.ClusterHost
		opts.Cluster.Port = m.config.ClusterPort
		// Parse cluster routes as URLs. Errors name the route by index and
		// never quote it: a route URL may carry credentials.
		for i, route := range m.config.ClusterRoutes {
			if err := ValidateRouteURL(i, route); err != nil {
				return err
			}
			u, err := url.Parse(route)
			if err != nil {
				return fmt.Errorf("invalid cluster route at index %d: not a valid URL", i)
			}
			opts.Routes = append(opts.Routes, u)
		}
	}

	if m.config.ServerName != "" {
		// A JetStream server's RAFT identity is derived from its name: a
		// different name makes it a new peer, and the cluster removes the
		// local replicas assigned to the old one. Refuse to rename silently.
		if opts.ServerName != "" && opts.ServerName != m.config.ServerName {
			return fmt.Errorf("server name %q (WithNATSServerName) differs from server_name %q in the NATS config file; "+
				"renaming a JetStream server discards its local replicas: use one of them", m.config.ServerName, opts.ServerName)
		}
		opts.ServerName = m.config.ServerName
	}
	if err := applyClusterAuth(opts, m.config.ClusterUsername, m.config.ClusterPassword); err != nil {
		return err
	}
	if err := applyClusterTLS(opts, m.config.ClusterTLSCertFile, m.config.ClusterTLSKeyFile, m.config.ClusterTLSCAFile, m.logger); err != nil {
		return err
	}
	// The client CA is checked against the route CA certificates. With
	// WithNATSClusterTLS their file is known; a config file's
	// cluster { tls {} } block leaves only a pool, which cannot be listed,
	// so the file is read from the config again.
	routeCAFile := m.config.ClusterTLSCAFile
	if routeCAFile == "" && m.config.ConfigFile != "" && m.config.ClientTLS != nil && m.config.ClientTLS.ClientCAFile != "" {
		var err error
		if routeCAFile, err = ClusterCAFileOfConfig(m.config.ConfigFile); err != nil {
			return err
		}
	}
	if err := applyClientTLS(opts, m.config.ClientTLS, routeCAFile, m.logger); err != nil {
		return err
	}
	if m.config.SystemAccountUsername != "" || m.config.SystemAccountPassword != "" {
		authBlock := false
		if m.config.ConfigFile != "" {
			var err error
			if authBlock, err = configHasAuthorizationBlock(m.config.ConfigFile); err != nil {
				return err
			}
		}
		if err := applySystemAccount(opts, m.config.SystemAccountUsername, m.config.SystemAccountPassword, authBlock); err != nil {
			return err
		}
	}
	if err := validateClusteredJetStream(opts); err != nil {
		return err
	}
	if m.config.Stateless && (opts.Cluster.Port == 0 || len(opts.Routes) == 0) {
		return fmt.Errorf("%w: a stateless server needs a cluster with a route to the servers that store the data", monoerrors.ErrInvalidConfiguration)
	}

	// Bring the ACME challenge listener up before anything can trigger
	// issuance, and make sure it is released again on every failure path
	// below - otherwise a failed start would leak the challenge port.
	if m.autoTLS != nil {
		if err := m.autoTLS.start(); err != nil {
			m.autoTLS = nil
			return err
		}
		defer func() {
			if !startupOK {
				m.autoTLS.stop(context.Background())
				m.autoTLS = nil
			}
		}()
	}

	// The server is not told about the config file, so it refuses a reload.
	// A reload (`nats server config reload`, a system account request)
	// parses the file again and applies it alone: everything the options
	// added to it (JetStream, client TLS and AutoTLS, route auth and route
	// TLS, the system account user) was switched off, without a word in the
	// framework's log. See DetachConfigFile.
	DetachConfigFile(opts)

	// Create and start the server
	ns, err := server.NewServer(opts)
	if err != nil {
		return fmt.Errorf("failed to create NATS server: %w", err)
	}

	// The server reports why it cannot start (a port in use, a store it
	// cannot open) through its logger only, as a fatal message, and then
	// simply never becomes ready. A logger is therefore always installed:
	// it keeps the fatal message for the error below and logs it. The
	// server's other lines are forwarded only when a logging flag is on.
	// SetLoggerV2 must be called before Start()
	var forward server.Logger
	if m.config.LogDebug || m.config.LogTrace || m.config.LogSysTrace {
		forward = NewNATSLoggerAdapter(m.logger)
		m.logger.Debug("NATS server logging enabled",
			"debug", m.config.LogDebug,
			"trace", m.config.LogTrace,
			"sysTrace", m.config.LogSysTrace)
	}
	fatal := NewFatalCapture(m.logger, forward)
	ns.SetLoggerV2(fatal, m.config.LogDebug, m.config.LogTrace, m.config.LogSysTrace)

	m.server = ns
	m.routeCount = distinctHosts(opts.Routes)

	// Start the server in a goroutine
	started := make(chan struct{})
	go func() {
		ns.Start()
		close(started)
	}()

	// Wait for the server to be ready, or to say that it will not be.
	if err := AwaitServerReady(ns, fatal, started, m.config.StartupReadyTimeout); err != nil {
		ns.Shutdown()
		m.server = nil
		return err
	}

	// The address the server is listening on, not the configured one: with
	// a config file they can differ (see fileLeavesHostOpen).
	listenHost, listenPort := ListenAddress(ns.Addr(), m.config.Host, m.config.Port)
	logAttrs := []any{
		"server_name", ns.Name(),
		"host", listenHost,
		"port", listenPort,
		"jetstream", m.config.JetStreamEnabled,
	}
	if m.config.ClusterEnabled {
		logAttrs = append(logAttrs,
			"cluster_name", m.config.ClusterName,
			"cluster_host", m.config.ClusterHost,
			"cluster_port", m.config.ClusterPort,
			"cluster_routes", redactURLs(m.config.ClusterRoutes),
		)
	}
	if opts.Cluster.TLSConfig != nil {
		logAttrs = append(logAttrs, "cluster_tls", true)
	}
	if m.config.ClientTLS != nil {
		logAttrs = append(logAttrs, "client_tls", true)
	}
	m.logger.Info("NATS server started", logAttrs...)
	// Without pooling a route is one connection, which cannot be split.
	if len(opts.Routes) > 0 && opts.Cluster.PoolSize >= 0 {
		checkCtx, cancel := context.WithCancel(context.Background())
		m.routeCheckStop = cancel
		go WarnSharedRouteNames(checkCtx, slices.Clone(opts.Routes), ownAddresses(), net.DefaultResolver.LookupHost, m.logger.Warn)
	}
	if fileLeavesHostOpen {
		m.logger.Warn("NATS client listener accepts connections on all interfaces: the config file sets no host and WithNATSHost was not used, "+
			"so nats-server's default applies instead of the framework's loopback default. "+
			"Set host (or listen) in the config file, or use WithNATSHost, to say which interface is meant",
			"config_file", m.config.ConfigFile, "host", listenHost, "port", listenPort)
	}

	// Obtain certificates before reporting readiness so that a misconfigured
	// domain or an unreachable challenge port fails startup instead of
	// surfacing as a handshake error on the first real client connection.
	// The server is already listening at this point, so a certificate
	// obtained here is immediately usable.
	if m.autoTLS != nil {
		if err := m.autoTLS.prewarm(ctx); err != nil {
			m.stopRouteCheck()
			ns.Shutdown()
			m.server = nil
			return err
		}
	}

	// Create client connection
	var conn *nats.Conn
	clientOpts := m.clientOptions()
	if m.config.UseInProcessConn {
		// Use in-process connection via net.Pipe
		conn, err = nats.Connect("", append([]nats.Option{nats.InProcessServer(inProcessProvider{ns})}, clientOpts...)...)
		if err != nil {
			m.stopRouteCheck()
			ns.Shutdown()
			m.server = nil
			return fmt.Errorf("failed to create in-process connection to NATS server: %w", err)
		}
		if m.config.AutoTLS != nil {
			m.logger.Info("AutoTLS enabled: framework NATS client uses the in-process connection " +
				"(a loopback TCP dial could not satisfy hostname verification against the certificate)")
		}
		if m.config.ClientTLS != nil {
			m.logger.Info("Client TLS enabled: framework NATS client uses the in-process connection " +
				"(it does not dial the TLS listener)")
		}
		m.logger.Info("NATS client connected via in-process connection")
	} else {
		// Use TCP connection
		// JoinHostPort puts an IPv6 host in brackets.
		clientURL := "nats://" + net.JoinHostPort(m.config.Host, strconv.Itoa(m.config.Port))
		conn, err = nats.Connect(clientURL, clientOpts...)
		if err != nil {
			m.stopRouteCheck()
			ns.Shutdown()
			m.server = nil
			return fmt.Errorf("failed to connect to NATS server: %w", err)
		}
		m.logger.Info("NATS client connected via TCP", "url", clientURL)
	}

	m.conn = conn

	// Create JetStream client if enabled
	if m.config.JetStreamEnabled {
		js, err := jetstream.New(conn)
		if err != nil {
			conn.Close()
			m.stopRouteCheck()
			ns.Shutdown()
			m.server = nil
			m.conn = nil
			return fmt.Errorf("failed to create JetStream client: %w", err)
		}
		m.js = js
		m.logger.Info("JetStream enabled", append([]any{"storage_dir", m.config.StorageDir}, syncFields(ns)...)...)

		// Before any application code runs: the server has just recovered
		// its consumers, and since v2.14.10 a non-durable one is deleted
		// about 5s later unless it is pulled (see protect.go).
		m.startConsumerProtection(js)
	}

	// The client of a stateless server's JetStream talks to the other servers
	// of the cluster. They look after their consumers themselves.
	if m.config.Stateless {
		js, err := jetstream.New(conn)
		if err != nil {
			conn.Close()
			m.stopRouteCheck()
			ns.Shutdown()
			m.server = nil
			m.conn = nil
			return fmt.Errorf("failed to create JetStream client: %w", err)
		}
		m.js = js
	}

	startupOK = true
	return nil
}

// stopRouteCheck ends WarnSharedRouteNames of a start that failed. The caller
// holds m.mu.
func (m *natsManager) stopRouteCheck() {
	if m.routeCheckStop != nil {
		m.routeCheckStop()
		m.routeCheckStop = nil
	}
}

// Stop gracefully stops the NATS server.
func (m *natsManager) Stop(ctx context.Context) error {
	m.mu.Lock()
	if m.external {
		return m.stopExternal(ctx)
	}
	if m.server == nil {
		m.mu.Unlock()
		return fmt.Errorf("NATS server not started")
	}
	m.logger.Info("Stopping NATS server")
	conn, stopRouteCheck := m.conn, m.routeCheckStop
	m.conn, m.routeCheckStop = nil, nil
	m.mu.Unlock()

	m.StopConsumerProtection()
	if stopRouteCheck != nil {
		stopRouteCheck()
	}

	// Drain the client connection before stopping the server: closing it
	// outright can drop a message the server has already routed back to this
	// process, such as the reply to a request that finished during the
	// lifecycle drain, whose requester is waiting on an inbox subscription on
	// this very connection. Done without holding the lock, so health checks
	// and ServerInfo callers are not blocked for the duration.
	if conn != nil {
		m.drainConnection(ctx, conn)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.server == nil {
		return nil // a concurrent Stop finished first
	}

	// Clear JetStream client
	m.js = nil

	// Stop the ACME challenge listener before the NATS server so a renewal in
	// flight cannot race a half-shut-down server.
	if m.autoTLS != nil {
		m.autoTLS.stop(ctx)
		m.autoTLS = nil
	}

	// Shutdown the server with panic recovery
	// The embedded NATS server may panic during shutdown if certain subsystems
	// (like eventing) were not fully initialized
	var shutdownErr error
	serverRef := m.server // Capture server reference before any operations
	func() {
		defer func() {
			if r := recover(); r != nil {
				stack := debug.Stack()
				m.logger.Warn("NATS server panic during shutdown (recovered)",
					"panic", r,
					"stack", string(stack))
				shutdownErr = fmt.Errorf("NATS server shutdown panic: %v", r)
				// Attempt WaitForShutdown even after panic, as server may still be running
				if serverRef != nil {
					serverRef.WaitForShutdown()
				}
			}
		}()
		serverRef.Shutdown()
		serverRef.WaitForShutdown()
	}()

	m.server = nil

	if shutdownErr != nil {
		// Return nil to allow graceful shutdown to continue.
		// This prevents a NATS shutdown panic from blocking the entire
		// application shutdown sequence. The server handle is cleared
		// and resources are released as much as possible.
		m.logger.Warn("NATS server stopped with error", "error", shutdownErr)
		return nil
	}

	m.logger.Info("NATS server stopped successfully")
	return nil
}

// clientOptions returns the nats.go options for the framework's client
// connection: the framework defaults first (connection name, async error
// handler that routes slow-consumer and other client errors to the framework
// logger, connection event handlers, drain timeout), then extra (the
// connection settings of client-only mode), then the options the application
// supplied through WithClientOptions, so those can override.
// nats.go runs all these handlers on one asynchronous callback goroutine, so
// a slow logger delays every later callback.
func (m *natsManager) clientOptions(extra ...nats.Option) []nats.Option {
	name := m.config.ClientName
	if name == "" {
		name = DefaultClientName
	}
	opts := []nats.Option{
		nats.Name(name),
		nats.ErrorHandler(m.handleClientError),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			if err != nil {
				m.logger.Warn("NATS client disconnected", "error", err)
				return
			}
			m.logger.Info("NATS client disconnected")
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			m.logger.Info("NATS client reconnected", "url", nc.ConnectedUrl())
		}),
		nats.ClosedHandler(func(nc *nats.Conn) {
			// LastError keeps the last async error (a slow consumer, for
			// example) until a reconnect clears it, so it does not mean the
			// close itself failed; only report other errors.
			if err := nc.LastError(); err != nil && !errors.Is(err, nats.ErrSlowConsumer) {
				m.logger.Warn("NATS client connection closed", "error", err)
				return
			}
			m.logger.Info("NATS client connection closed")
		}),
		nats.DrainTimeout(connDrainTimeout),
	}
	opts = append(opts, extra...)
	return append(opts, m.config.ClientOptions...)
}

// handleClientError is the async error callback of the framework's client
// connection. Without it nats.go prints client errors unstructured to stderr.
// A slow consumer (the subscription's pending buffer was full and messages
// were dropped) is logged at Error with the subject, queue group, the module
// and service derived from a service subject, and the pending and dropped
// counts; nats.go reports it once per episode, with Dropped() carrying the
// total.
func (m *natsManager) handleClientError(_ *nats.Conn, sub *nats.Subscription, err error) {
	fields := []any{"error", err}
	if sub != nil {
		fields = append(fields, "subject", sub.Subject, "queue_group", sub.Queue)
		if module, service, ok := parseServiceSubject(sub.Subject); ok {
			fields = append(fields, "module", module, "service", service)
		}
		if pendingMsgs, pendingBytes, perr := sub.Pending(); perr == nil {
			fields = append(fields, "pending_msgs", pendingMsgs, "pending_bytes", pendingBytes)
		}
		if dropped, derr := sub.Dropped(); derr == nil {
			fields = append(fields, "dropped", dropped)
		}
	}
	if errors.Is(err, nats.ErrSlowConsumer) {
		m.logger.Error("NATS slow consumer: subscription pending buffer full, messages dropped", fields...)
		return
	}
	m.logger.Error("NATS client error", fields...)
}

// parseServiceSubject extracts module and service names from a
// services.<module>.<service> subject.
func parseServiceSubject(subject string) (module, service string, ok bool) {
	parts := strings.Split(subject, ".")
	if len(parts) == 3 && parts[0] == "services" {
		return parts[1], parts[2], true
	}
	return "", "", false
}

// connDrainTimeout bounds how long Stop waits for the client connection to
// drain before closing it anyway. The framework's own subscriptions were
// drained by the lifecycle manager already; what remains are module-owned
// subscriptions and the request/reply inbox, which drain in milliseconds.
const connDrainTimeout = 5 * time.Second

// drainConnection asks the client to drain and waits for it to close:
// subscriptions stop taking new messages, the messages already delivered to
// them are processed, pending publishes are flushed, and the connection is
// closed. The wait is bounded by ctx and connDrainTimeout; on timeout or
// error the connection is closed outright.
func (m *natsManager) drainConnection(ctx context.Context, conn *nats.Conn) {
	if conn.IsClosed() {
		return
	}
	if err := conn.Drain(); err != nil {
		m.logger.Warn("Failed to drain NATS connection, closing it", "error", err)
		conn.Close()
		return
	}

	deadline := time.NewTimer(connDrainTimeout)
	defer deadline.Stop()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for !conn.IsClosed() {
		select {
		case <-ticker.C:
		case <-deadline.C:
			m.logger.Warn("NATS connection did not finish draining in time, closing it", "timeout", connDrainTimeout)
			conn.Close()
			return
		case <-ctx.Done():
			m.logger.Warn("NATS connection drain interrupted, closing it", "error", ctx.Err())
			conn.Close()
			return
		}
	}
	m.logger.Debug("NATS connection drained")
}

// Connection returns a client connection to the embedded server.
func (m *natsManager) Connection() (*nats.Conn, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if m.conn == nil {
		return nil, fmt.Errorf("NATS connection not available")
	}

	return m.conn, nil
}

// JetStream returns a JetStream client if enabled.
func (m *natsManager) JetStream() (jetstream.JetStream, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	// In client-only mode the external server decides whether JetStream is
	// available; the client is always there.
	if !m.config.JetStreamEnabled && !m.config.Stateless && m.config.External == nil {
		return nil, fmt.Errorf("JetStream not enabled")
	}

	if m.js == nil {
		return nil, fmt.Errorf("JetStream client not available")
	}

	return m.js, nil
}

// ServerInfo returns information about the running server.
func (m *natsManager) ServerInfo() ServerInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if m.config.External != nil {
		// No local server: the server the client is connected to, without
		// credentials.
		info := ServerInfo{}
		if m.conn != nil {
			info.ClientURL = m.conn.ConnectedUrlRedacted()
			if u, err := url.Parse(info.ClientURL); err == nil {
				info.Host = u.Hostname()
				if port, err := strconv.Atoi(u.Port()); err == nil {
					info.Port = port
				}
			}
		}
		return info
	}

	// With AutoTLS the certificate is valid for a domain name, not for the
	// bind address, so an external client dialling the bind IP would fail
	// hostname verification. Report the name clients should actually use.
	scheme, clientHost := "nats", m.config.Host
	if m.config.AutoTLS != nil && len(m.config.AutoTLS.Domains) > 0 {
		scheme, clientHost = "tls", m.config.AutoTLS.Domains[0]
	}
	if m.config.ClientTLS != nil {
		scheme = "tls"
	}

	info := ServerInfo{
		Host:             m.config.Host,
		Port:             m.config.Port,
		ClientURL:        scheme + "://" + net.JoinHostPort(clientHost, strconv.Itoa(m.config.Port)),
		JetStreamEnabled: m.config.JetStreamEnabled,
	}

	if m.config.ClusterEnabled {
		info.ClusterURL = "nats://" + net.JoinHostPort(m.config.ClusterHost, strconv.Itoa(m.config.ClusterPort))
	}

	return info
}

// JetStreamHealth reports the JetStream state of the embedded server, read
// locally (server.Jsz without accounts), so it is cheap enough for a probe. A
// stateless server asks the cluster instead, with a request bounded by ctx.
// It returns nil when the server is not running or JetStream is not enabled.
func (m *natsManager) JetStreamHealth(ctx context.Context) *types.JetStreamHealth {
	m.mu.RLock()
	ns := m.server
	external, js := m.external, m.js
	stateless := ns != nil && m.config.Stateless
	m.mu.RUnlock()
	if external {
		if js == nil {
			return nil
		}
		return externalJetStreamHealth(ctx, js)
	}
	if stateless && js != nil {
		// The servers of the cluster that store the data answer.
		h := externalJetStreamHealth(ctx, js)
		if h == nil {
			h = &types.JetStreamHealth{Message: "no server of the cluster answers for JetStream"}
		}
		h.Clustered = true
		return h
	}
	if ns == nil || !ns.JetStreamEnabled() {
		return nil
	}
	info, err := ns.Jsz(&server.JSzOptions{})
	if err != nil {
		return &types.JetStreamHealth{Message: fmt.Sprintf("JetStream status unavailable: %v", err)}
	}
	return jetStreamHealthFromJsz(info)
}

// jetStreamHealthFromJsz derives the health report from a Jsz result.
func jetStreamHealthFromJsz(info *server.JSInfo) *types.JetStreamHealth {
	h := &types.JetStreamHealth{}
	switch {
	case info.Disabled:
		h.Message = "JetStream is disabled"
	case info.Meta == nil:
		h.Available = true
	default:
		h.Clustered = true
		h.MetaLeader = info.Meta.Leader
		h.ClusterSize = info.Meta.Size
		h.Available = info.Meta.Leader != ""
		if !h.Available {
			h.Message = "JetStream cluster has no meta leader (no quorum)"
		}
	}
	return h
}

// ListenAddress returns the host and port of the client listener addr, as the
// server reports it once it is ready. It returns fallbackHost and fallbackPort
// when addr is not a TCP address: a server that does not listen (DontListen)
// has none.
func ListenAddress(addr net.Addr, fallbackHost string, fallbackPort int) (string, int) {
	tcp, ok := addr.(*net.TCPAddr)
	if !ok || tcp == nil {
		return fallbackHost, fallbackPort
	}
	return tcp.IP.String(), tcp.Port
}

// startedReadyGrace is how long a server whose Start has returned with a
// fatal message is still given to become ready.
const startedReadyGrace = time.Second

// AwaitServerReady waits until ns accepts connections, for at most timeout.
// started is closed when the server's Start has returned.
//
// A server that cannot start says so only as a fatal message, and its Start
// then returns without it ever becoming ready: a port in use, a store it
// cannot open, a pid file it cannot write. In that case (Start has returned,
// a fatal message was reported, and the server is not ready
// startedReadyGrace later) the message is returned, without waiting for the
// rest of the timeout. A fatal message alone does not end the wait: not all
// of them stop the server (a profiling port in use does not), and Start goes
// on, recovering a store for as long as that takes, before it returns.
func AwaitServerReady(ns *server.Server, fatal *FatalCapture, started <-chan struct{}, timeout time.Duration) error {
	ready := make(chan bool, 1)
	go func() { ready <- ns.ReadyForConnections(timeout) }()

	var grace <-chan time.Time
	for {
		select {
		case ok := <-ready:
			if ok {
				return nil
			}
			if reason := fatal.Last(); reason != "" {
				return fmt.Errorf("NATS server not ready after %s timeout (the server reported: %s)", timeout, RedactURLText(reason))
			}
			return fmt.Errorf("NATS server not ready after %s timeout", timeout)
		case <-started:
			started = nil
			if fatal.Last() != "" {
				timer := time.NewTimer(startedReadyGrace)
				defer timer.Stop()
				grace = timer.C
			}
		case <-grace:
			return fmt.Errorf("NATS server failed to start: %s", RedactURLText(fatal.Last()))
		}
	}
}

// syncFields returns the log fields with the JetStream sync setting the server
// ended up with.
func syncFields(ns *server.Server) []any {
	cfg := ns.JetStreamConfig()
	switch {
	case cfg == nil:
		return nil
	case cfg.SyncAlways:
		return []any{"sync", "always"}
	}
	return []any{"sync", cfg.SyncInterval.String()}
}

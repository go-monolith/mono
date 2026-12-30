package types

import (
	"crypto/x509"
	"io"
	"time"

	"github.com/nats-io/nats.go"
)

// MonoFrameworkConfig holds framework configuration.
// While exported for use with functional options, instances should not be
// created directly. Use NewMonoApplication with functional options instead.
type MonoFrameworkConfig struct {
	// NATSOptions configures the embedded NATS server
	NATSOptions NATSOptions

	// LoggerOptions configures the logger factory
	LoggerOptions LoggerOptions

	// Logger is the logger instance used by the framework and modules
	Logger Logger

	// ShutdownTimeout is the maximum time to wait for graceful shutdown. It
	// bounds the lifecycle part of Stop (drain, in-flight handlers, module and
	// plugin Stop) when the caller's context has no deadline of its own; the
	// final NATS connection drain and server shutdown add at most a few
	// seconds beyond it.
	ShutdownTimeout time.Duration

	// ShutdownDrainTimeout is how long Stop waits, after it has stopped taking
	// new messages, for subscriptions to finish draining and for in-flight
	// handlers to complete before it cancels the runtime context and stops
	// modules. Zero (the default) selects DefaultShutdownDrainTimeout capped at
	// ShutdownTimeout; an explicit value must not exceed ShutdownTimeout. Set
	// it below the orchestrator's termination grace period (Kubernetes
	// defaults to 30s) so module Stop still gets to run.
	ShutdownDrainTimeout time.Duration

	// DeadlineSkewAllowance is the clock skew tolerated when a request-reply
	// handler decides whether the caller's deadline (Mono-Deadline header) has
	// already passed: a request is dropped only when the deadline passed by
	// more than the allowance, and the Mono-Deadline and Mono-Timeout headers
	// are considered to disagree (clock skew) when they differ by more than it.
	// Zero selects DefaultDeadlineSkewAllowance.
	DeadlineSkewAllowance time.Duration
	// JetStreamReadyTimeout bounds how long Start waits for JetStream to answer
	// before starting plugins and modules, and how long each JetStream setup
	// step (streams and consumers of stream consumer, cron and event stream
	// consumer services) is retried while it fails with an error that can
	// clear by itself (no quorum yet, a replica catching up, a timeout). Zero
	// selects DefaultJetStreamReadyTimeout. See WithJetStreamReadyTimeout.
	JetStreamReadyTimeout time.Duration
	// JetStreamDefaultReplicas is the number of replicas of the streams the
	// framework creates for stream consumer, cron and event stream consumer
	// services whose own configuration leaves Replicas at 0. Zero means 1.
	// See WithJetStreamDefaultReplicas.
	JetStreamDefaultReplicas int
	// ServiceDiscovery enables the NATS services protocol responders
	// ($SRV.PING/INFO/STATS) for request-reply services; nil means disabled.
	// See WithServiceDiscovery.
	ServiceDiscovery *ServiceDiscoveryConfig

	// SubscriptionStatsLogInterval is how often the framework logs, at Debug
	// level, the SubscriptionStats of every pooled subscription while the
	// application runs. Zero (the default) disables the log.
	SubscriptionStatsLogInterval time.Duration

	// QueueGroupOptimisticWindow configures the optimistic publish window for queue group services.
	// When > 0, after a successful ACK, subsequent sends within this window use fire-and-forget publish.
	// When 0 (default), always use ACK mode (disabled).
	QueueGroupOptimisticWindow time.Duration

	// DefaultServiceConcurrency is the MaxConcurrency applied to every
	// request-reply service whose own ServiceOptions leave it at 0. When 0
	// (default), runtime.GOMAXPROCS(0)*4 is used. Set it to 1 to run
	// request-reply handlers serially, as versions before worker pools did.
	// Queue group services and event consumers are serial unless their own
	// registration sets MaxConcurrency, so this default does not affect them.
	DefaultServiceConcurrency int

	// StrictModuleBoundaries makes a module boundary violation fail with
	// ErrModuleBoundaryViolation: a mutating call on a dependency's
	// ServiceContainer, or a publish, request or subscription on the service
	// subject of a module that is not a declared dependency (or a plugin).
	// When false (default), the operation goes through and is recorded in the
	// module's ModuleBoundaryReport and warned once.
	StrictModuleBoundaries bool

	// ModuleSelection chooses, at runtime, which registered modules this
	// process runs.
	// The zero value runs all of them. See WithModuleSelection.
	ModuleSelection ModuleSelection

	// DeploymentNATS, when set, makes the process a client of this server and
	// drops the options of the embedded one. See WithDeploymentFromEnv.
	DeploymentNATS *ExternalNATSConfig
}

// DefaultShutdownDrainTimeout is the default ShutdownDrainTimeout, the same as
// nats.go's DefaultDrainTimeout.
const DefaultShutdownDrainTimeout = 30 * time.Second

// DefaultJetStreamReadyTimeout is the default JetStreamReadyTimeout: 2 minutes,
// enough for the servers of a cluster that start together to elect their
// leaders.
const DefaultJetStreamReadyTimeout = 2 * time.Minute

// MaxJetStreamReplicas is the largest replica count JetStream accepts.
const MaxJetStreamReplicas = 5

// DefaultDeadlineSkewAllowance is the default DeadlineSkewAllowance: 250ms.
const DefaultDeadlineSkewAllowance = 250 * time.Millisecond

// DefaultServiceDiscoveryVersion is the version reported through the NATS
// services protocol when ServiceDiscoveryConfig.Version is empty. The
// protocol requires semantic versioning.
const DefaultServiceDiscoveryVersion = "0.0.0"

// ServiceDiscoveryConfig configures the NATS services protocol (the protocol
// behind nats.go/micro and the `nats micro ls / info / stats` CLI) for the
// application's request-reply services. One protocol service is exposed per
// module that owns request-reply services, named after the module, with one
// endpoint per request-reply service (subject services.<module>.<service>).
// Per-endpoint stats carry the standard fields (requests, errors, last error,
// processing time) plus mono-specific data (queue wait time, expired and
// rejected requests, pending messages, pool state). Enabling it adds nine
// subscriptions per module on the framework connection.
type ServiceDiscoveryConfig struct {
	// Version is the semantic version reported for every service; empty means
	// DefaultServiceDiscoveryVersion. The protocol rejects non-semver values.
	Version string
	// Description is reported in INFO responses.
	Description string
	// Metadata is reported with the service identity.
	Metadata map[string]string
}

// MinJetStreamSyncInterval is the shortest interval WithJetStreamSyncInterval
// accepts.
const MinJetStreamSyncInterval = 100 * time.Millisecond

// NATSOptions holds NATS server configuration.
type NATSOptions struct {
	Host string
	Port int
	// HostSet, PortSet and MaxPayloadSet record that Host, Port and
	// MaxPayload were given by an option (WithNATSHost, WithNATSPort,
	// WithNATSMaxPayload) and are not the defaults. With a config file
	// (ConfigFile) only values given by an option override the file, so a
	// value that happens to equal the default must still be told apart from
	// the default.
	HostSet          bool
	PortSet          bool
	MaxPayloadSet    bool
	DontListen       bool   // If true, server won't listen on TCP (useful for in-process only). Requires UseInProcessConn=true.
	UseInProcessConn bool   // If true, client uses in-process connection instead of TCP. Can be used independently or with DontListen.
	JetStreamEnabled bool   // Track if JetStream is requested
	JetStreamDomain  string // JetStream domain for multi-tenancy
	JetStreamDir     string // JetStream storage directory
	// Stateless makes the embedded server join its cluster without JetStream
	// storage and without a vote (WithNATSStateless); JetStreamEnabled and
	// JetStreamDir are then ignored.
	Stateless bool
	// JetStreamSyncInterval and JetStreamSyncAlways set when JetStream data
	// is synced to disk (WithJetStreamSyncInterval, WithJetStreamSyncAlways);
	// at most one is set. Zero and false leave it to the config file or to
	// nats-server's default (2 minutes).
	JetStreamSyncInterval time.Duration
	JetStreamSyncAlways   bool
	ClusterName           string   // NATS cluster name
	ClusterHost           string   // NATS cluster host for inter-node communication
	ClusterPort           int      // NATS cluster port for inter-node communication
	ClusterRoutes         []string // NATS cluster routes (URLs to other cluster nodes)
	// ServerName is the NATS server name (server_name). Clustered JetStream
	// requires it to be unique within the cluster and stable across restarts.
	// Empty leaves the name to the config file, or to nats-server's default
	// (the server ID) when there is none.
	ServerName string
	// ClusterUsername and ClusterPassword are the credentials every route
	// must present, and that this server presents on the routes it opens.
	// Empty means routes are not authenticated (unless the config file says
	// otherwise).
	ClusterUsername string
	ClusterPassword string
	// SystemAccountUsername and SystemAccountPassword are a user of the NATS
	// system account ($SYS) on this server, for operator tooling (nats
	// server report, nats server raft peer-remove). Empty means no system
	// account user.
	SystemAccountUsername string
	SystemAccountPassword string
	// ClusterTLSCertFile, ClusterTLSKeyFile and ClusterTLSCAFile make the
	// cluster routes use mutual TLS (WithNATSClusterTLS). Empty means the
	// routes use no TLS unless the config file says otherwise.
	ClusterTLSCertFile  string
	ClusterTLSKeyFile   string
	ClusterTLSCAFile    string
	MaxPayload          int32         // Maximum NATS message payload size
	StartupReadyTimeout time.Duration // Maximum time to wait for NATS server readiness (default: 10s)
	// NATS server logging flags (passed to SetLoggerV2)
	LogDebug    bool // If true, enables debug-level NATS server logging
	LogTrace    bool // If true, enables trace-level NATS server logging
	LogSysTrace bool // If true, enables system trace logging (internal NATS operations)

	// ConfigFile is the path to a NATS server configuration file.
	// When specified, the file is processed using server.ProcessConfigFile() during Start().
	// Programmatic options (like WithNATSPort) override settings from the config file.
	ConfigFile string

	// AutoTLS enables automatic ACME (Let's Encrypt) certificate management
	// for the NATS client listener. Nil means disabled.
	AutoTLS *AutoTLSConfig

	// ClientTLS enables TLS on the NATS client listener with certificate
	// files (WithNATSClientTLS). Nil means disabled. It cannot be combined
	// with AutoTLS.
	ClientTLS *ClientTLSConfig

	// ClientName is the name the framework's client connection reports to the
	// server (nats.Name), visible in /connz and server logs. Empty means "mono".
	ClientName string

	// ClientOptions are extra nats.go options for the framework's client
	// connection, applied after the framework defaults so they can override
	// them. See WithNATSClientOptions.
	ClientOptions []nats.Option

	// External makes the application a client of an external NATS server
	// or cluster: no embedded server is started (WithNATSExternalServer).
	// Nil means the embedded server.
	External *ExternalNATSConfig
}

// ClientTLSConfig configures TLS on the embedded NATS server's client
// listener (client-to-server connections, port 4222 by default) with a
// certificate from files, optionally requiring a certificate from every
// client (mutual TLS). See WithNATSClientTLS.
//
// The certificate is served through a reloader (pkg/certreload): the files
// are read again at most every 10 seconds on a new connection and reloaded
// when their contents changed, so a renewed certificate is used for new
// connections without a restart. Connections already established keep their
// session. The client CA is read once.
//
// Scope: the client listener only. Routes have their own TLS
// (WithNATSClusterTLS); websocket, MQTT, leafnode and gateway listeners are
// unaffected.
type ClientTLSConfig struct {
	// CertFile and KeyFile are the PEM files of the server certificate (with
	// any intermediates after the leaf) and its private key. Required. The
	// certificate must allow TLS server use and name the host clients dial.
	CertFile string
	KeyFile  string

	// ClientCAFile is the PEM file of the CA (or CAs) that client
	// certificates must chain to. When set, every client must present a
	// certificate from it (mutual TLS); when empty, clients are not asked
	// for one. It must not be, or chain to, a route CA (WithNATSClusterTLS or
	// a config file's cluster { tls {} }), nor the other way round: every
	// server accepts a certificate from the route CA as a cluster peer.
	//
	// A client certificate authenticates the connection but does not
	// authorize it: any client with a valid certificate gets the permissions
	// of the account it connects to (the global account unless the NATS
	// configuration says otherwise).
	ClientCAFile string
}

// AutoTLSConfig configures automatic TLS certificate provisioning for the
// embedded NATS server's client listener using the ACME protocol (Let's Encrypt
// and compatible certificate authorities), backed by
// golang.org/x/crypto/acme/autocert.
//
// Scope: client-to-server connections only. Route (cluster), gateway, leafnode,
// websocket and MQTT listeners each read their own separate TLS configuration
// and are unaffected, so traffic between cluster nodes stays plaintext unless
// it is configured separately. Routes are peer-to-peer and conventionally use
// mutual TLS, which requires a client certificate autocert does not issue; use
// an internal CA with WithNATSClusterTLS for that. For a client listener
// certificate from files (a private CA), see ClientTLSConfig.
//
// When enabled, the framework serves the ACME http-01 challenge from a
// framework-owned HTTP listener and installs a tls.Config with a lazy
// GetCertificate callback on the NATS client listener. Certificates are
// obtained at startup (see StartupIssueTimeout) or on the first TLS handshake,
// and renewed automatically in the background - no restart or reload is needed
// at renewal time.
//
// Only the http-01 challenge is supported: tls-alpn-01 requires the validated
// listener to be on port 443, and dns-01 is not implemented by autocert. See
// docs/spec/foundation.md for the full design.
//
// Enabling AutoTLS makes TLS mandatory for external NATS clients: plaintext
// TCP connections are rejected once a certificate is configured. Route
// connections are not affected either way.
type AutoTLSConfig struct {
	// Domains is the list of fully qualified domain names to obtain
	// certificates for. At least one entry is required.
	//
	// Each name must be a resolvable FQDN that points at this host: the
	// certificate authority connects back to HTTPChallengeAddr over plain
	// HTTP on port 80 to validate ownership. Wildcards are rejected because
	// they require the dns-01 challenge, which autocert does not implement.
	//
	// autocert issues one certificate per name (not a single multi-SAN
	// certificate); the name presented in the TLS SNI extension selects which
	// one is served. Domains doubles as the host allowlist: a handshake for
	// any other name is refused.
	Domains []string

	// Email is the contact address registered with the ACME account.
	// Optional but strongly recommended: certificate authorities use it to
	// send expiry and revocation notices.
	Email string

	// CacheDir is the directory used to persist ACME account keys, issued
	// certificates and their private keys. It is required and is created with
	// mode 0700 if missing.
	//
	// It MUST survive process restarts (a persistent volume, not a
	// container's writable layer): losing it forces reissuance on every boot,
	// which will exhaust the certificate authority's rate limits. There is
	// deliberately no default so that persistence is an explicit decision.
	CacheDir string

	// HTTPChallengeAddr is the listen address for the framework-owned HTTP
	// server that answers ACME http-01 challenges. Defaults to ":80".
	//
	// The certificate authority always connects to port 80 of the domain, so
	// in production this must be reachable there, either directly or through
	// a port forward, load balancer, or a reverse proxy that forwards
	// /.well-known/acme-challenge/ to this address.
	HTTPChallengeAddr string

	// DirectoryURL is the ACME directory endpoint. Empty means the
	// Let's Encrypt production directory.
	//
	// Use "https://acme-staging-v02.api.letsencrypt.org/directory" while
	// developing: the staging environment has far higher rate limits, at the
	// cost of issuing certificates from an untrusted root.
	DirectoryURL string

	// DirectoryCAPool overrides the root certificate pool used for the HTTPS
	// connection to DirectoryURL. Nil uses the system pool.
	//
	// This is only needed for a private ACME CA whose directory endpoint
	// serves a certificate the system pool does not trust, such as the Pebble
	// test server. It does not affect verification of the certificates the CA
	// issues.
	DirectoryCAPool *x509.CertPool

	// RenewBefore is how long before expiry a certificate is renewed.
	// Zero uses the autocert default (30 days).
	RenewBefore time.Duration

	// StartupIssueTimeout bounds a synchronous certificate fetch performed
	// during startup, before the framework reports itself ready. Zero uses
	// the default of 60 seconds; a negative value skips the startup fetch and
	// lets certificates be obtained lazily on the first TLS handshake.
	//
	// The startup fetch upholds the framework's fail-fast principle: a
	// misconfigured domain, an unreachable challenge port or a rejected ACME
	// account surfaces as a startup error rather than as a handshake failure
	// hours later. It is a no-op when a valid certificate is already cached.
	StartupIssueTimeout time.Duration

	// AcceptTOS must be set to true to acknowledge acceptance of the
	// certificate authority's Terms of Service on behalf of the operator.
	// Configuration is rejected if it is false. See the subscriber agreement
	// linked from DirectoryURL.
	AcceptTOS bool
}

// LoggerOptions holds logger configuration.
type LoggerOptions struct {
	Level      LogLevel
	Format     LogFormat
	Output     io.Writer
	AddSource  bool
	UseDefault bool // If true, use default logger and ignore other options
}

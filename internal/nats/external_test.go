package nats

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats-server/v2/server"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nkeys"

	"github.com/go-monolith/mono/pkg/types"
)

// externalServer is a nats-server started by a test as the external server
// of a client-only manager.
type externalServer struct {
	srv *server.Server
	url string // nats://127.0.0.1:<port>
	ca  string // CA file of the server certificate ("" without TLS)
	dir string
}

type externalServerOpts struct {
	tls        bool
	verify     bool // require client certificates (mutual TLS)
	users      []*server.User
	port       int
	customAuth func(*server.Options)
}

// startExternalServer starts a server with JetStream on a free loopback
// port, optionally with TLS (a test CA) and users.
func startExternalServer(t *testing.T, o externalServerOpts) *externalServer {
	t.Helper()
	dir := t.TempDir()
	es := &externalServer{dir: dir}
	opts := &server.Options{
		Host:      "127.0.0.1",
		Port:      -1,
		NoLog:     true,
		NoSigs:    true,
		JetStream: true,
		StoreDir:  filepath.Join(dir, "js"),
		Users:     o.users,
	}
	if o.port != 0 {
		opts.Port = o.port
	}
	if o.tls {
		ca := newTestCA(t, "external-ca")
		es.ca = ca.write(t, dir)
		cert, key := ca.issue(t, dir, "server", 2)
		tc, err := server.GenTLSConfig(&server.TLSConfigOpts{CertFile: cert, KeyFile: key, CaFile: es.ca, Verify: o.verify})
		if err != nil {
			t.Fatal(err)
		}
		opts.TLSConfig, opts.TLSVerify, opts.TLSTimeout = tc, o.verify, 2
	}
	if o.customAuth != nil {
		o.customAuth(opts)
	}
	s, err := server.NewServer(opts)
	if err != nil {
		t.Fatal(err)
	}
	go s.Start()
	if !s.ReadyForConnections(10 * time.Second) {
		t.Fatal("external server not ready")
	}
	t.Cleanup(s.Shutdown)
	es.srv = s
	es.url = fmt.Sprintf("nats://127.0.0.1:%d", s.Addr().(*net.TCPAddr).Port)
	return es
}

func (es *externalServer) tlsURL() string { return strings.Replace(es.url, "nats://", "tls://", 1) }

// shortConnectTimeout sets the startup timeout below the public minimum.
func shortConnectTimeout(d time.Duration) NATSOption {
	return func(cfg *NATSConfig) error {
		cfg.StartupReadyTimeout = d
		return nil
	}
}

func newExternalManager(t *testing.T, ext types.ExternalNATSConfig, opts ...NATSOption) (*natsManager, *mockLogger) {
	t.Helper()
	logger := newMockLogger()
	m, err := NewNATSManager(logger, append([]NATSOption{WithExternalServer(&ext)}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	return m.(*natsManager), logger
}

func TestNewNATSManager_ExternalRejectsEmbeddedServerSettings(t *testing.T) {
	ext := &types.ExternalNATSConfig{URLs: []string{"tls://nats.example:4222"}}
	for name, opt := range map[string]NATSOption{
		"host":           WithHost("127.0.0.1"),
		"port":           WithPort(4333),
		"DontListen":     WithDontListen(),
		"in-process":     WithInProcessConn(),
		"config file":    WithConfigFile("/etc/nats.conf"),
		"JetStream":      WithJetStream("/data"),
		"domain":         WithJetStreamDomain("hub"),
		"sync interval":  WithJetStreamSyncInterval(time.Second),
		"sync always":    WithJetStreamSyncAlways(),
		"clustering":     WithClustering("c", "127.0.0.1", 6222, nil),
		"server name":    WithServerName("n1"),
		"cluster auth":   WithClusterAuth("u", "p"),
		"cluster TLS":    WithClusterTLS("c", "k", "ca"),
		"system account": WithSystemAccount("u", "p"),
		"max payload":    WithMaxPayload(2048),
		"logging":        WithLogging(true, false, false),
		"client TLS":     WithClientTLS(&types.ClientTLSConfig{CertFile: "c", KeyFile: "k"}),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := NewNATSManager(newMockLogger(), WithExternalServer(ext), opt)
			if err == nil || !strings.Contains(err.Error(), "cannot be combined with an external server") {
				t.Fatalf("err = %v", err)
			}
		})
	}
	if _, err := NewNATSManager(newMockLogger(), WithExternalServer(ext), WithClientName("x"),
		WithClientOptions(natsgo.PingInterval(time.Second)), WithStartupReadyTimeout(5*time.Second)); err != nil {
		t.Fatalf("client settings: %v", err)
	}
	if _, err := NewNATSManager(newMockLogger(), WithExternalServer(&types.ExternalNATSConfig{})); err == nil {
		t.Fatal("no URL accepted")
	}
}

// TestNATSManager_External_TLSUserPassword connects with TLS (a private
// CA) and a username and password: the manager starts no server, opens no
// listener, uses JetStream on the external server and writes nothing to
// the working directory, and Stop leaves the server running.
func TestNATSManager_External_TLSUserPassword(t *testing.T) {
	es := startExternalServer(t, externalServerOpts{tls: true, users: []*server.User{{Username: "app", Password: "s3cret"}}})
	t.Chdir(t.TempDir())
	m, logger := newExternalManager(t, types.ExternalNATSConfig{
		URLs: []string{es.tlsURL()}, Username: "app", Password: "s3cret", CAFile: es.ca, RequireTLS: true,
	}, WithClientName("external-test"))
	if err := m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if m.server != nil {
		t.Fatal("client-only mode started a server")
	}
	if err := m.Start(context.Background()); err == nil {
		t.Fatal("second Start accepted")
	}
	conn, err := m.Connection()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.TLSConnectionState(); err != nil {
		t.Fatalf("connection without TLS: %v", err)
	}
	if !logger.hasMessage("INFO", "NATS client connected to external server") {
		t.Error("connect not logged")
	}
	js, err := m.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "EXT", Subjects: []string{"ext.>"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := js.Publish(ctx, "ext.a", []byte("x")); err != nil {
		t.Fatal(err)
	}
	if h := m.JetStreamHealth(ctx); h == nil || !h.Available {
		t.Fatalf("JetStreamHealth = %+v", h)
	}
	info := m.ServerInfo()
	if info.ClientURL == "" || strings.Contains(info.ClientURL, "s3cret") || info.Port == 0 {
		t.Fatalf("ServerInfo = %+v", info)
	}
	// Only the external server has a client connection, named after the
	// application.
	connz, err := es.srv.Connz(&server.ConnzOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if connz.NumConns != 1 || connz.Conns[0].Name != "external-test" || connz.Conns[0].TLSVersion == "" {
		t.Fatalf("connections of the external server: %+v", connz.Conns)
	}
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("client-only mode wrote to the working directory: %v", entries)
	}

	if err := m.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Connection(); err == nil {
		t.Fatal("connection still available after Stop")
	}
	if es.srv.NumClients() != 0 && !waitFor(2*time.Second, func() bool { return es.srv.NumClients() == 0 }) {
		t.Fatalf("connection not closed: %d clients", es.srv.NumClients())
	}
	if !es.srv.Running() {
		t.Fatal("Stop stopped the external server")
	}
	if err := m.Stop(context.Background()); err == nil {
		t.Fatal("second Stop accepted")
	}
	// It can connect again.
	if err := m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := m.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func waitFor(d time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return cond()
}

// TestNATSManager_External_RequireTLSRefusesPlaintextServer: a server
// without TLS fails the start at once with RequireTLS, also for a nats://
// URL, and is accepted without it.
func TestNATSManager_External_RequireTLSRefusesPlaintextServer(t *testing.T) {
	es := startExternalServer(t, externalServerOpts{})
	m, _ := newExternalManager(t, types.ExternalNATSConfig{URLs: []string{es.url}, RequireTLS: true})
	start := time.Now()
	err := m.Start(context.Background())
	if !errors.Is(err, natsgo.ErrSecureConnWanted) {
		t.Fatalf("err = %v, want %v", err, natsgo.ErrSecureConnWanted)
	}
	if time.Since(start) > 3*time.Second {
		t.Fatalf("a TLS failure was retried for %s", time.Since(start))
	}
	if !waitFor(2*time.Second, func() bool { return es.srv.NumClients() == 0 }) {
		t.Fatal("a plaintext connection stayed open")
	}

	plain, _ := newExternalManager(t, types.ExternalNATSConfig{URLs: []string{es.url}})
	if err := plain.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = plain.Stop(context.Background()) }()
	conn, _ := plain.Connection()
	if _, err := conn.TLSConnectionState(); err == nil {
		t.Fatal("TLS on a plaintext server")
	}
}

// TestNATSManager_External_TLSFailures: a server certificate from another
// CA and a missing client certificate under mutual TLS fail the start.
func TestNATSManager_External_TLSFailures(t *testing.T) {
	es := startExternalServer(t, externalServerOpts{tls: true, verify: true})
	other := newTestCA(t, "other-ca").write(t, t.TempDir())
	t.Run("unknown server CA", func(t *testing.T) {
		m, _ := newExternalManager(t, types.ExternalNATSConfig{URLs: []string{es.tlsURL()}, CAFile: other})
		if err := m.Start(context.Background()); err == nil {
			_ = m.Stop(context.Background())
			t.Fatal("connected to a server of an unknown CA")
		}
	})
	t.Run("no client certificate", func(t *testing.T) {
		m, _ := newExternalManager(t, types.ExternalNATSConfig{URLs: []string{es.tlsURL()}, CAFile: es.ca}, shortConnectTimeout(time.Second))
		if err := m.Start(context.Background()); err == nil {
			_ = m.Stop(context.Background())
			t.Fatal("connected without a client certificate")
		}
	})
}

// TestNATSManager_External_MutualTLS presents a client certificate.
func TestNATSManager_External_MutualTLS(t *testing.T) {
	ca := newTestCA(t, "mtls-ca")
	dir := t.TempDir()
	caFile := ca.write(t, dir)
	srvCert, srvKey := ca.issue(t, dir, "server", 2)
	cliCert, cliKey := ca.issue(t, dir, "client", 3)
	es := startExternalServer(t, externalServerOpts{customAuth: func(o *server.Options) {
		tc, err := server.GenTLSConfig(&server.TLSConfigOpts{CertFile: srvCert, KeyFile: srvKey, CaFile: caFile, Verify: true})
		if err != nil {
			t.Fatal(err)
		}
		o.TLSConfig, o.TLSVerify, o.TLSTimeout = tc, true, 2
	}})
	m, _ := newExternalManager(t, types.ExternalNATSConfig{URLs: []string{es.url}, CAFile: caFile, CertFile: cliCert, KeyFile: cliKey})
	if err := m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = m.Stop(context.Background()) }()
	conn, _ := m.Connection()
	if _, err := conn.TLSConnectionState(); err != nil {
		t.Fatalf("no TLS: %v", err)
	}
}

// TestNATSManager_External_CredsFile authenticates with a .creds file in
// operator mode; a user of another operator is refused at once.
func TestNATSManager_External_CredsFile(t *testing.T) {
	dir := t.TempDir()
	op, _ := nkeys.CreateOperator()
	opPub, _ := op.PublicKey()
	opClaims := jwt.NewOperatorClaims(opPub)
	acc, _ := nkeys.CreateAccount()
	accPub, _ := acc.PublicKey()
	accClaims := jwt.NewAccountClaims(accPub)
	accClaims.Limits.JetStreamLimits = jwt.JetStreamLimits{MemoryStorage: -1, DiskStorage: -1, Streams: -1, Consumer: -1}
	accJWT, err := accClaims.Encode(op)
	if err != nil {
		t.Fatal(err)
	}
	sys, _ := nkeys.CreateAccount()
	sysPub, _ := sys.PublicKey()
	sysJWT, err := jwt.NewAccountClaims(sysPub).Encode(op)
	if err != nil {
		t.Fatal(err)
	}
	opClaims.SystemAccount = sysPub
	opJWT, err := opClaims.Encode(op)
	if err != nil {
		t.Fatal(err)
	}
	creds := func(name string, signer nkeys.KeyPair) string {
		u, _ := nkeys.CreateUser()
		uPub, _ := u.PublicKey()
		uJWT, err := jwt.NewUserClaims(uPub).Encode(signer)
		if err != nil {
			t.Fatal(err)
		}
		seed, _ := u.Seed()
		b, err := jwt.FormatUserConfig(uJWT, seed)
		if err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(dir, name+".creds")
		writeFile(t, p, b)
		return p
	}
	good := creds("app", acc)
	otherAcc, _ := nkeys.CreateAccount()
	bad := creds("other", otherAcc)

	es := startExternalServer(t, externalServerOpts{customAuth: func(o *server.Options) {
		oc, err := jwt.DecodeOperatorClaims(opJWT)
		if err != nil {
			t.Fatal(err)
		}
		o.TrustedOperators = []*jwt.OperatorClaims{oc}
		r := &server.MemAccResolver{}
		if err := r.Store(accPub, accJWT); err != nil {
			t.Fatal(err)
		}
		if err := r.Store(sysPub, sysJWT); err != nil {
			t.Fatal(err)
		}
		o.AccountResolver = r
		o.SystemAccount = sysPub
	}})

	m, _ := newExternalManager(t, types.ExternalNATSConfig{URLs: []string{es.url}, CredsFile: good})
	if err := m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if h := m.JetStreamHealth(ctx); h == nil || !h.Available {
		t.Errorf("JetStreamHealth = %+v", h)
	}
	if err := m.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	refused, _ := newExternalManager(t, types.ExternalNATSConfig{URLs: []string{es.url}, CredsFile: bad})
	start := time.Now()
	if err := refused.Start(context.Background()); err == nil {
		t.Fatal("a user of an unknown account connected")
	}
	if time.Since(start) > 3*time.Second {
		t.Fatalf("an authorization failure was retried for %s", time.Since(start))
	}

	missing, _ := newExternalManager(t, types.ExternalNATSConfig{URLs: []string{es.url}, CredsFile: filepath.Join(dir, "missing.creds")})
	if err := missing.Start(context.Background()); err == nil || !strings.Contains(err.Error(), "creds file") {
		t.Fatalf("missing creds file: %v", err)
	}
}

// TestNATSManager_External_RetriesUntilReachable: the initial connection is
// retried while no server listens, and fails after the startup timeout.
func TestNATSManager_External_RetriesUntilReachable(t *testing.T) {
	old := externalConnectRetryEvery
	externalConnectRetryEvery = 50 * time.Millisecond
	t.Cleanup(func() { externalConnectRetryEvery = old })

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	url := fmt.Sprintf("nats://127.0.0.1:%d", port)

	t.Run("unreachable", func(t *testing.T) {
		m, _ := newExternalManager(t, types.ExternalNATSConfig{URLs: []string{url}}, shortConnectTimeout(300*time.Millisecond))
		start := time.Now()
		err := m.Start(context.Background())
		if err == nil || !strings.Contains(err.Error(), "no server reachable") {
			t.Fatalf("err = %v", err)
		}
		if el := time.Since(start); el < 300*time.Millisecond {
			t.Fatalf("gave up after %s", el)
		}
	})
	t.Run("server comes up", func(t *testing.T) {
		m, _ := newExternalManager(t, types.ExternalNATSConfig{URLs: []string{url}}, shortConnectTimeout(10*time.Second))
		done := make(chan error, 1)
		go func() { done <- m.Start(context.Background()) }()
		time.Sleep(300 * time.Millisecond)
		startExternalServer(t, externalServerOpts{port: port})
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		_ = m.Stop(context.Background())
	})
}

// TestNATSManager_External_JetStreamHealthWithoutJetStream: nil when the
// account has no JetStream.
func TestNATSManager_External_JetStreamHealthWithoutJetStream(t *testing.T) {
	es := startExternalServer(t, externalServerOpts{customAuth: func(o *server.Options) { o.JetStream = false }})
	m, _ := newExternalManager(t, types.ExternalNATSConfig{URLs: []string{es.url}})
	if err := m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = m.Stop(context.Background()) }()
	if h := m.JetStreamHealth(context.Background()); h != nil {
		t.Fatalf("JetStreamHealth = %+v, want nil", h)
	}
}

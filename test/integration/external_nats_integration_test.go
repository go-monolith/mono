//go:build integration
// +build integration

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"

	"github.com/go-monolith/mono"
	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

// externalNATS is a real nats-server started by the test as the external
// server: TLS from a test CA, operator mode with a .creds user, and
// JetStream in a test directory.
type externalNATS struct {
	srv      *server.Server
	tlsURL   string
	caFile   string
	creds    string
	storeDir string
}

func startExternalNATS(t *testing.T) *externalNATS {
	t.Helper()
	dir := t.TempDir()
	ca := newRouteCA(t, dir, "external-ca")
	cert, key := ca.issue(t, dir, "nats-server")

	op, _ := nkeys.CreateOperator()
	opPub, _ := op.PublicKey()
	sys, _ := nkeys.CreateAccount()
	sysPub, _ := sys.PublicKey()
	acc, _ := nkeys.CreateAccount()
	accPub, _ := acc.PublicKey()
	opClaims := jwt.NewOperatorClaims(opPub)
	opClaims.SystemAccount = sysPub
	accClaims := jwt.NewAccountClaims(accPub)
	accClaims.Limits.JetStreamLimits = jwt.JetStreamLimits{MemoryStorage: -1, DiskStorage: -1, Streams: -1, Consumer: -1}
	resolver := &server.MemAccResolver{}
	for pub, claims := range map[string]interface {
		Encode(nkeys.KeyPair) (string, error)
	}{accPub: accClaims, sysPub: jwt.NewAccountClaims(sysPub)} {
		token, err := claims.Encode(op)
		if err != nil {
			t.Fatal(err)
		}
		if err := resolver.Store(pub, token); err != nil {
			t.Fatal(err)
		}
	}
	opJWT, err := opClaims.Encode(op)
	if err != nil {
		t.Fatal(err)
	}
	oc, err := jwt.DecodeOperatorClaims(opJWT)
	if err != nil {
		t.Fatal(err)
	}
	user, _ := nkeys.CreateUser()
	userPub, _ := user.PublicKey()
	userJWT, err := jwt.NewUserClaims(userPub).Encode(acc)
	if err != nil {
		t.Fatal(err)
	}
	seed, _ := user.Seed()
	credsBytes, err := jwt.FormatUserConfig(userJWT, seed)
	if err != nil {
		t.Fatal(err)
	}
	credsFile := filepath.Join(dir, "app.creds")
	if err := os.WriteFile(credsFile, credsBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	tc, err := server.GenTLSConfig(&server.TLSConfigOpts{CertFile: cert, KeyFile: key})
	if err != nil {
		t.Fatal(err)
	}
	storeDir := filepath.Join(dir, "js")
	s, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true,
		JetStream: true, StoreDir: storeDir,
		TLSConfig: tc, TLSTimeout: 2,
		TrustedOperators: []*jwt.OperatorClaims{oc}, AccountResolver: resolver, SystemAccount: sysPub,
	})
	if err != nil {
		t.Fatal(err)
	}
	go s.Start()
	if !s.ReadyForConnections(10 * time.Second) {
		t.Fatal("external NATS server not ready")
	}
	t.Cleanup(s.Shutdown)
	return &externalNATS{
		srv:      s,
		tlsURL:   fmt.Sprintf("tls://127.0.0.1:%d", s.Addr().(*net.TCPAddr).Port),
		caFile:   ca.file,
		creds:    credsFile,
		storeDir: storeDir,
	}
}

// smokeModules returns the modules of the shared smoke: a request-reply
// service and a stream consumer service. The same code runs on the
// embedded server and on the external one.
func smokeModules() (*echoModule, *streamConsumerModule) {
	consumer := newStreamConsumerModule("smoke-consumer", mono.StreamConsumerConfig{
		Stream:   mono.StreamConfig{Name: "SMOKE", Subjects: []string{"smoke.>"}},
		Consumer: mono.ConsumerConfig{AckWait: 30 * time.Second, MaxDeliver: 3},
		Fetch:    mono.FetchConfig{BatchSize: 5, Timeout: time.Second},
	}, 5)
	return &echoModule{}, consumer
}

type echoModule struct{ eventBus mono.EventBus }

func (m *echoModule) Name() string                       { return "smoke-echo" }
func (m *echoModule) Start(context.Context) error        { return nil }
func (m *echoModule) Stop(context.Context) error         { return nil }
func (m *echoModule) SetEventBus(eventBus mono.EventBus) { m.eventBus = eventBus }
func (m *echoModule) RegisterServices(c mono.ServiceContainer) error {
	return c.RegisterRequestReplyService("echo", func(_ context.Context, req *mono.Msg) ([]byte, error) {
		return append([]byte("echo:"), req.Data...), nil
	})
}

// runSmoke starts app with the smoke modules, calls the request-reply
// service and delivers five messages to the stream consumer.
func runSmoke(t *testing.T, app mono.MonoApplication) {
	t.Helper()
	echo, consumer := smokeModules()
	for _, m := range []mono.Module{echo, consumer} {
		if err := app.Register(m); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := app.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := app.Stop(context.Background()); err != nil {
			t.Errorf("Stop: %v", err)
		}
	}()
	resp, err := consumer.eventBus.Request(types.ServiceSubject("smoke-echo", "echo"), []byte("hi"), 5*time.Second)
	if err != nil || string(resp.Data) != "echo:hi" {
		t.Fatalf("request-reply = %v, %v", resp, err)
	}
	es, err := consumer.eventBus.EventStream()
	if err != nil {
		t.Fatal(err)
	}
	for i := range 5 {
		if _, err := es.Publish(ctx, "smoke.events", []byte(fmt.Sprintf("m%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if !consumer.waitForMessages(10 * time.Second) {
		t.Fatalf("stream consumer got %d of 5 messages", len(consumer.getReceivedMessages()))
	}
	h := app.Health(ctx)
	if !h.Healthy || !h.NATSHealthy || h.JetStream == nil || !h.JetStream.Available {
		t.Fatalf("Health = %+v (JetStream %+v)", h, h.JetStream)
	}
}

// TestExternalNATS_SameModulesAsEmbedded runs the same modules on the
// embedded server and, in client-only mode, on an external server over TLS
// with a .creds user: the client-only application starts no server, writes
// nothing to its working directory, and its streams live on the external
// server.
func TestExternalNATS_SameModulesAsEmbedded(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	t.Run("embedded", func(t *testing.T) {
		runSmoke(t, setupFrameworkForTest(t))
	})
	t.Run("external", func(t *testing.T) {
		ext := startExternalNATS(t)
		t.Chdir(t.TempDir())
		app, err := mono.NewMonoApplication(
			mono.WithCustomLogger(&noOpsLogger{}),
			mono.WithNATSClientName("external-smoke"),
			mono.WithNATSExternalServer(types.ExternalNATSConfig{
				URLs: []string{ext.tlsURL}, CredsFile: ext.creds, CAFile: ext.caFile, RequireTLS: true,
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		runSmoke(t, app)

		connz, err := ext.srv.Connz(&server.ConnzOptions{State: server.ConnClosed})
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, c := range connz.Conns {
			if c.Name == "external-smoke" {
				found = true
				if c.TLSVersion == "" {
					t.Errorf("the application connected without TLS: %+v", c)
				}
			}
		}
		if !found {
			t.Errorf("no connection named external-smoke on the external server: %+v", connz.Conns)
		}
		entries, err := os.ReadDir(".")
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			t.Errorf("client-only mode wrote to the working directory: %v", entries)
		}
		jsz, err := ext.srv.Jsz(&server.JSzOptions{Accounts: true, Streams: true})
		if err != nil {
			t.Fatal(err)
		}
		if jsz.Streams == 0 {
			t.Errorf("the stream of the stream consumer is not on the external server: %+v", jsz)
		}
	})
}

// TestExternalNATS_RefusesEmbeddedServerOptions: options of the embedded
// server cannot be combined with an external one, and a plaintext server is
// refused with RequireTLS.
func TestExternalNATS_RefusesEmbeddedServerOptions(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	ext := mono.WithNATSExternalServer(types.ExternalNATSConfig{URLs: []string{"tls://127.0.0.1:4222"}})
	for name, opt := range map[string]mono.MonoFrameworkOption{
		"WithJetStreamStorageDir": mono.WithJetStreamStorageDir(t.TempDir()),
		"WithNATSDontListen":      mono.WithNATSDontListen(),
		"WithNATSPort":            mono.WithNATSPort(4333),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := mono.NewMonoApplication(mono.WithCustomLogger(&noOpsLogger{}), ext, opt)
			if !monoerrors.IsConfigurationError(err) {
				t.Fatalf("err = %v", err)
			}
		})
	}

	t.Run("plaintext server with RequireTLS", func(t *testing.T) {
		s, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true})
		if err != nil {
			t.Fatal(err)
		}
		go s.Start()
		if !s.ReadyForConnections(10 * time.Second) {
			t.Fatal("server not ready")
		}
		defer s.Shutdown()
		_, err = mono.NewMonoApplication(mono.WithCustomLogger(&noOpsLogger{}),
			mono.WithNATSExternalServer(types.ExternalNATSConfig{
				URLs: []string{fmt.Sprintf("nats://127.0.0.1:%d", s.Addr().(*net.TCPAddr).Port)}, RequireTLS: true,
			}))
		if !errors.Is(err, nats.ErrSecureConnWanted) {
			t.Fatalf("err = %v, want %v", err, nats.ErrSecureConnWanted)
		}
	})
}

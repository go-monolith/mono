package mono_test

import (
	"strings"
	"testing"
	"time"

	"github.com/go-monolith/mono"
	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

func TestWithNATSExternalServer(t *testing.T) {
	cfg := mono.DefaultConfig()
	ext := types.ExternalNATSConfig{URLs: []string{"tls://nats:4222"}, CredsFile: "/etc/app.creds", RequireTLS: true}
	if err := mono.WithNATSExternalServer(ext)(cfg); err != nil {
		t.Fatal(err)
	}
	ext.URLs[0] = "tls://changed:4222"
	if got := cfg.NATSOptions.External; got == nil || got.URLs[0] != "tls://nats:4222" || !got.RequireTLS {
		t.Fatalf("External = %+v, want a copy", got)
	}

	err := mono.WithNATSExternalServer(types.ExternalNATSConfig{URLs: []string{"tls://u:secret@nats"}, CredsFile: "/c"})(mono.DefaultConfig())
	if !monoerrors.IsConfigurationError(err) || strings.Contains(err.Error(), "secret") {
		t.Fatalf("err = %v, want a configuration error without the password", err)
	}
	if err := mono.WithNATSExternalServer(types.ExternalNATSConfig{})(mono.DefaultConfig()); !monoerrors.IsConfigurationError(err) {
		t.Fatalf("no URL: err = %v", err)
	}
}

func TestNewMonoApplication_ExternalServerRejectsEmbeddedOptions(t *testing.T) {
	ext := mono.WithNATSExternalServer(types.ExternalNATSConfig{URLs: []string{"tls://127.0.0.1:1"}})
	for name, opt := range map[string]mono.MonoFrameworkOption{
		"WithNATSHost":              mono.WithNATSHost("127.0.0.1"),
		"WithNATSPort":              mono.WithNATSPort(4222),
		"WithNATSDontListen":        mono.WithNATSDontListen(),
		"WithNATSInProcessConn":     mono.WithNATSInProcessConn(),
		"WithNATSConfigFile":        mono.WithNATSConfigFile("/etc/nats.conf"),
		"WithNATSLogging":           mono.WithNATSLogging(true, false, false),
		"WithNATSMaxPayload":        mono.WithNATSMaxPayload(2048),
		"WithNATSClustering":        mono.WithNATSClustering("c", "127.0.0.1", 6222, nil),
		"WithNATSServerName":        mono.WithNATSServerName("n1"),
		"WithNATSClusterAuth":       mono.WithNATSClusterAuth("u", "p"),
		"WithNATSClusterTLS":        mono.WithNATSClusterTLS("c", "k", "ca"),
		"WithNATSSystemAccount":     mono.WithNATSSystemAccount("u", "p"),
		"WithNATSClientTLS":         mono.WithNATSClientTLS(types.ClientTLSConfig{CertFile: "c", KeyFile: "k"}),
		"WithJetStreamStorageDir":   mono.WithJetStreamStorageDir("/data"),
		"WithJetStreamDomain":       mono.WithJetStreamDomain("hub"),
		"WithJetStreamSyncInterval": mono.WithJetStreamSyncInterval(time.Second),
		"WithJetStreamSyncAlways":   mono.WithJetStreamSyncAlways(),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := mono.NewMonoApplication(ext, opt)
			if !monoerrors.IsConfigurationError(err) || !strings.Contains(err.Error(), name) {
				t.Fatalf("err = %v, want a configuration error naming %s", err, name)
			}
		})
	}
}

// TestNewMonoApplication_ExternalServerUnreachable: the start fails after
// the startup timeout when no server listens; the replica check is left to
// the external server.
func TestNewMonoApplication_ExternalServerUnreachable(t *testing.T) {
	start := time.Now()
	_, err := mono.NewMonoApplication(
		mono.WithNATSExternalServer(types.ExternalNATSConfig{URLs: []string{"nats://127.0.0.1:1"}}),
		mono.WithStartupReadyTimeout(3*time.Second),
		mono.WithJetStreamDefaultReplicas(3),
	)
	if err == nil || !strings.Contains(err.Error(), "no server reachable") {
		t.Fatalf("err = %v", err)
	}
	if time.Since(start) < 3*time.Second {
		t.Fatalf("gave up after %s", time.Since(start))
	}
}

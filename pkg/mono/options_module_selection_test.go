package mono_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/go-monolith/mono"
	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

func TestWithModuleSelection(t *testing.T) {
	cfg := mono.DefaultConfig()
	sel := types.ModuleSelection{Only: []string{"image", "pdf"}}
	if err := mono.WithModuleSelection(sel)(cfg); err != nil {
		t.Fatal(err)
	}
	sel.Only[0] = "changed"
	if got := cfg.ModuleSelection.Only; !slices.Equal(got, []string{"image", "pdf"}) {
		t.Errorf("Only = %v, want a copy of the names", got)
	}

	both := types.ModuleSelection{Only: []string{"image"}, Except: []string{"pdf"}}
	if err := mono.WithModuleSelection(both)(mono.DefaultConfig()); !monoerrors.IsConfigurationError(err) {
		t.Errorf("Only and Except: err = %v, want a configuration error", err)
	}
}

// TestNewMonoApplication_ModuleSelectionNeedsReachableNATS: with an embedded
// server that does not listen, no other process could run the idle modules.
func TestNewMonoApplication_ModuleSelectionNeedsReachableNATS(t *testing.T) {
	_, err := mono.NewMonoApplication(
		mono.WithModuleSelection(types.ModuleSelection{Except: []string{"image"}}),
		mono.WithNATSDontListen(), mono.WithNATSInProcessConn())
	if !monoerrors.IsConfigurationError(err) || !strings.Contains(err.Error(), "WithNATSDontListen") {
		t.Fatalf("err = %v, want a configuration error naming WithNATSDontListen", err)
	}
}

func TestWithDeploymentFromEnv(t *testing.T) {
	tests := []struct {
		name      string
		env       map[string]string
		want      types.ModuleSelection
		stateless bool
		nats      *types.ExternalNATSConfig
		wantErr   bool
	}{
		{name: "nothing set"},
		{name: "empty values", env: map[string]string{"MONO_MODULES": "", "MONO_MODULES_EXCEPT": " ", "MONO_NATS_URL": ""}},
		{
			name: "only, with spaces and empty items",
			env:  map[string]string{"MONO_MODULES": " image , pdf,"},
			want: types.ModuleSelection{Only: []string{"image", "pdf"}},
		},
		{
			name: "except",
			env:  map[string]string{"MONO_MODULES_EXCEPT": "image"},
			want: types.ModuleSelection{Except: []string{"image"}},
		},
		{
			name: "NATS with user and TLS files",
			env: map[string]string{
				"MONO_NATS_URL": "tls://core-0:4222,tls://core-1:4222", "MONO_NATS_USER": "worker", "MONO_NATS_PASSWORD": "secret",
				"MONO_NATS_CA": "/tls/ca.pem", "MONO_NATS_CERT": "/tls/cert.pem", "MONO_NATS_KEY": "/tls/key.pem",
			},
			nats: &types.ExternalNATSConfig{
				URLs: []string{"tls://core-0:4222", "tls://core-1:4222"}, Username: "worker", Password: "secret",
				CAFile: "/tls/ca.pem", CertFile: "/tls/cert.pem", KeyFile: "/tls/key.pem",
			},
		},
		{
			name: "NATS with a creds file",
			env:  map[string]string{"MONO_NATS_URL": "nats://core:4222", "MONO_NATS_CREDS": "/etc/app.creds"},
			nats: &types.ExternalNATSConfig{URLs: []string{"nats://core:4222"}, CredsFile: "/etc/app.creds"},
		},
		{name: "credentials without a URL", env: map[string]string{"MONO_NATS_PASSWORD": "secret"}, wantErr: true},
		{name: "a CA without a URL", env: map[string]string{"MONO_MODULES": "image", "MONO_NATS_CA": "/tls/ca.pem"}, wantErr: true},
		{
			name:      "stateless worker",
			env:       map[string]string{"MONO_MODULES": "image", "MONO_NATS_STATELESS": "true"},
			want:      types.ModuleSelection{Only: []string{"image"}},
			stateless: true,
		},
		{name: "stateless off", env: map[string]string{"MONO_NATS_STATELESS": "false", "MONO_NATS_URL": "nats://core:4222"}, nats: &types.ExternalNATSConfig{URLs: []string{"nats://core:4222"}}},
		{name: "stateless with a URL", env: map[string]string{"MONO_NATS_STATELESS": "true", "MONO_NATS_URL": "nats://core:4222"}, wantErr: true},
		{name: "stateless is not a boolean", env: map[string]string{"MONO_NATS_STATELESS": "yes"}, wantErr: true},
		{name: "both selections", env: map[string]string{"MONO_MODULES": "image", "MONO_MODULES_EXCEPT": "pdf"}, wantErr: true},
		{name: "separators only in MONO_MODULES", env: map[string]string{"MONO_MODULES": ","}, wantErr: true},
		{name: "separators only in MONO_MODULES_EXCEPT", env: map[string]string{"MONO_MODULES_EXCEPT": ", ,"}, wantErr: true},
		{name: "separators only in MONO_NATS_URL", env: map[string]string{"MONO_NATS_URL": ","}, wantErr: true},
		{name: "unsupported URL", env: map[string]string{"MONO_NATS_URL": "http://u:secret@core"}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, name := range []string{
				"MONO_MODULES", "MONO_MODULES_EXCEPT", "MONO_NATS_URL", "MONO_NATS_CREDS", "MONO_NATS_USER",
				"MONO_NATS_PASSWORD", "MONO_NATS_CA", "MONO_NATS_CERT", "MONO_NATS_KEY", "MONO_NATS_STATELESS",
			} {
				t.Setenv(name, tt.env[name])
			}
			cfg := mono.DefaultConfig()
			err := mono.WithDeploymentFromEnv()(cfg)
			if tt.wantErr {
				if !monoerrors.IsConfigurationError(err) || strings.Contains(err.Error(), "secret") {
					t.Fatalf("err = %v, want a configuration error without the password", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := cfg.ModuleSelection; !slices.Equal(got.Only, tt.want.Only) || !slices.Equal(got.Except, tt.want.Except) {
				t.Errorf("ModuleSelection = %+v, want %+v", got, tt.want)
			}
			if got := cfg.NATSOptions.Stateless; got != tt.stateless {
				t.Errorf("Stateless = %v, want %v", got, tt.stateless)
			}
			got := cfg.DeploymentNATS
			if (got == nil) != (tt.nats == nil) {
				t.Fatalf("DeploymentNATS set = %v, want %v", got != nil, tt.nats != nil)
			}
			if got == nil {
				return
			}
			if !slices.Equal(got.URLs, tt.nats.URLs) || got.CredsFile != tt.nats.CredsFile || got.Username != tt.nats.Username ||
				got.Password != tt.nats.Password || got.CAFile != tt.nats.CAFile || got.CertFile != tt.nats.CertFile || got.KeyFile != tt.nats.KeyFile {
				t.Errorf("DeploymentNATS does not hold the values of the environment (URLs %v)", got.URLs)
			}
		})
	}
}

// TestWithDeploymentFromEnv_DropsEmbeddedServerOptions: the same main.go, with
// the options of its embedded server, becomes a client when MONO_NATS_URL is
// set. WithNATSExternalServer rejects these options instead.
func TestWithDeploymentFromEnv_DropsEmbeddedServerOptions(t *testing.T) {
	srv, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true, JetStream: true, StoreDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	go srv.Start()
	t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
	if !srv.ReadyForConnections(10 * time.Second) {
		t.Fatal("server not ready")
	}
	t.Setenv("MONO_NATS_URL", srv.ClientURL())

	app, err := mono.NewMonoApplication(
		mono.WithNATSPort(4222),
		mono.WithNATSClustering("core", "127.0.0.1", 6222, nil),
		mono.WithJetStreamStorageDir(t.TempDir()),
		mono.WithDeploymentFromEnv(),
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := srv.NumClients(); got == 0 {
		t.Error("the application did not connect to the server of MONO_NATS_URL")
	}
	if err := app.Stop(t.Context()); err != nil {
		t.Errorf("Stop: %v", err)
	}
}

// TestNewMonoApplication_StatelessNeedsCluster: a stateless server stores
// nothing, so it is rejected without a cluster that does.
func TestNewMonoApplication_StatelessNeedsCluster(t *testing.T) {
	stateless := mono.WithNATSStateless()
	tests := []struct {
		name    string
		opts    []mono.MonoFrameworkOption
		message string
	}{
		{"no cluster", []mono.MonoFrameworkOption{mono.WithJetStreamStorageDir(t.TempDir())}, "WithNATSClustering"},
		{"no routes", []mono.MonoFrameworkOption{mono.WithNATSClustering("c", "127.0.0.1", 16222, nil)}, "routes"},
		{"no listener", []mono.MonoFrameworkOption{
			mono.WithNATSClustering("c", "127.0.0.1", 16222, []string{"nats://127.0.0.1:1"}),
			mono.WithNATSDontListen(), mono.WithNATSInProcessConn(),
		}, "WithNATSDontListen"},
		{"external server", []mono.MonoFrameworkOption{mono.WithNATSExternalServer(types.ExternalNATSConfig{URLs: []string{"nats://127.0.0.1:1"}})}, "WithNATSStateless"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := mono.NewMonoApplication(append(tt.opts, stateless)...)
			if !monoerrors.IsConfigurationError(err) || !strings.Contains(err.Error(), tt.message) {
				t.Fatalf("err = %v, want a configuration error with %q", err, tt.message)
			}
		})
	}
}

package nats

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	monoerrors "github.com/go-monolith/mono/pkg/errors"
)

// TestNATSManager_Stateless: a stateless server has no JetStream storage, also
// when an option or the config file asks for it, and uses the JetStream of a
// server it has a route to.
func TestNATSManager_Stateless(t *testing.T) {
	storingPort, err := findAvailablePort()
	if err != nil {
		t.Fatal(err)
	}
	store := filepath.Join(t.TempDir(), "js")
	conf := filepath.Join(t.TempDir(), "nats.conf")
	if err := os.WriteFile(conf, []byte(fmt.Sprintf("jetstream { store_dir: %q }\n", store)), 0o600); err != nil {
		t.Fatal(err)
	}
	route := fmt.Sprintf("nats://127.0.0.1:%d", storingPort)
	for name, storage := range map[string]NATSOption{"option": WithJetStream(store), "config file": WithConfigFile(conf)} {
		t.Run(name, func(t *testing.T) {
			port, err := findAvailablePort()
			if err != nil {
				t.Fatal(err)
			}
			m, err := startClusterNode(t, 0, storage, WithClustering("c", "127.0.0.1", port, []string{route}), WithStateless())
			if err != nil {
				t.Fatal(err)
			}
			if m.server.JetStreamEnabled() {
				t.Error("the embedded server has JetStream storage")
			}
			if _, err := os.Stat(store); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("storage directory: %v, want none", err)
			}
			if _, err := m.JetStream(); err != nil {
				t.Errorf("JetStream client: %v", err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if h := m.JetStreamHealth(ctx); h == nil || h.Available || !h.Clustered || h.Message == "" {
				t.Errorf("health without a storing server = %+v, want not available with a reason", h)
			}
		})
	}
}

func TestNATSManager_StatelessNeedsCluster(t *testing.T) {
	if _, err := startClusterNode(t, 0, WithStateless()); !errors.Is(err, monoerrors.ErrInvalidConfiguration) {
		t.Errorf("err = %v, want ErrInvalidConfiguration", err)
	}
}

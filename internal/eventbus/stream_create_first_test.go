package eventbus

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/go-monolith/mono/internal/logger"
	"github.com/go-monolith/mono/pkg/types"
)

// createFirstJetStream records the stream writes and answers them with the
// given errors.
type createFirstJetStream struct {
	jetstream.JetStream
	createErr, updateErr error
	calls                []string
}

func (j *createFirstJetStream) CreateStream(context.Context, jetstream.StreamConfig) (jetstream.Stream, error) {
	j.calls = append(j.calls, "create")
	return nil, j.createErr
}

func (j *createFirstJetStream) CreateOrUpdateStream(context.Context, jetstream.StreamConfig) (jetstream.Stream, error) {
	j.calls = append(j.calls, "update")
	return nil, j.updateErr
}

// TestCreateOrUpdateStream_CreatesFirst: an update is sent only when the create
// was rejected, and its error is the one returned.
func TestCreateOrUpdateStream_CreatesFirst(t *testing.T) {
	rejected := errors.New("rejected update")
	tests := []struct {
		name                 string
		createErr, updateErr error
		want                 error
		calls                []string
	}{
		{"created", nil, nil, nil, []string{"create"}},
		{"exists with another configuration", jetstream.ErrStreamNameAlreadyInUse, nil, nil, []string{"create", "update"}},
		{"rejected", jetstream.ErrStreamNameAlreadyInUse, rejected, rejected, []string{"create", "update"}},
		{"unanswered", context.DeadlineExceeded, nil, context.DeadlineExceeded, []string{"create"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			js := &createFirstJetStream{createErr: tt.createErr, updateErr: tt.updateErr}
			_, err := (&NatsJetStream{js: js, logger: logger.NewDefaultLogger()}).CreateOrUpdateStream(context.Background(), types.StreamConfig{Name: "S", Subjects: []string{"s"}})
			if !errors.Is(err, tt.want) || !slices.Equal(js.calls, tt.calls) {
				t.Errorf("err = %v, calls = %v; want %v, %v", err, js.calls, tt.want, tt.calls)
			}
		})
	}
}

// TestCreateOrUpdateStream_ConcurrentInCluster: clients that create the same
// replicated streams at the same moment are all answered. With an update sent
// first, nats-server leaves some of the requests unanswered.
func TestCreateOrUpdateStream_ConcurrentInCluster(t *testing.T) {
	servers := startTestCluster(t, 3)
	const clients, streams = 5, 3
	var buses []*NatsJetStream
	for i := range clients {
		nc, err := nats.Connect(servers[i%len(servers)].ClientURL())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(nc.Close)
		js, err := jetstream.New(nc)
		if err != nil {
			t.Fatal(err)
		}
		buses = append(buses, &NatsJetStream{js: js, logger: logger.NewDefaultLogger()})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for i, bus := range buses {
		wg.Go(func() {
			for s := range streams {
				start := time.Now()
				_, err := bus.CreateOrUpdateStream(ctx, types.StreamConfig{
					Name: fmt.Sprintf("S%d", s), Subjects: []string{fmt.Sprintf("s.%d", s)}, Replicas: 3,
				})
				if err != nil {
					t.Errorf("client %d, stream %d: no answer after %s: %v", i, s, time.Since(start), err)
					return
				}
			}
		})
	}
	wg.Wait()
}

// startTestCluster starts n servers with JetStream and waits until the cluster
// has a leader and every server is current.
func startTestCluster(t *testing.T, n int) []*server.Server {
	t.Helper()
	first := &server.Options{ServerName: "n0", Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true}
	first.Cluster = server.ClusterOpts{Name: "c", Host: "127.0.0.1", Port: -1}
	// JetStream in a cluster needs a route; this one leads nowhere, and the
	// other servers connect to the first.
	first.Routes = []*url.URL{{Scheme: "nats", Host: "127.0.0.1:1"}}
	servers := []*server.Server{startClusterServer(t, first)}
	for i := 1; i < n; i++ {
		o := *first
		o.ServerName, o.StoreDir = fmt.Sprintf("n%d", i), t.TempDir()
		o.Port, o.Cluster = -1, server.ClusterOpts{Name: "c", Host: "127.0.0.1", Port: -1}
		o.Routes = []*url.URL{{Scheme: "nats", Host: servers[0].ClusterAddr().String()}}
		servers = append(servers, startClusterServer(t, &o))
	}
	deadline := time.Now().Add(40 * time.Second)
	for _, s := range servers {
		for !s.JetStreamIsCurrent() || len(s.JetStreamClusterPeers()) < n && s.JetStreamIsLeader() {
			if time.Now().After(deadline) {
				t.Fatalf("server %s: the JetStream cluster did not form", s.Name())
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	return servers
}

func startClusterServer(t *testing.T, o *server.Options) *server.Server {
	t.Helper()
	s, err := server.NewServer(o)
	if err != nil {
		t.Fatal(err)
	}
	go s.Start()
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
	if !s.ReadyForConnections(10 * time.Second) {
		t.Fatalf("server %s did not start", o.ServerName)
	}
	return s
}

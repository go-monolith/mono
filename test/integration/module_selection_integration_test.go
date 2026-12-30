//go:build integration
// +build integration

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/go-monolith/mono"
	"github.com/go-monolith/mono/middleware/requestid"
	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/helper"
	"github.com/go-monolith/mono/pkg/types"
)

// selectionEvent is the payload of the events of the module selection tests.
type selectionEvent struct{ ID int }

var (
	selectionOrderPlaced  = helper.EventDefinition[selectionEvent]("orders", "OrderPlaced", "v1")
	selectionItemReturned = helper.EventDefinition[selectionEvent]("orders", "ItemReturned", "v1")
)

// selectionModule is a module of an application that is run whole or split by
// a module selection.
type selectionModule struct {
	testModule
	deps     map[string]mono.ServiceContainer
	consumes func(mono.EventRegistry) error
	emits    []types.BaseEventDefinition
}

func newSelectionModule(name string, deps ...string) *selectionModule {
	return &selectionModule{testModule: testModule{name: name, dependencies: deps}, deps: map[string]mono.ServiceContainer{}}
}

func (m *selectionModule) SetDependencyServiceContainer(name string, c mono.ServiceContainer) {
	m.deps[name] = c
}

func (m *selectionModule) RegisterEventConsumers(r mono.EventRegistry) error {
	if m.consumes == nil {
		return nil
	}
	return m.consumes(r)
}

func (m *selectionModule) EmitEvents() []types.BaseEventDefinition { return m.emits }

// selectionShop is one process of the test application: all its modules, as
// its main.go registers them in every process.
//
//	orders --request-reply--> image --request-reply--> users
//	image  --channel service--> thumbs
//	orders --OrderPlaced (stream)--> image
//	orders --queue group--> image, and a cron service in image
//
// The request ID middleware and the echo plugin run in every process.
type selectionShop struct {
	app                          mono.MonoApplication
	users, thumbs, image, orders *selectionModule
	plugin                       *echoServicePlugin
	events, jobs, ticks          atomic.Int64
	userRequestID, requestID     atomic.Value // the request ID seen by users and by image
}

func newSelectionShop(t *testing.T, opts ...mono.MonoFrameworkOption) *selectionShop {
	t.Helper()
	s := &selectionShop{
		users: newSelectionModule("users"), thumbs: newSelectionModule("thumbs"),
		image: newSelectionModule("image", "users", "thumbs"), orders: newSelectionModule("orders", "image"),
	}
	s.users.registerServicesFunc = func(c mono.ServiceContainer) error {
		return c.RegisterRequestReplyService("name", func(ctx context.Context, req *mono.Msg) ([]byte, error) {
			s.userRequestID.Store(requestid.GetRequestID(ctx))
			return append([]byte("user "), req.Data...), nil
		})
	}
	in, out := make(chan *mono.Msg, 1), make(chan *mono.Msg, 1)
	s.thumbs.registerServicesFunc = func(c mono.ServiceContainer) error {
		return c.RegisterChannelService("render", in, out)
	}
	s.thumbs.startFunc = func(context.Context) error {
		go func() {
			for msg := range in {
				msg.Data = append([]byte("thumb of "), msg.Data...)
				out <- msg
			}
		}()
		return nil
	}
	s.image.registerServicesFunc = func(c mono.ServiceContainer) error {
		return errors.Join(
			c.RegisterRequestReplyService("resize", s.resize),
			c.RegisterQueueGroupService("warm", mono.QGHP{QueueGroup: "warmers", Handler: func(context.Context, *mono.Msg) error {
				s.jobs.Add(1)
				return nil
			}}),
			c.RegisterCronService("clean", mono.CronServiceConfig{Schedule: "@every 1s"}, func(context.Context, *mono.Msg) error {
				s.ticks.Add(1)
				return nil
			}),
		)
	}
	s.image.consumes = func(r mono.EventRegistry) error {
		return helper.RegisterTypedEventStreamConsumer(r, selectionOrderPlaced, mono.StreamConsumerConfig{
			Stream: mono.StreamConfig{Name: "SELECTION_ORDERS"},
			Fetch:  mono.FetchConfig{BatchSize: 10, Timeout: time.Second},
		}, func(_ context.Context, _ []selectionEvent, msgs []*mono.Msg) error {
			for _, msg := range msgs {
				s.events.Add(1)
				if err := msg.Ack(); err != nil {
					return err
				}
			}
			return nil
		}, s.image)
	}
	s.orders.emits = []types.BaseEventDefinition{selectionOrderPlaced.ToBase()}

	app, err := mono.NewMonoApplication(opts...)
	if err != nil {
		t.Fatal(err)
	}
	s.app = app
	s.plugin = &echoServicePlugin{jobs: make(chan string, 1)}
	if err := app.RegisterPlugin(s.plugin, "echo"); err != nil {
		t.Fatal(err)
	}
	requestIDs, err := requestid.New()
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range []mono.Module{requestIDs, s.orders, s.image, s.thumbs, s.users} {
		if err := app.Register(m); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

// resize is the service of image: it asks users over NATS and thumbs over its
// channel service.
func (s *selectionShop) resize(ctx context.Context, req *mono.Msg) ([]byte, error) {
	s.requestID.Store(requestid.GetRequestID(ctx))
	name, err := s.image.deps["users"].GetRequestReplyService("name")
	if err != nil {
		return nil, err
	}
	user, err := name.Call(ctx, req.Data)
	if err != nil {
		return nil, err
	}
	in, out, err := s.image.deps["thumbs"].GetChannelService("render", "image")
	if err != nil {
		return nil, err
	}
	in <- &mono.Msg{Data: user.Data}
	select {
	case thumb := <-out:
		return thumb.Data, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// started returns the names of the modules whose Start ran.
func (s *selectionShop) started() string {
	var names []string
	for _, m := range []*selectionModule{s.users, s.thumbs, s.image, s.orders} {
		if m.wasStarted() {
			names = append(names, m.name)
		}
	}
	return strings.Join(names, ",")
}

// TestIntegration_ModuleSelection_TwoAppsOnOneNATS splits one application over
// two processes on the NATS server of the first: calls, a queue group, a stream
// event and a cron service work across them, and each module runs once.
func TestIntegration_ModuleSelection_TwoAppsOnOneNATS(t *testing.T) {
	port := freePort(t)
	var coreLogs, workerLogs syncBuffer
	core := newSelectionShop(t,
		mono.WithNATSPort(port), mono.WithJetStreamStorageDir(t.TempDir()), mono.WithLogOutput(&coreLogs),
		mono.WithModuleSelection(types.ModuleSelection{Except: []string{"image", "thumbs"}}))
	startWorkerPoolApp(t, core.app)

	// The worker keeps the options of the same main.go and differs in its
	// environment only.
	t.Setenv("MONO_MODULES", "image,thumbs")
	t.Setenv("MONO_NATS_URL", fmt.Sprintf("nats://127.0.0.1:%d", port))
	worker := newSelectionShop(t,
		mono.WithNATSPort(port), mono.WithJetStreamStorageDir(t.TempDir()), mono.WithLogOutput(&workerLogs),
		mono.WithDeploymentFromEnv())
	startWorkerPoolApp(t, worker.app)

	if got := core.started(); got != "users,orders" {
		t.Errorf("core started %s, want users,orders", got)
	}
	if got := worker.started(); got != "thumbs,image" {
		t.Errorf("worker started %s, want thumbs,image", got)
	}
	for name, idle := range map[string]bool{"users": false, "orders": false, "image": true, "thumbs": true} {
		if got := core.app.Health(t.Context()).Modules[name].Idle; got != idle {
			t.Errorf("core: %s idle = %v, want %v", name, got, idle)
		}
		if got := worker.app.Health(t.Context()).Modules[name].Idle; got == idle {
			t.Errorf("worker: %s idle = %v, want %v", name, got, !idle)
		}
	}

	// orders (core) -> image (worker) -> users (core), and thumbs (worker).
	resize, err := core.orders.deps["image"].GetRequestReplyService("resize")
	if err != nil {
		t.Fatal(err)
	}
	warm, err := core.orders.deps["image"].GetQueueGroupService("warm")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	const n = 20
	for i := range n {
		reply, err := resize.Call(ctx, []byte("7"))
		if err != nil || string(reply.Data) != "thumb of user 7" {
			t.Fatalf("call %d = %v, %v", i, reply, err)
		}
		if err := warm.Send(ctx, []byte("job")); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
		if err := selectionOrderPlaced.Publish(core.orders.eventBus, selectionEvent{ID: i}, nil); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	// The middleware runs in both processes: the ID that image got travels on
	// with its call to users. So does the plugin.
	if got, want := core.userRequestID.Load(), worker.requestID.Load(); want == "" || got != want {
		t.Errorf("request ID in users = %q, want the one of image, %q", got, want)
	}
	for name, shop := range map[string]*selectionShop{"core": core, "worker": worker} {
		if reply, err := pluginEcho.Call(ctx, shop.plugin.Container(), pluginEchoReq{Msg: name}); err != nil || reply.Msg != "echo: "+name {
			t.Errorf("plugin called from %s = %+v, %v", name, reply, err)
		}
	}
	waitFor(t, 20*time.Second, func() bool {
		return worker.events.Load() == n && worker.jobs.Load() == n && worker.ticks.Load() > 0
	})
	if e, j, c := core.events.Load(), core.jobs.Load(), core.ticks.Load(); e+j+c != 0 {
		t.Errorf("the idle image of core handled %d events, %d jobs and %d cron ticks", e, j, c)
	}
	for name, logs := range map[string]*syncBuffer{"core": &coreLogs, "worker": &workerLogs} {
		if got := logs.String(); strings.Contains(got, "level=ERROR") || strings.Contains(got, "level=WARN") {
			t.Errorf("%s logged a warning or an error:\n%s", name, got)
		}
	}
}

// TestIntegration_ModuleSelection_ChannelServiceSplit: image uses the channel
// service of thumbs, so neither starts without the other.
func TestIntegration_ModuleSelection_ChannelServiceSplit(t *testing.T) {
	tests := []struct {
		name string
		sel  types.ModuleSelection
	}{
		{"consumer alone", types.ModuleSelection{Only: []string{"image"}}},
		{"provider alone", types.ModuleSelection{Only: []string{"thumbs"}}},
		{"consumer left out", types.ModuleSelection{Except: []string{"image"}}},
		{"provider left out", types.ModuleSelection{Except: []string{"thumbs"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			shop := newSelectionShop(t,
				mono.WithNATSPort(freePort(t)), mono.WithJetStreamStorageDir(t.TempDir()),
				mono.WithCustomLogger(&noOpsLogger{}), mono.WithModuleSelection(tt.sel))
			err := shop.app.Start(t.Context())
			if !errors.Is(err, monoerrors.ErrChannelServiceSplit) || !strings.Contains(err.Error(), "thumbs/render") {
				t.Errorf("Start = %v, want ErrChannelServiceSplit naming thumbs/render", err)
			}
			if got := shop.started(); got != "" {
				t.Errorf("started %s, want nothing", got)
			}
			if err := shop.app.Stop(context.Background()); err != nil {
				t.Errorf("Stop: %v", err)
			}
		})
	}
}

// selectionConsumer is a module that consumes one event from a stream it shares
// with another module, and tells its own messages from the other's.
type selectionConsumer struct {
	*selectionModule
	own, foreign atomic.Int64
}

func newSelectionConsumer(name string, def types.EventDefinition[selectionEvent], maxMsgs int64) *selectionConsumer {
	c := &selectionConsumer{selectionModule: newSelectionModule(name)}
	c.consumes = func(r mono.EventRegistry) error {
		return helper.RegisterTypedEventStreamConsumer(r, def, mono.StreamConsumerConfig{
			Stream: mono.StreamConfig{Name: "SELECTION_SHARED", MaxMsgs: maxMsgs},
			Fetch:  mono.FetchConfig{BatchSize: 10, Timeout: time.Second},
		}, func(_ context.Context, _ []selectionEvent, msgs []*mono.Msg) error {
			for _, msg := range msgs {
				if msg.Subject == def.Subject {
					c.own.Add(1)
				} else {
					c.foreign.Add(1)
				}
				if err := msg.Ack(); err != nil {
					return err
				}
			}
			return nil
		}, c)
	}
	return c
}

// TestIntegration_ModuleSelection_SharedStream: two modules that share a stream
// run in two processes. Each process knows both registrations, so the stream
// keeps both subjects and the same settings whichever starts last, and each
// module gets its own events only. Registering a module in one process alone
// would leave the stream with the subject of the process started last.
func TestIntegration_ModuleSelection_SharedStream(t *testing.T) {
	port := freePort(t)
	start := func(sel types.ModuleSelection, opts ...mono.MonoFrameworkOption) (mono.MonoApplication, *selectionConsumer, *selectionConsumer) {
		t.Helper()
		billing := newSelectionConsumer("billing", selectionOrderPlaced, 1000)
		reports := newSelectionConsumer("reports", selectionItemReturned, 5000)
		orders := newSelectionModule("orders")
		orders.emits = []types.BaseEventDefinition{selectionOrderPlaced.ToBase(), selectionItemReturned.ToBase()}
		app, err := mono.NewMonoApplication(append(opts, mono.WithModuleSelection(sel), mono.WithCustomLogger(&noOpsLogger{}))...)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range []mono.Module{orders, billing, reports} {
			if err := app.Register(m); err != nil {
				t.Fatal(err)
			}
		}
		startWorkerPoolApp(t, app)
		return app, billing, reports
	}
	core, billing, idleReports := start(types.ModuleSelection{Except: []string{"reports"}},
		mono.WithNATSPort(port), mono.WithJetStreamStorageDir(t.TempDir()))
	js, err := core.EventBus("orders").EventStream()
	if err != nil {
		t.Fatal(err)
	}
	config := func() string {
		stream, err := js.Stream(t.Context(), "SELECTION_SHARED")
		if err != nil {
			t.Fatal(err)
		}
		cfg := stream.CachedInfo().Config
		out, err := json.Marshal([]any{cfg.Subjects, cfg.MaxMsgs})
		if err != nil {
			t.Fatal(err)
		}
		return string(out)
	}
	before := config()
	_, idleBilling, reports := start(types.ModuleSelection{Only: []string{"reports"}},
		mono.WithNATSExternalServer(types.ExternalNATSConfig{URLs: []string{fmt.Sprintf("nats://127.0.0.1:%d", port)}}))
	after := config()
	if before != after || !strings.Contains(after, selectionOrderPlaced.Subject) || !strings.Contains(after, selectionItemReturned.Subject) {
		t.Errorf("stream after the first process %s, after the second %s; want both subjects in both", before, after)
	}

	const n = 50
	bus := core.EventBus("orders")
	for i := range n {
		if err := errors.Join(selectionOrderPlaced.Publish(bus, selectionEvent{ID: i}, nil), selectionItemReturned.Publish(bus, selectionEvent{ID: i}, nil)); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 20*time.Second, func() bool { return billing.own.Load() == n && reports.own.Load() == n })
	for name, c := range map[string]*selectionConsumer{"billing": billing, "reports": reports} {
		if got := c.foreign.Load(); got != 0 {
			t.Errorf("%s got %d events of the other module", name, got)
		}
	}
	if got := idleReports.own.Load() + idleBilling.own.Load(); got != 0 {
		t.Errorf("idle modules handled %d events", got)
	}
}

// TestIntegration_ModuleSelection_LateProcessOfAnEarlierVersion: the second
// version adds an event to a stream that only workers consume. A worker of the
// first version that starts late writes the stream without it. The next main
// application of the second version adds it again, although the consumers are
// idle there; it does not before a worker of its version has run.
func TestIntegration_ModuleSelection_LateProcessOfAnEarlierVersion(t *testing.T) {
	port := freePort(t)
	external := mono.WithNATSExternalServer(types.ExternalNATSConfig{URLs: []string{fmt.Sprintf("nats://127.0.0.1:%d", port)}})
	workers := []string{"billing", "reports"}
	start := func(version int, worker bool, opts ...mono.MonoFrameworkOption) (mono.MonoApplication, *selectionConsumer, *selectionConsumer) {
		t.Helper()
		billing := newSelectionConsumer("billing", selectionOrderPlaced, 1000)
		reports := newSelectionConsumer("reports", selectionItemReturned, 1000)
		orders := newSelectionModule("orders")
		orders.emits = []types.BaseEventDefinition{selectionOrderPlaced.ToBase()}
		modules := []mono.Module{orders, billing}
		sel := types.ModuleSelection{Except: workers[:version]}
		if worker {
			sel = types.ModuleSelection{Only: workers[:version]}
		}
		if version == 2 {
			orders.emits = append(orders.emits, selectionItemReturned.ToBase())
			modules = append(modules, reports)
		}
		app, err := mono.NewMonoApplication(append(opts, mono.WithModuleSelection(sel), mono.WithCustomLogger(&noOpsLogger{}))...)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range modules {
			if err := app.Register(m); err != nil {
				t.Fatal(err)
			}
		}
		startWorkerPoolApp(t, app)
		return app, billing, reports
	}
	core, _, _ := start(1, false, mono.WithNATSPort(port), mono.WithJetStreamStorageDir(t.TempDir()))
	js, err := core.EventBus("orders").EventStream()
	if err != nil {
		t.Fatal(err)
	}
	wantAdded := func(when string, want bool) {
		t.Helper()
		stream, err := js.Stream(t.Context(), "SELECTION_SHARED")
		if err != nil {
			t.Fatal(err)
		}
		if subjects := stream.CachedInfo().Config.Subjects; slices.Contains(subjects, selectionItemReturned.Subject) != want {
			t.Fatalf("%s: subjects = %v, want the added one: %v", when, subjects, want)
		}
	}
	_, oldBilling, _ := start(1, true, external)
	start(2, false, external)
	wantAdded("main application upgraded before the workers", false)
	_, billing, reports := start(2, true, external)
	wantAdded("worker of the second version", true)
	_, lateBilling, _ := start(1, true, external)
	wantAdded("late worker of the first version", false)
	main, _, _ := start(2, false, external)
	wantAdded("next main application of the second version", true)

	const n = 20
	bus := main.EventBus("orders")
	for i := range n {
		if err := errors.Join(selectionOrderPlaced.Publish(bus, selectionEvent{ID: i}, nil), selectionItemReturned.Publish(bus, selectionEvent{ID: i}, nil)); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 20*time.Second, func() bool {
		return oldBilling.own.Load()+billing.own.Load()+lateBilling.own.Load() == n && reports.own.Load() == n
	})
	if got := oldBilling.foreign.Load() + billing.foreign.Load() + lateBilling.foreign.Load() + reports.foreign.Load(); got != 0 {
		t.Errorf("%d events reached the consumer of another event", got)
	}
}

// TestIntegration_ModuleSelection_ClientTLS: the main application requires a
// client certificate, and the worker presents one from the environment.
func TestIntegration_ModuleSelection_ClientTLS(t *testing.T) {
	dir := t.TempDir()
	clientCA := newRouteCA(t, dir, "client-ca")
	listenerCert, listenerKey := clientCA.issue(t, dir, "listener")
	clientCert, clientKey := clientCA.issue(t, dir, "client")
	port := freePort(t)
	core := newSelectionShop(t,
		mono.WithNATSPort(port), mono.WithJetStreamStorageDir(t.TempDir()), mono.WithCustomLogger(&noOpsLogger{}),
		mono.WithNATSClientTLS(types.ClientTLSConfig{CertFile: listenerCert, KeyFile: listenerKey, ClientCAFile: clientCA.file}),
		mono.WithModuleSelection(types.ModuleSelection{Except: []string{"image", "thumbs"}}))
	startWorkerPoolApp(t, core.app)

	t.Setenv("MONO_MODULES", "image,thumbs")
	t.Setenv("MONO_NATS_URL", fmt.Sprintf("tls://127.0.0.1:%d", port))
	t.Setenv("MONO_NATS_CA", clientCA.file)
	if app, err := mono.NewMonoApplication(mono.WithDeploymentFromEnv(), mono.WithCustomLogger(&noOpsLogger{}), mono.WithStartupReadyTimeout(2*time.Second)); err == nil {
		t.Error("a worker without a client certificate connected")
		if err := app.Stop(context.Background()); err != nil {
			t.Errorf("Stop: %v", err)
		}
	}
	t.Setenv("MONO_NATS_CERT", clientCert)
	t.Setenv("MONO_NATS_KEY", clientKey)
	worker := newSelectionShop(t, mono.WithDeploymentFromEnv(), mono.WithCustomLogger(&noOpsLogger{}))
	startWorkerPoolApp(t, worker.app)

	resize, err := core.orders.deps["image"].GetRequestReplyService("resize")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if reply, err := resize.Call(ctx, []byte("7")); err != nil || string(reply.Data) != "thumb of user 7" {
		t.Fatalf("call = %v, %v", reply, err)
	}
}

// TestIntegration_DeploymentFromEnv_Creds: an application takes its NATS server,
// a .creds file and the CA from the environment.
func TestIntegration_DeploymentFromEnv_Creds(t *testing.T) {
	ext := startExternalNATS(t)
	t.Setenv("MONO_NATS_URL", ext.tlsURL)
	t.Setenv("MONO_NATS_CREDS", ext.creds)
	t.Setenv("MONO_NATS_CA", ext.caFile)
	app, err := mono.NewMonoApplication(mono.WithNATSPort(4222), mono.WithDeploymentFromEnv(), mono.WithCustomLogger(&noOpsLogger{}))
	if err != nil {
		t.Fatal(err)
	}
	runSmoke(t, app)
}

// statelessCluster is the test application as a cluster of three storing
// processes, which run everything but image and thumbs.
type statelessCluster struct {
	specs  []clusterSpec
	routes []string
	core   []*selectionShop
}

// options returns the options every process of the cluster has in common: those
// of its main.go.
func (c *statelessCluster) options(spec clusterSpec, storeDir string) []mono.MonoFrameworkOption {
	return []mono.MonoFrameworkOption{
		mono.WithNATSPort(spec.clientPort),
		mono.WithNATSServerName(spec.name),
		mono.WithNATSClustering("selection", "127.0.0.1", spec.clusterPort, c.routes),
		mono.WithJetStreamStorageDir(storeDir),
		mono.WithJetStreamDefaultReplicas(3),
		mono.WithCustomLogger(&noOpsLogger{}),
	}
}

func (c *statelessCluster) start(t *testing.T) {
	t.Helper()
	var wg sync.WaitGroup
	errs := make([]error, len(c.specs))
	for i, spec := range c.specs {
		shop := newSelectionShop(t, append(c.options(spec, t.TempDir()),
			mono.WithModuleSelection(types.ModuleSelection{Except: []string{"image", "thumbs"}}))...)
		c.core = append(c.core, shop)
		wg.Go(func() { errs[i] = shop.app.Start(t.Context()) })
		t.Cleanup(func() {
			if err := shop.app.Stop(context.Background()); err != nil {
				t.Errorf("Stop: %v", err)
			}
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
}

// worker returns a stateless process for image and thumbs. It has the options
// of the others and differs in its environment only.
func (c *statelessCluster) worker(t *testing.T, name string) (shop *selectionShop, storeDir string) {
	t.Helper()
	t.Setenv("MONO_MODULES", "image,thumbs")
	t.Setenv("MONO_NATS_STATELESS", "true")
	storeDir = filepath.Join(t.TempDir(), "js")
	spec := clusterSpec{name: name, clientPort: freePort(t), clusterPort: freePort(t)}
	return newSelectionShop(t, append(c.options(spec, storeDir), mono.WithDeploymentFromEnv())...), storeDir
}

// TestIntegration_ModuleSelection_StatelessWorkers: four stateless workers join
// a cluster of three and leave it again. The first one starts before the
// cluster and waits for it. Calls, stream events and a cron service work on the
// workers, and JetStream keeps its three voting servers: a server that joined
// with storage would still count after it left, and the three that remain would
// be no majority of seven.
func TestIntegration_ModuleSelection_StatelessWorkers(t *testing.T) {
	c := &statelessCluster{}
	c.specs, c.routes = newClusterSpecs(t, 3)

	first, storeDir := c.worker(t, "worker-0")
	firstStarted := make(chan error, 1)
	go func() { firstStarted <- first.app.Start(t.Context()) }()
	select {
	case err := <-firstStarted:
		t.Fatalf("Start of the worker returned %v before the cluster was there", err)
	case <-time.After(time.Second):
	}
	c.start(t)
	if err := <-firstStarted; err != nil {
		t.Fatalf("Start of the worker: %v", err)
	}

	workers := []*selectionShop{first}
	for i := 1; i < 4; i++ {
		w, _ := c.worker(t, fmt.Sprintf("worker-%d", i))
		if err := w.app.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		workers = append(workers, w)
	}
	if h := first.app.Health(t.Context()).JetStream; h == nil || !h.Available || !h.Clustered {
		t.Errorf("health of a worker: JetStream = %+v, want the cluster's", h)
	}
	if _, err := os.Stat(storeDir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("storage directory of a worker: %v, want none", err)
	}

	resize, err := c.core[0].orders.deps["image"].GetRequestReplyService("resize")
	if err != nil {
		t.Fatal(err)
	}
	const n = 40
	for i := range n {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		reply, err := resize.Call(ctx, []byte("7"))
		cancel()
		if err != nil || string(reply.Data) != "thumb of user 7" {
			t.Fatalf("call %d = %v, %v", i, reply, err)
		}
		if err := selectionOrderPlaced.Publish(c.core[i%3].orders.eventBus, selectionEvent{ID: i}, nil); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	waitFor(t, 30*time.Second, func() bool {
		var events, ticks int64
		for _, w := range workers {
			events += w.events.Load()
			ticks += w.ticks.Load()
		}
		return events >= n && ticks > 0
	})

	for _, w := range workers {
		if err := w.app.Stop(context.Background()); err != nil {
			t.Errorf("Stop of a worker: %v", err)
		}
	}
	for i, core := range c.core {
		if h := core.app.Health(t.Context()).JetStream; h == nil || !h.Available || h.ClusterSize != 3 {
			t.Errorf("server %d after the workers left: JetStream = %+v, want available with 3 servers", i, h)
		}
	}
	// A write that needs the majority of the whole cluster, not of one stream.
	js := clusterJS(t, c.specs[0].clientPort)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "AFTER", Subjects: []string{"after"}, Replicas: 3}); err != nil {
		t.Errorf("create a stream after the workers left: %v", err)
	}
	next, _ := c.worker(t, "worker-next")
	startWorkerPoolApp(t, next.app)
}

// TestIntegration_ModuleSelection_EveryServerStateless: without a server that
// stores data the start fails, and says why.
func TestIntegration_ModuleSelection_EveryServerStateless(t *testing.T) {
	c := &statelessCluster{}
	c.specs, c.routes = newClusterSpecs(t, 2)
	var wg sync.WaitGroup
	errs := make([]error, len(c.specs))
	for i, spec := range c.specs {
		shop := newSelectionShop(t, append(c.options(spec, t.TempDir()), mono.WithNATSStateless(), mono.WithJetStreamReadyTimeout(3*time.Second))...)
		wg.Go(func() { errs[i] = errors.Join(shop.app.Start(t.Context()), shop.app.Stop(context.Background())) })
	}
	wg.Wait()
	for i, err := range errs {
		if err == nil || !strings.Contains(err.Error(), "not every application is stateless") {
			t.Errorf("server %d: Start = %v, want an error that explains the missing storage", i, err)
		}
	}
}

// TestIntegration_ModuleSelection_StatelessWithSingleMain: one storing server
// cannot form a JetStream cluster, so the start of a stateless worker next to
// it fails, and points to the client connection.
func TestIntegration_ModuleSelection_StatelessWithSingleMain(t *testing.T) {
	c := &statelessCluster{}
	c.specs, c.routes = newClusterSpecs(t, 1)
	ready := mono.WithJetStreamReadyTimeout(5 * time.Second)
	main := newSelectionShop(t, append(c.options(c.specs[0], t.TempDir()), ready)...)
	spec := clusterSpec{name: "worker", clientPort: freePort(t), clusterPort: freePort(t)}
	worker := newSelectionShop(t, append(c.options(spec, t.TempDir()), mono.WithNATSStateless(), ready)...)
	var wg sync.WaitGroup
	var mainErr, workerErr error
	wg.Go(func() { mainErr = main.app.Start(t.Context()) })
	wg.Go(func() { workerErr = worker.app.Start(t.Context()) })
	wg.Wait()
	if err := errors.Join(worker.app.Stop(context.Background()), main.app.Stop(context.Background())); err != nil {
		t.Errorf("Stop: %v", err)
	}
	if mainErr == nil {
		t.Error("the single main application started as a cluster of one")
	}
	if workerErr == nil || !strings.Contains(workerErr.Error(), "a single main application cannot form a JetStream cluster") ||
		!strings.Contains(workerErr.Error(), "MONO_NATS_URL") {
		t.Errorf("Start of the worker = %v, want an error that names the single main application and MONO_NATS_URL", workerErr)
	}
}

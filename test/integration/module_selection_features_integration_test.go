//go:build integration
// +build integration

package integration_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/go-monolith/mono"
	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/helper"
	"github.com/go-monolith/mono/pkg/types"
	fsjetstream "github.com/go-monolith/mono/plugin/fs-jetstream"
)

// The services of the module media, which only the workers run, and an event
// that shares a stream with one of them and is consumed by a main application.
var (
	featureLedger  = helper.StreamConsumerService[selectionEvent]("media", "ledger")  // pinned
	featureRemind  = helper.StreamConsumerService[selectionEvent]("media", "remind")  // delayed publish
	featureFragile = helper.StreamConsumerService[selectionEvent]("media", "fragile") // dead letters
	featureArchive = helper.StreamConsumerService[selectionEvent]("media", "archive") // atomic batch
	featureBooked  = helper.EventDefinition[selectionEvent]("orders", "OrderBooked", "v1")
)

// featureCall is one message that a handler received.
type featureCall struct {
	process string
	id      int
	at      time.Time
}

// featureRun records what the handlers of all processes receive.
type featureRun struct {
	mu       sync.Mutex
	calls    map[string][]featureCall
	active   map[string]int // ledger handlers running, by process
	overlaps int            // ledger handlers that ran while another one did
}

func (r *featureRun) add(process, name string, id int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls[name] = append(r.calls[name], featureCall{process, id, time.Now()})
}

// of returns the calls of a handler for one message.
func (r *featureRun) of(name string, id int) []featureCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	var calls []featureCall
	for _, c := range r.calls[name] {
		if c.id == id {
			calls = append(calls, c)
		}
	}
	return calls
}

func (r *featureRun) all(name string) []featureCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls[name])
}

// ledger records a call of the pinned service, and whether another one runs.
func (r *featureRun) ledger(process string, id int) {
	r.mu.Lock()
	if len(r.active) > 0 {
		r.overlaps++
	}
	r.active[process]++
	r.mu.Unlock()
	time.Sleep(20 * time.Millisecond)
	r.add(process, "ledger", id)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.active[process]--; r.active[process] == 0 {
		delete(r.active, process)
	}
}

// featureApp is one process of an application whose modules use the JetStream
// features that keep state of their own.
type featureApp struct {
	name   string
	app    mono.MonoApplication
	orders *selectionModule
	files  *fsjetstream.PluginModule
}

func newFeatureApp(t *testing.T, run *featureRun, name string, replicas int, opts ...mono.MonoFrameworkOption) *featureApp {
	t.Helper()
	a := &featureApp{name: name, orders: newSelectionModule("orders", "media")}
	media, reports := newSelectionModule("media"), newSelectionModule("reports")

	// handler acknowledges everything it receives.
	handler := func(service string) types.TypedStreamConsumerHandler[selectionEvent] {
		return func(_ context.Context, items []selectionEvent, msgs []*mono.Msg) error {
			for i, msg := range msgs {
				if service == "ledger" {
					run.ledger(name, items[i].ID)
				} else {
					run.add(name, service, items[i].ID)
				}
				if err := msg.Ack(); err != nil {
					return err
				}
			}
			return nil
		}
	}
	config := func(stream string) mono.StreamConsumerConfig {
		return mono.StreamConsumerConfig{
			Stream:   mono.StreamConfig{Name: stream, Retention: mono.WorkQueuePolicy},
			Consumer: mono.ConsumerConfig{AckWait: 5 * time.Second, MaxDeliver: 5},
			Fetch:    mono.FetchConfig{BatchSize: 5, Timeout: time.Second},
		}
	}
	media.registerServicesFunc = func(c mono.ServiceContainer) error {
		ledger := config("FEATURE_LEDGER")
		ledger.Delivery, ledger.Fetch.BatchSize, ledger.Consumer.PinnedTTL = types.DeliveryPinned, 1, 10*time.Second
		remind := config("FEATURE_REMIND")
		remind.DelayedPublish = true
		fragile := config("FEATURE_FRAGILE")
		fragile.Consumer.AckWait, fragile.Consumer.MaxDeliver = 2*time.Second, 2
		fragile.DeadLetter = &types.DeadLetterConfig{}
		archive := config("FEATURE_BATCH")
		archive.Stream.Retention, archive.Stream.AllowAtomicPublish = mono.LimitsPolicy, true
		return errors.Join(
			featureLedger.Register(c, ledger, handler("ledger")),
			featureRemind.Register(c, remind, handler("remind")),
			featureArchive.Register(c, archive, handler("archive")),
			featureFragile.Register(c, fragile, func(_ context.Context, items []selectionEvent, _ []*mono.Msg) error {
				for _, item := range items {
					run.add(name, "fragile", item.ID)
				}
				return errors.New("cannot be handled")
			}),
		)
	}
	reports.consumes = func(r mono.EventRegistry) error {
		booked := config("FEATURE_BATCH")
		booked.Stream.Retention, booked.Stream.AllowAtomicPublish = mono.LimitsPolicy, true
		return helper.RegisterTypedEventStreamConsumer(r, featureBooked, booked, types.TypedEventStreamConsumerHandler[selectionEvent](handler("booked")), reports)
	}
	a.orders.emits = []types.BaseEventDefinition{featureBooked.ToBase()}

	var err error
	if a.app, err = mono.NewMonoApplication(append(opts, mono.WithCustomLogger(&noOpsLogger{}))...); err != nil {
		t.Fatal(err)
	}
	if a.files, err = fsjetstream.New(fsjetstream.Config{Buckets: []fsjetstream.BucketConfig{{Name: "feature-files", Replicas: replicas}}}); err != nil {
		t.Fatal(err)
	}
	if err := a.app.RegisterPlugin(a.files, "files"); err != nil {
		t.Fatal(err)
	}
	for _, m := range []mono.Module{a.orders, reports, media} {
		if err := a.app.Register(m); err != nil {
			t.Fatal(err)
		}
	}
	return a
}

func (a *featureApp) stop(t *testing.T) {
	t.Helper()
	if err := a.app.Stop(context.Background()); err != nil {
		t.Errorf("Stop of %s: %v", a.name, err)
	}
}

// featureSetup is the main applications of a test and how a worker reaches
// their NATS server.
type featureSetup struct {
	run    *featureRun
	mains  []*featureApp
	js     jetstream.JetStream
	worker func(t *testing.T, name string) *featureApp
}

// media returns the container with which a main application calls the workers.
func (s *featureSetup) media(main int) mono.ServiceContainer {
	return s.mains[main%len(s.mains)].orders.deps["media"]
}

// start starts a worker and stops it at the end of the test.
func (s *featureSetup) start(t *testing.T, name string) *featureApp {
	t.Helper()
	w := s.worker(t, name)
	if err := w.app.Start(t.Context()); err != nil {
		t.Fatalf("Start of %s: %v", name, err)
	}
	t.Cleanup(func() { _ = w.app.Stop(context.Background()) })
	return w
}

func newFeatureSetup(t *testing.T, stateless bool) *featureSetup {
	t.Helper()
	s := &featureSetup{run: &featureRun{calls: map[string][]featureCall{}, active: map[string]int{}}}
	except := mono.WithModuleSelection(types.ModuleSelection{Except: []string{"media"}})
	only := types.ModuleSelection{Only: []string{"media"}}
	n, port := 1, 0
	if stateless {
		n = 3
		c := &statelessCluster{}
		c.specs, c.routes = newClusterSpecs(t, n)
		port = c.specs[0].clientPort
		for _, spec := range c.specs {
			s.mains = append(s.mains, newFeatureApp(t, s.run, spec.name, n, append(c.options(spec, t.TempDir()), except)...))
		}
		s.worker = func(t *testing.T, name string) *featureApp {
			spec := clusterSpec{name: name, clientPort: freePort(t), clusterPort: freePort(t)}
			return newFeatureApp(t, s.run, name, n, append(c.options(spec, t.TempDir()), mono.WithNATSStateless(), mono.WithModuleSelection(only))...)
		}
	} else {
		port = freePort(t)
		s.mains = append(s.mains, newFeatureApp(t, s.run, "main", n, mono.WithNATSPort(port), mono.WithJetStreamStorageDir(t.TempDir()), except))
		s.worker = func(t *testing.T, name string) *featureApp {
			return newFeatureApp(t, s.run, name, n, mono.WithModuleSelection(only),
				mono.WithNATSExternalServer(types.ExternalNATSConfig{URLs: []string{fmt.Sprintf("nats://127.0.0.1:%d", port)}}))
		}
	}
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i, m := range s.mains {
		wg.Go(func() { errs[i] = m.app.Start(t.Context()) })
		t.Cleanup(func() { m.stop(t) })
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
	s.js = clusterJS(t, port)
	return s
}

// TestIntegration_ModuleSelection_Features uses the features that keep state in
// JetStream with a module that only workers run, once with stateless workers of
// a cluster and once with a client of a single main application.
func TestIntegration_ModuleSelection_Features(t *testing.T) {
	for _, tt := range []struct {
		name      string
		stateless bool
	}{{"stateless workers", true}, {"client workers", false}} {
		t.Run(tt.name, func(t *testing.T) {
			s := newFeatureSetup(t, tt.stateless)
			// The subtests run in this order; each one starts its own workers.
			t.Run("files", s.testFiles)
			t.Run("pinned delivery", s.testPinned)
			t.Run("delayed publish", s.testDelayed)
			t.Run("atomic batch", s.testBatch)
			t.Run("dead letters", s.testDeadLetters)
			for name, calls := range s.run.calls {
				for _, c := range calls {
					if onWorker := c.process[0] == 'w'; onWorker == (name == "booked") {
						t.Errorf("%s ran on %s, where its module is idle", name, c.process)
					}
				}
			}
		})
	}
}

// testFiles: a main application and a worker read each other's files.
func (s *featureSetup) testFiles(t *testing.T) {
	w := s.start(t, "worker-files")
	data := bytes.Repeat([]byte("0123456789"), 60_000) // several chunks
	for _, step := range []struct {
		key      string
		from, to *featureApp
	}{{"original", s.mains[0], w}, {"thumbnail", w, s.mains[len(s.mains)-1]}} {
		if _, err := step.from.files.Bucket("feature-files").Put(t.Context(), step.key, data); err != nil {
			t.Fatalf("put %s on %s: %v", step.key, step.from.name, err)
		}
		got, err := step.to.files.Bucket("feature-files").GetWithContext(t.Context(), step.key)
		if err != nil || !bytes.Equal(got, data) {
			t.Errorf("get %s on %s = %d bytes, %v; want the %d stored", step.key, step.to.name, len(got), err, len(data))
		}
	}
}

// testPinned: with two workers one handles all messages in order. When it is
// scaled away the other one goes on, still in order and never at the same time.
func (s *featureSetup) testPinned(t *testing.T) {
	workers := map[string]*featureApp{}
	for _, name := range []string{"worker-a", "worker-b"} {
		workers[name] = s.start(t, name)
	}
	const n = 60
	for i := range n {
		if _, err := featureLedger.Publish(t.Context(), s.media(i), selectionEvent{ID: i}); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	waitFor(t, 20*time.Second, func() bool { return len(s.run.all("ledger")) >= 10 })
	first := s.run.all("ledger")[0].process
	stopped := time.Now()
	workers[first].stop(t)
	waitFor(t, 30*time.Second, func() bool { return len(s.run.all("ledger")) >= n })

	calls := s.run.all("ledger")
	changes := 0
	for i, c := range calls {
		if c.id != i {
			t.Fatalf("call %d handled message %d: %v, want the order of publishing", i, c.id, calls)
		}
		if i > 0 && c.process != calls[i-1].process {
			changes++
			// Well below PinnedTTL: the worker handed over when it stopped.
			if wait := c.at.Sub(stopped); wait > 5*time.Second {
				t.Errorf("the other worker took over after %v", wait)
			}
		}
	}
	if changes != 1 || s.run.overlaps != 0 {
		t.Errorf("the active worker changed %d times and %d handlers overlapped, want 1 and 0", changes, s.run.overlaps)
	}
}

// testDelayed: main applications, where the module is idle, delay and cancel
// messages. One that falls due while no worker runs waits for the next worker.
func (s *featureSetup) testDelayed(t *testing.T) {
	w := s.start(t, "worker-delayed")
	publish := func(id int, delay time.Duration) string {
		t.Helper()
		ack, err := featureRemind.Publish(t.Context(), s.media(id), selectionEvent{ID: id}, helper.WithDelay(delay))
		if err != nil {
			t.Fatalf("publish %d: %v", id, err)
		}
		return helper.DelayedID(ack)
	}
	begun := time.Now()
	publish(1, 2*time.Second)
	cancelled := publish(2, 3*time.Second)
	if err := featureRemind.CancelDelayed(t.Context(), s.media(0), cancelled); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	waitFor(t, 15*time.Second, func() bool { return len(s.run.of("remind", 1)) > 0 })
	// The server fires a schedule at a whole second.
	if early := s.run.of("remind", 1)[0].at.Sub(begun); early < time.Second {
		t.Errorf("delivered after %v, want about 2s", early)
	}

	w.stop(t)
	publish(3, time.Second)
	time.Sleep(3 * time.Second)
	if got := s.run.of("remind", 3); len(got) != 0 {
		t.Fatalf("handled without a worker: %v", got)
	}
	s.start(t, "worker-late")
	waitFor(t, 15*time.Second, func() bool { return len(s.run.of("remind", 3)) > 0 })
	for id, want := range map[int]int{1: 1, 2: 0, 3: 1} {
		if got := s.run.of("remind", id); len(got) != want {
			t.Errorf("message %d handled %d times, want %d: %v", id, len(got), want, got)
		}
	}
}

// testBatch: a main application stores an event for itself and a message for
// the workers at once.
func (s *featureSetup) testBatch(t *testing.T) {
	s.start(t, "worker-batch")
	const n = 10
	for i := range n {
		publish := func() error {
			_, err := helper.PublishBatch(t.Context(), s.mains[i%len(s.mains)].orders.eventBus,
				helper.BatchEvent(featureBooked, selectionEvent{ID: i}, helper.WithMsgID(fmt.Sprintf("booked-%d", i))),
				helper.BatchService(featureArchive, selectionEvent{ID: i}, helper.WithMsgID(fmt.Sprintf("archive-%d", i))))
			return err
		}
		if err := publish(); err != nil {
			t.Fatalf("batch %d: %v", i, err)
		}
		if err := publish(); !errors.Is(err, monoerrors.ErrBatchDuplicate) {
			t.Errorf("batch %d again: %v, want ErrBatchDuplicate", i, err)
		}
	}
	waitFor(t, 15*time.Second, func() bool { return len(s.run.all("booked")) >= n && len(s.run.all("archive")) >= n })
	time.Sleep(500 * time.Millisecond)
	for i := range n {
		if b, a := len(s.run.of("booked", i)), len(s.run.of("archive", i)); b != 1 || a != 1 {
			t.Errorf("batch %d: event handled %d times and message %d times, want 1 and 1", i, b, a)
		}
	}
}

// testDeadLetters: messages that workers give up on are kept once, also when
// the last worker stops before it could store the dead letter.
func (s *featureSetup) testDeadLetters(t *testing.T) {
	deadLetters := func() uint64 {
		stream, err := s.js.Stream(t.Context(), types.DeadLetterStreamName)
		if err != nil {
			return 0
		}
		return stream.CachedInfo().State.Msgs
	}
	originals := func() uint64 {
		stream, err := s.js.Stream(t.Context(), "FEATURE_FRAGILE")
		if err != nil {
			t.Fatal(err)
		}
		return stream.CachedInfo().State.Msgs
	}
	publish := func(id int) {
		t.Helper()
		if _, err := featureFragile.Publish(t.Context(), s.media(id), selectionEvent{ID: id}); err != nil {
			t.Fatalf("publish %d: %v", id, err)
		}
	}
	workers := []*featureApp{s.start(t, "worker-dead"), s.start(t, "worker-dead-2")}
	for id := range 5 {
		publish(id)
	}
	waitFor(t, 30*time.Second, func() bool { return deadLetters() == 5 && originals() == 0 })

	// Scaled to zero between the last delivery and the end of its AckWait.
	publish(5)
	waitFor(t, 15*time.Second, func() bool { return len(s.run.of("fragile", 5)) == 2 })
	var wg sync.WaitGroup
	for _, w := range workers {
		wg.Go(func() { w.stop(t) })
	}
	wg.Wait()
	time.Sleep(3 * time.Second)
	if got := deadLetters(); got != 5 {
		t.Fatalf("%d dead letters while no worker runs, want 5: the workers did not stop in time", got)
	}
	s.start(t, "worker-dead-late")
	waitFor(t, 30*time.Second, func() bool { return deadLetters() == 6 && originals() == 0 })
	time.Sleep(time.Second)
	if got := deadLetters(); got != 6 {
		t.Errorf("%d dead letters, want 6", got)
	}
	for id := range 6 {
		if got := s.run.of("fragile", id); len(got) != 2 {
			t.Errorf("message %d delivered %d times, want MaxDeliver (2)", id, len(got))
		}
	}
}

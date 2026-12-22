//go:build integration
// +build integration

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/go-monolith/mono"
	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/helper"
	"github.com/go-monolith/mono/pkg/types"
)

// errorLog records the Error lines an application logs.
type errorLog struct {
	noOpsLogger
	mu    sync.Mutex
	lines []string
}

func (l *errorLog) Error(msg string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintln(append([]any{msg}, args...)...))
}
func (l *errorLog) With(...any) mono.Logger         { return l }
func (l *errorLog) WithModule(string) mono.Logger   { return l }
func (l *errorLog) WithError(err error) mono.Logger { return l }

func (l *errorLog) matching(part string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var found []string
	for _, line := range l.lines {
		if strings.Contains(line, part) {
			found = append(found, line)
		}
	}
	return found
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for: %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func deadLetterConfig(stream string, retention mono.RetentionPolicy, dl *types.DeadLetterConfig) mono.StreamConsumerConfig {
	return mono.StreamConsumerConfig{
		Stream:     mono.StreamConfig{Name: stream, Retention: retention},
		Consumer:   mono.ConsumerConfig{AckWait: 200 * time.Millisecond, MaxDeliver: 2},
		Fetch:      mono.FetchConfig{BatchSize: 5, Timeout: 200 * time.Millisecond},
		DeadLetter: dl,
	}
}

// poisonHandler acknowledges everything but messages that say "poison".
func poisonHandler(_ context.Context, msgs []*mono.Msg) error {
	var err error
	for _, msg := range msgs {
		if string(msg.Data) == "poison" {
			err = errors.New("cannot process poison")
			continue
		}
		if ackErr := msg.Ack(); ackErr != nil {
			return ackErr
		}
	}
	return err
}

func deadLetterApp(t *testing.T, cfg mono.StreamConsumerConfig, opts ...mono.MonoFrameworkOption) mono.MonoApplication {
	t.Helper()
	fw := newWorkerPoolApp(t, opts...)
	m := &testModule{name: "orders"}
	m.registerServicesFunc = func(c mono.ServiceContainer) error {
		return c.RegisterStreamConsumerService("process", cfg, poisonHandler)
	}
	if err := fw.Register(m); err != nil {
		t.Fatalf("Register: %v", err)
	}
	return fw
}

func streamMsgs(t *testing.T, app mono.MonoApplication, stream string) uint64 {
	t.Helper()
	info, err := conflictStream(t, app, stream).Info(context.Background())
	if err != nil {
		t.Fatalf("Info of stream %s: %v", stream, err)
	}
	return info.State.Msgs
}

func publishDurably(t *testing.T, app mono.MonoApplication, msg *mono.Msg) {
	t.Helper()
	if _, err := conflictEventStream(t, app).PublishMsg(context.Background(), msg); err != nil {
		t.Fatalf("PublishMsg: %v", err)
	}
}

func lastDeadLetter(t *testing.T, app mono.MonoApplication, stream, subject string) *jetstream.RawStreamMsg {
	t.Helper()
	msg, err := conflictStream(t, app, stream).GetLastMsgForSubject(context.Background(), subject)
	if err != nil {
		t.Fatalf("no dead letter on %s: %v", subject, err)
	}
	return msg
}

func wantHeaders(t *testing.T, msg *jetstream.RawStreamMsg, want map[string]string) {
	t.Helper()
	for key, value := range want {
		if got := msg.Header.Get(key); got != value {
			t.Errorf("header %s = %q, want %q", key, got, value)
		}
	}
}

func TestIntegration_DeadLetter_AfterMaxDeliver(t *testing.T) {
	for name, tc := range map[string]struct {
		retention mono.RetentionPolicy
		remaining uint64
	}{
		"limits":     {types.LimitsPolicy, 2},
		"work-queue": {types.WorkQueuePolicy, 0},
		"interest":   {types.InterestPolicy, 0},
	} {
		t.Run(name, func(t *testing.T) {
			log := &errorLog{}
			fw := deadLetterApp(t, deadLetterConfig("ORDERS", tc.retention, &types.DeadLetterConfig{}),
				mono.WithJetStreamStorageDir(t.TempDir()), mono.WithLogger(log), mono.WithCustomLogger(log))
			startWorkerPoolApp(t, fw)
			publishDurably(t, fw, &mono.Msg{
				Subject: "services.orders.process", Data: []byte("poison"),
				Header: mono.Header{"Nats-Msg-Id": {"order-1"}, "Trace": {"abc"}},
			})
			publishDurably(t, fw, &mono.Msg{Subject: "services.orders.process", Data: []byte("good")})

			eventually(t, "the dead letter", func() bool { return streamMsgs(t, fw, types.DeadLetterStreamName) == 1 })
			eventually(t, "the original's removal", func() bool { return streamMsgs(t, fw, "ORDERS") == tc.remaining })
			msg := lastDeadLetter(t, fw, types.DeadLetterStreamName, types.DeadLetterSubject("ORDERS", "orders-process"))
			if string(msg.Data) != "poison" {
				t.Errorf("payload %q", msg.Data)
			}
			wantHeaders(t, msg, map[string]string{
				types.HeaderDeadLetterStream:     "ORDERS",
				types.HeaderDeadLetterConsumer:   "orders-process",
				types.HeaderDeadLetterSequence:   "1",
				types.HeaderDeadLetterDeliveries: "2",
				types.HeaderDeadLetterSubject:    "services.orders.process",
				types.HeaderDeadLetterReason:     types.DeadLetterReasonMaxDeliver,
				types.HeaderDeadLetterMsgID:      "order-1",
				"Trace":                          "abc",
			})
			eventually(t, "the advisory being acknowledged", func() bool {
				return streamMsgs(t, fw, "MONO_DEAD_LETTER_ADVISORIES") == 0
			})
			if got := streamMsgs(t, fw, types.DeadLetterStreamName); got != 1 {
				t.Errorf("%d dead letters, want 1", got)
			}
			if got := log.matching("given up after MaxDeliver"); len(got) != 1 {
				t.Errorf("logged %q, want one line", got)
			}
		})
	}
}

// Without a DeadLetterConfig a given-up and a terminated message are each
// logged at Error with a count, and no stream is created for them.
func TestIntegration_DeadLetter_VisibleByDefault(t *testing.T) {
	log := &errorLog{}
	fw := newWorkerPoolApp(t, mono.WithJetStreamStorageDir(t.TempDir()), mono.WithCustomLogger(log))
	m := &testModule{name: "orders"}
	m.registerServicesFunc = func(c mono.ServiceContainer) error {
		return c.RegisterStreamConsumerService("process", deadLetterConfig("ORDERS", types.WorkQueuePolicy, nil),
			func(ctx context.Context, msgs []*mono.Msg) error {
				for _, msg := range msgs {
					if string(msg.Data) == "term" {
						if err := msg.Term(); err != nil {
							return err
						}
					}
				}
				return nil
			})
	}
	if err := fw.Register(m); err != nil {
		t.Fatalf("Register: %v", err)
	}
	startWorkerPoolApp(t, fw)
	publishDurably(t, fw, &mono.Msg{Subject: "services.orders.process", Data: []byte("poison")})
	publishDurably(t, fw, &mono.Msg{Subject: "services.orders.process", Data: []byte("term")})
	eventually(t, "the given-up line", func() bool { return len(log.matching("given up after MaxDeliver")) == 1 })
	eventually(t, "the terminated line", func() bool { return len(log.matching("Message terminated")) == 1 })
	if line := log.matching("given up after MaxDeliver")[0]; !strings.Contains(line, "total 1") || !strings.Contains(line, "stream_seq 1") {
		t.Errorf("line %q lacks the count or the sequence", line)
	}
	if got := streamMsgs(t, fw, "ORDERS"); got != 1 {
		t.Errorf("stream holds %d messages, want the given-up one", got)
	}
	if _, err := conflictEventStream(t, fw).Stream(context.Background(), "MONO_DEAD_LETTER_ADVISORIES"); !errors.Is(err, jetstream.ErrStreamNotFound) {
		t.Errorf("advisory stream: err = %v, want not found", err)
	}
}

func plainExternalServer(t *testing.T) mono.MonoFrameworkOption {
	t.Helper()
	srv, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true, JetStream: true, StoreDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		t.Fatal("server not ready")
	}
	t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
	return mono.WithNATSExternalServer(types.ExternalNATSConfig{URLs: []string{srv.ClientURL()}})
}

func newExternalApp(t *testing.T, ext mono.MonoFrameworkOption, m mono.Module) mono.MonoApplication {
	t.Helper()
	fw, err := mono.NewMonoApplication(ext, mono.WithCustomLogger(&noOpsLogger{}))
	if err != nil {
		t.Fatalf("NewMonoApplication: %v", err)
	}
	if err := fw.Register(m); err != nil {
		t.Fatalf("Register: %v", err)
	}
	return fw
}

func TestIntegration_DeadLetter_TwoInstancesStoreEachOnce(t *testing.T) {
	ext := plainExternalServer(t)
	var apps []mono.MonoApplication
	for range 2 {
		m := &testModule{name: "orders"}
		m.registerServicesFunc = func(c mono.ServiceContainer) error {
			return c.RegisterStreamConsumerService("process", deadLetterConfig("ORDERS", types.WorkQueuePolicy, &types.DeadLetterConfig{}), poisonHandler)
		}
		fw := newExternalApp(t, ext, m)
		startWorkerPoolApp(t, fw)
		apps = append(apps, fw)
	}
	const poison = 20
	for range poison {
		publishDurably(t, apps[0], &mono.Msg{Subject: "services.orders.process", Data: []byte("poison")})
	}
	eventually(t, "the originals' removal", func() bool { return streamMsgs(t, apps[0], "ORDERS") == 0 })
	eventually(t, "the advisories being acknowledged", func() bool {
		return streamMsgs(t, apps[0], "MONO_DEAD_LETTER_ADVISORIES") == 0
	})
	if got := streamMsgs(t, apps[0], types.DeadLetterStreamName); got != poison {
		t.Errorf("%d dead letters, want %d", got, poison)
	}
}

// A message given up while no instance is running to hear the advisory is
// dead-lettered at the next start.
func TestIntegration_DeadLetter_GivenUpWhileStopped(t *testing.T) {
	ext := plainExternalServer(t)
	var delivered atomic.Int32
	cfg := deadLetterConfig("ORDERS", types.WorkQueuePolicy, &types.DeadLetterConfig{})
	cfg.Consumer.AckWait = 1500 * time.Millisecond
	cfg.Consumer.MaxDeliver = 1
	start := func() mono.MonoApplication {
		m := &testModule{name: "orders"}
		m.registerServicesFunc = func(c mono.ServiceContainer) error {
			return c.RegisterStreamConsumerService("process", cfg, func(context.Context, []*mono.Msg) error {
				delivered.Add(1)
				return errors.New("cannot process")
			})
		}
		fw := newExternalApp(t, ext, m)
		startWorkerPoolApp(t, fw)
		return fw
	}
	first := start()
	publishDurably(t, first, &mono.Msg{Subject: "services.orders.process", Data: []byte("poison")})
	eventually(t, "the only delivery", func() bool { return delivered.Load() == 1 })
	if err := first.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	time.Sleep(2 * time.Second) // AckWait ends with no instance running

	second := start()
	eventually(t, "the dead letter", func() bool { return streamMsgs(t, second, types.DeadLetterStreamName) == 1 })
	eventually(t, "the original's removal", func() bool { return streamMsgs(t, second, "ORDERS") == 0 })
}

type deadLetterEventModule struct {
	name    string
	cfg     mono.StreamConsumerConfig
	handler func(context.Context, []*mono.Msg) error
}

func (m *deadLetterEventModule) Name() string                { return m.name }
func (m *deadLetterEventModule) Start(context.Context) error { return nil }
func (m *deadLetterEventModule) Stop(context.Context) error  { return nil }
func (m *deadLetterEventModule) RegisterEventConsumers(registry mono.EventRegistry) error {
	return registry.RegisterEventStreamConsumer(namingOrderCreatedV1, m.cfg, m.handler, m)
}

// On an interest stream the original is kept for as long as another consumer
// still has to handle it, and the dead letter is stored without waiting.
func TestIntegration_DeadLetter_InterestStreamKeepsMessageForOtherConsumer(t *testing.T) {
	fw := newWorkerPoolApp(t, mono.WithJetStreamStorageDir(t.TempDir()))
	var release atomic.Bool
	var handledLate atomic.Int32
	slow := deadLetterConfig("EVENTS", types.InterestPolicy, nil)
	slow.Consumer.MaxDeliver = 0
	for _, m := range []mono.Module{
		&namingEmitterModule{},
		&deadLetterEventModule{name: "failing", cfg: deadLetterConfig("EVENTS", types.InterestPolicy, &types.DeadLetterConfig{}), handler: poisonHandler},
		&deadLetterEventModule{name: "slow", cfg: slow, handler: func(_ context.Context, msgs []*mono.Msg) error {
			if !release.Load() {
				return errors.New("not yet")
			}
			for _, msg := range msgs {
				handledLate.Add(1)
				if err := msg.Ack(); err != nil {
					return err
				}
			}
			return nil
		}},
	} {
		if err := fw.Register(m); err != nil {
			t.Fatalf("Register: %v", err)
		}
	}
	startWorkerPoolApp(t, fw)
	publishDurably(t, fw, &mono.Msg{Subject: namingOrderCreatedV1.Subject, Data: []byte("poison")})
	eventually(t, "the dead letter", func() bool { return streamMsgs(t, fw, types.DeadLetterStreamName) == 1 })
	time.Sleep(1500 * time.Millisecond) // past a retry of the deletion
	if got := streamMsgs(t, fw, "EVENTS"); got != 1 {
		t.Fatalf("stream holds %d messages while a consumer still needs one", got)
	}
	release.Store(true)
	eventually(t, "the slow consumer", func() bool { return handledLate.Load() == 1 })
	eventually(t, "the original's removal", func() bool { return streamMsgs(t, fw, "EVENTS") == 0 })
	eventually(t, "the cleanup record being acknowledged", func() bool {
		return streamMsgs(t, fw, "MONO_DEAD_LETTER_ADVISORIES") == 0
	})
	if got := streamMsgs(t, fw, types.DeadLetterStreamName); got != 1 {
		t.Errorf("%d dead letters, want 1", got)
	}
}

func TestIntegration_DeadLetter_TerminateUndecodable(t *testing.T) {
	fw := newWorkerPoolApp(t, mono.WithJetStreamStorageDir(t.TempDir()))
	cfg := deadLetterConfig("ORDERS", types.WorkQueuePolicy, &types.DeadLetterConfig{TerminateUndecodable: true})
	cfg.Consumer.AckWait = time.Minute // the test would time out waiting for MaxDeliver
	var handled atomic.Int32
	m := &testModule{name: "orders"}
	m.registerServicesFunc = func(c mono.ServiceContainer) error {
		return helper.RegisterTypedStreamConsumerService(c, "process", cfg, json.Unmarshal,
			func(_ context.Context, orders []undecodableOrder, msgs []*mono.Msg) error {
				for _, msg := range msgs {
					handled.Add(1)
					if err := msg.Ack(); err != nil {
						return err
					}
				}
				return nil
			})
	}
	if err := fw.Register(m); err != nil {
		t.Fatalf("Register: %v", err)
	}
	startWorkerPoolApp(t, fw)
	for _, payload := range []string{`{"id":1}`, `not json`, `{"id":2}`} {
		publishDurably(t, fw, &mono.Msg{Subject: "services.orders.process", Data: []byte(payload)})
	}
	eventually(t, "an empty work queue", func() bool { return streamMsgs(t, fw, "ORDERS") == 0 })
	if handled.Load() != 2 {
		t.Errorf("handled %d messages, want 2", handled.Load())
	}
	msg := lastDeadLetter(t, fw, types.DeadLetterStreamName, types.DeadLetterSubject("ORDERS", "orders-process"))
	if string(msg.Data) != "not json" {
		t.Errorf("payload %q", msg.Data)
	}
	wantHeaders(t, msg, map[string]string{
		types.HeaderDeadLetterSequence:   "2",
		types.HeaderDeadLetterDeliveries: "1",
		types.HeaderDeadLetterReason:     types.DeadLetterReasonUndecodable,
	})
}

// Dead letters can go to a service of the application, which stores and
// handles them; the default stream is then not created.
func TestIntegration_DeadLetter_CronToOwnSubject(t *testing.T) {
	fw := newWorkerPoolApp(t, mono.WithJetStreamStorageDir(t.TempDir()))
	received := make(chan *mono.Msg, 10)
	m := &testModule{name: "jobs"}
	m.registerServicesFunc = func(c mono.ServiceContainer) error {
		if err := c.RegisterCronService("tick", types.CronServiceConfig{
			Schedule: "@every 1h", Payload: []byte("x"),
			DeadLetter: &types.DeadLetterConfig{Subject: "services.jobs.failed"},
		}, func(context.Context, *mono.Msg) error { return errors.New("always fails") }); err != nil {
			return err
		}
		return c.RegisterStreamConsumerService("failed", deadLetterConfig("FAILED", types.WorkQueuePolicy, nil),
			func(_ context.Context, msgs []*mono.Msg) error {
				for _, msg := range msgs {
					received <- msg
					if err := msg.Ack(); err != nil {
						return err
					}
				}
				return nil
			})
	}
	if err := fw.Register(m); err != nil {
		t.Fatalf("Register: %v", err)
	}
	startWorkerPoolApp(t, fw)
	// An occurrence, as the scheduler publishes it.
	publishDurably(t, fw, &mono.Msg{Subject: "services.jobs.tick", Data: []byte("occurrence")})
	select {
	case msg := <-received:
		if string(msg.Data) != "occurrence" || msg.Header.Get(types.HeaderDeadLetterDeliveries) != "3" {
			t.Errorf("dead letter %q with headers %v", msg.Data, msg.Header)
		}
	case <-time.After(40 * time.Second):
		t.Fatal("no dead letter")
	}
	if _, err := conflictEventStream(t, fw).Stream(context.Background(), types.DeadLetterStreamName); !errors.Is(err, jetstream.ErrStreamNotFound) {
		t.Errorf("default stream: err = %v, want not found", err)
	}
}

func TestIntegration_DeadLetter_RejectsOwnSubject(t *testing.T) {
	fw := deadLetterApp(t, deadLetterConfig("ORDERS", types.LimitsPolicy, &types.DeadLetterConfig{Subject: "services.orders.process.dead"}),
		mono.WithJetStreamStorageDir(t.TempDir()))
	defer func() { _ = fw.Stop(context.Background()) }()
	if err := fw.Start(context.Background()); !errors.Is(err, monoerrors.ErrInvalidConfiguration) {
		t.Fatalf("Start: %v, want ErrInvalidConfiguration", err)
	}
}

// Two consumers of one interest stream that give up on the same messages each
// get their dead letters: neither deletes an original the other has still to
// copy, also when the other's dead-letter subject has no stream for a while.
func TestIntegration_DeadLetter_InterestStreamBothGiveUp(t *testing.T) {
	fw := newWorkerPoolApp(t, mono.WithJetStreamStorageDir(t.TempDir()))
	for _, m := range []mono.Module{
		&namingEmitterModule{},
		&deadLetterEventModule{name: "a", cfg: deadLetterConfig("EVENTS", types.InterestPolicy, &types.DeadLetterConfig{}), handler: poisonHandler},
		&deadLetterEventModule{name: "b", cfg: deadLetterConfig("EVENTS", types.InterestPolicy, &types.DeadLetterConfig{Subject: "failed.b"}), handler: poisonHandler},
	} {
		if err := fw.Register(m); err != nil {
			t.Fatalf("Register: %v", err)
		}
	}
	startWorkerPoolApp(t, fw)
	const poison = 10
	for range poison {
		publishDurably(t, fw, &mono.Msg{Subject: namingOrderCreatedV1.Subject, Data: []byte("poison")})
	}
	eventually(t, "the dead letters of a", func() bool { return streamMsgs(t, fw, types.DeadLetterStreamName) == poison })
	time.Sleep(3 * time.Second) // a's cleanups run while b cannot publish
	if got := streamMsgs(t, fw, "EVENTS"); got != poison {
		t.Fatalf("%d originals left while b still has to copy them, want %d", got, poison)
	}
	if _, err := conflictEventStream(t, fw).CreateOrUpdateStream(context.Background(), mono.StreamConfig{Name: "FAILED_B", Subjects: []string{"failed.b"}}); err != nil {
		t.Fatalf("create the stream of b's dead letters: %v", err)
	}
	waitWithin(t, 60*time.Second, func() bool { return streamMsgs(t, fw, "FAILED_B") == poison }, "b did not get its dead letters")
	waitWithin(t, 60*time.Second, func() bool { return streamMsgs(t, fw, "EVENTS") == 0 }, "the originals were not removed")
}

// A stream in memory starts at sequence 1 again after a restart, within the
// duplicate window of the dead-letter stream, which is on disk.
func TestIntegration_DeadLetter_RecreatedStreamIsNotADuplicate(t *testing.T) {
	dir := t.TempDir()
	for run := uint64(1); run <= 2; run++ {
		cfg := deadLetterConfig("ORDERS", types.WorkQueuePolicy, &types.DeadLetterConfig{})
		cfg.Stream.Storage = types.MemoryStorage
		fw := deadLetterApp(t, cfg, mono.WithJetStreamStorageDir(dir))
		startWorkerPoolApp(t, fw)
		publishDurably(t, fw, &mono.Msg{Subject: "services.orders.process", Data: []byte("poison")})
		eventually(t, "the original's removal", func() bool { return streamMsgs(t, fw, "ORDERS") == 0 })
		if got := streamMsgs(t, fw, types.DeadLetterStreamName); got != run {
			t.Fatalf("run %d: %d dead letters", run, got)
		}
		if err := fw.Stop(context.Background()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
	}
}

// A message that leaves no room for the dead-letter headers is recorded
// without its payload, and the original stays.
func TestIntegration_DeadLetter_MessageAtMaxPayload(t *testing.T) {
	const maxPayload = 4096
	log := &errorLog{}
	fw := newWorkerPoolApp(t, mono.WithJetStreamStorageDir(t.TempDir()), mono.WithNATSMaxPayload(maxPayload), mono.WithCustomLogger(log))
	m := &testModule{name: "orders"}
	m.registerServicesFunc = func(c mono.ServiceContainer) error {
		return c.RegisterStreamConsumerService("process", deadLetterConfig("ORDERS", types.WorkQueuePolicy, &types.DeadLetterConfig{}),
			func(context.Context, []*mono.Msg) error { return errors.New("cannot process") })
	}
	if err := fw.Register(m); err != nil {
		t.Fatalf("Register: %v", err)
	}
	startWorkerPoolApp(t, fw)
	publishDurably(t, fw, &mono.Msg{Subject: "services.orders.process", Data: make([]byte, maxPayload-10)})
	eventually(t, "the dead letter", func() bool { return streamMsgs(t, fw, types.DeadLetterStreamName) == 1 })
	msg := lastDeadLetter(t, fw, types.DeadLetterStreamName, types.DeadLetterSubject("ORDERS", "orders-process"))
	wantHeaders(t, msg, map[string]string{types.HeaderDeadLetterPayloadOmitted: "true", types.HeaderDeadLetterSequence: "1"})
	eventually(t, "the advisory being acknowledged", func() bool { return streamMsgs(t, fw, "MONO_DEAD_LETTER_ADVISORIES") == 0 })
	if got := streamMsgs(t, fw, "ORDERS"); got != 1 {
		t.Errorf("%d originals, want it kept", got)
	}
	if len(log.matching("without its payload")) != 1 {
		t.Error("the omitted payload was not logged")
	}
}

// A consumer whose DeadLetter was removed leaves nothing behind that keeps
// another consumer's originals from being deleted.
func TestIntegration_DeadLetter_RemovedFromOneConsumer(t *testing.T) {
	dir := t.TempDir()
	start := func(dlB *types.DeadLetterConfig) mono.MonoApplication {
		fw := newWorkerPoolApp(t, mono.WithJetStreamStorageDir(dir))
		for _, m := range []mono.Module{
			&namingEmitterModule{},
			&deadLetterEventModule{name: "a", cfg: deadLetterConfig("EVENTS", types.InterestPolicy, &types.DeadLetterConfig{}), handler: poisonHandler},
			&deadLetterEventModule{name: "b", cfg: deadLetterConfig("EVENTS", types.InterestPolicy, dlB), handler: poisonHandler},
		} {
			if err := fw.Register(m); err != nil {
				t.Fatalf("Register: %v", err)
			}
		}
		startWorkerPoolApp(t, fw)
		return fw
	}
	first := start(&types.DeadLetterConfig{})
	if err := first.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	second := start(nil)
	publishDurably(t, second, &mono.Msg{Subject: namingOrderCreatedV1.Subject, Data: []byte("poison")})
	eventually(t, "the dead letter of a", func() bool { return streamMsgs(t, second, types.DeadLetterStreamName) == 1 })
	eventually(t, "the original's removal", func() bool { return streamMsgs(t, second, "EVENTS") == 0 })
	eventually(t, "an empty advisory stream", func() bool { return streamMsgs(t, second, "MONO_DEAD_LETTER_ADVISORIES") == 0 })
}

// An undecodable message too large for a dead letter is recorded once and
// terminated where the stream keeps it.
func TestIntegration_DeadLetter_UndecodableAtMaxPayload(t *testing.T) {
	const maxPayload = 4096
	for name, tc := range map[string]struct {
		retention  mono.RetentionPolicy
		redelivers bool
	}{"limits": {types.LimitsPolicy, false}, "work-queue": {types.WorkQueuePolicy, true}} {
		t.Run(name, func(t *testing.T) {
			fw := newWorkerPoolApp(t, mono.WithJetStreamStorageDir(t.TempDir()), mono.WithNATSMaxPayload(maxPayload))
			cfg := deadLetterConfig("ORDERS", tc.retention, &types.DeadLetterConfig{TerminateUndecodable: true})
			cfg.Consumer.MaxDeliver = 1000
			cfg.Consumer.AckWait = 2 * time.Second // enough to terminate it on a busy machine
			var deliveries atomic.Int32
			m := &testModule{name: "orders"}
			m.registerServicesFunc = func(c mono.ServiceContainer) error {
				return helper.RegisterTypedStreamConsumerService(c, "process", cfg,
					func(data []byte, v any) error { deliveries.Add(1); return json.Unmarshal(data, v) },
					func(context.Context, []undecodableOrder, []*mono.Msg) error { return nil })
			}
			if err := fw.Register(m); err != nil {
				t.Fatalf("Register: %v", err)
			}
			startWorkerPoolApp(t, fw)
			publishDurably(t, fw, &mono.Msg{Subject: "services.orders.process", Data: make([]byte, maxPayload-10)})
			eventually(t, "the dead letter", func() bool { return streamMsgs(t, fw, types.DeadLetterStreamName) == 1 })
			time.Sleep(cfg.Consumer.AckWait + 1500*time.Millisecond)
			if got := deliveries.Load() > 1; got != tc.redelivers {
				t.Errorf("%d deliveries, want redelivery = %v", deliveries.Load(), tc.redelivers)
			}
			if got := streamMsgs(t, fw, "ORDERS"); got != 1 {
				t.Errorf("%d originals, want it kept", got)
			}
		})
	}
}

// An interest stream acknowledges a dead letter that no consumer reads without
// keeping it. The original must stay until the dead letter is kept.
func TestIntegration_DeadLetter_InterestStreamWithoutConsumer(t *testing.T) {
	for name, undecodable := range map[string]bool{"max deliver": false, "undecodable": true} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			log := &errorLog{}
			fw := newWorkerPoolApp(t, mono.WithJetStreamStorageDir(t.TempDir()), mono.WithCustomLogger(log))
			cfg := deadLetterConfig("ORDERS", types.WorkQueuePolicy, &types.DeadLetterConfig{Subject: "dlq.orders", TerminateUndecodable: undecodable})
			m := &testModule{name: "orders"}
			m.registerServicesFunc = func(c mono.ServiceContainer) error {
				if undecodable {
					cfg.Consumer.MaxDeliver = 1000
				}
				return helper.RegisterTypedStreamConsumerService(c, "process", cfg, json.Unmarshal,
					func(context.Context, []undecodableOrder, []*mono.Msg) error { return nil })
			}
			if err := fw.Register(m); err != nil {
				t.Fatalf("Register: %v", err)
			}
			startWorkerPoolApp(t, fw)
			es := conflictEventStream(t, fw)
			dlq, err := es.CreateOrUpdateStream(ctx, mono.StreamConfig{Name: "DLQ", Subjects: []string{"dlq.>"}, Retention: types.InterestPolicy})
			if err != nil {
				t.Fatalf("create DLQ: %v", err)
			}
			if _, err := dlq.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "other", FilterSubject: "dlq.shipping"}); err != nil {
				t.Fatalf("create the consumer of another subject: %v", err)
			}
			publishDurably(t, fw, &mono.Msg{Subject: "services.orders.process", Data: []byte("not json")})
			eventually(t, "the refused dead letter", func() bool { return len(log.matching("interest retention and no consumer")) > 0 })
			if got := streamMsgs(t, fw, "ORDERS"); got != 1 {
				t.Fatalf("%d originals while the dead letter is not kept, want 1", got)
			}
			if _, err := dlq.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "orders", FilterSubject: "dlq.orders"}); err != nil {
				t.Fatalf("create the consumer: %v", err)
			}
			eventually(t, "the dead letter", func() bool { return streamMsgs(t, fw, "DLQ") == 1 })
			eventually(t, "the original's removal", func() bool { return streamMsgs(t, fw, "ORDERS") == 0 })
		})
	}
}

// A stream of the application that captures the advisories is named.
func TestIntegration_DeadLetter_AdvisoriesCapturedElsewhere(t *testing.T) {
	fw := deadLetterApp(t, deadLetterConfig("ORDERS", types.LimitsPolicy, &types.DeadLetterConfig{}), mono.WithJetStreamStorageDir(t.TempDir()))
	defer func() { _ = fw.Stop(context.Background()) }()
	if _, err := conflictEventStream(t, fw).CreateOrUpdateStream(context.Background(), mono.StreamConfig{Name: "AUDIT", Subjects: []string{"$JS.EVENT.ADVISORY.>"}}); err != nil {
		t.Fatalf("create AUDIT: %v", err)
	}
	err := fw.Start(context.Background())
	if !errors.Is(err, monoerrors.ErrStreamSubjectsOverlap) || !strings.Contains(err.Error(), "AUDIT") || !strings.Contains(err.Error(), "Narrow the subjects") {
		t.Fatalf("Start: %v, want ErrStreamSubjectsOverlap naming AUDIT and the way out", err)
	}
}

// Raising the default replicas raises those of the existing dead-letter
// streams, and keeps the limits an operator set on them.
func TestIntegration_DeadLetter_ReplicasAreRaised(t *testing.T) {
	ctx := context.Background()
	specs, _ := newClusterSpecs(t, 3)
	var routes []*url.URL
	for _, spec := range specs {
		routes = append(routes, &url.URL{Scheme: "nats", Host: fmt.Sprintf("127.0.0.1:%d", spec.clusterPort)})
	}
	var urls []string
	for _, spec := range specs {
		srv, err := server.NewServer(&server.Options{
			ServerName: spec.name, Host: "127.0.0.1", Port: spec.clientPort, NoLog: true, NoSigs: true, JetStream: true, StoreDir: t.TempDir(),
			Cluster: server.ClusterOpts{Name: "dead-letter", Host: "127.0.0.1", Port: spec.clusterPort}, Routes: routes,
		})
		if err != nil {
			t.Fatal(err)
		}
		go srv.Start()
		t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
		urls = append(urls, srv.ClientURL())
	}
	start := func(replicas int) mono.MonoApplication {
		fw, err := mono.NewMonoApplication(mono.WithNATSExternalServer(types.ExternalNATSConfig{URLs: urls}),
			mono.WithJetStreamDefaultReplicas(replicas), mono.WithCustomLogger(&noOpsLogger{}))
		if err != nil {
			t.Fatalf("NewMonoApplication: %v", err)
		}
		m := &testModule{name: "orders"}
		m.registerServicesFunc = func(c mono.ServiceContainer) error {
			return c.RegisterStreamConsumerService("process", deadLetterConfig("ORDERS", types.LimitsPolicy, &types.DeadLetterConfig{}), poisonHandler)
		}
		if err := fw.Register(m); err != nil {
			t.Fatalf("Register: %v", err)
		}
		startWorkerPoolApp(t, fw)
		return fw
	}
	first := start(1)
	js := clusterJS(t, specs[0].clientPort)
	cfg := conflictStream(t, first, types.DeadLetterStreamName).CachedInfo().Config
	cfg.MaxMsgs = 1234
	if _, err := js.UpdateStream(ctx, cfg); err != nil {
		t.Fatalf("set a limit: %v", err)
	}
	if err := first.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	second := start(3)
	for _, name := range []string{types.DeadLetterStreamName, "MONO_DEAD_LETTER_ADVISORIES"} {
		if got := conflictStream(t, second, name).CachedInfo().Config.Replicas; got != 3 {
			t.Errorf("%s has %d replicas, want 3", name, got)
		}
	}
	if got := conflictStream(t, second, types.DeadLetterStreamName).CachedInfo().Config.MaxMsgs; got != 1234 {
		t.Errorf("MaxMsgs = %d, want the operator's 1234", got)
	}
}

// A service on a dead-letter stream of the framework would replace its
// subjects, so it is rejected before anything is written.
func TestIntegration_DeadLetter_ReservedStreams(t *testing.T) {
	for _, stream := range []string{types.DeadLetterStreamName, "MONO_DEAD_LETTER_ADVISORIES"} {
		cfg := deadLetterConfig(stream, types.LimitsPolicy, nil)
		cfg.Stream.Subjects = []string{"mono.dead-letter.ORDERS.orders-process"}
		fw := deadLetterApp(t, cfg, mono.WithJetStreamStorageDir(t.TempDir()))
		if err := fw.Start(context.Background()); !errors.Is(err, monoerrors.ErrInvalidConfiguration) {
			t.Errorf("%s: Start: %v, want ErrInvalidConfiguration", stream, err)
		}
		_ = fw.Stop(context.Background())
	}
}

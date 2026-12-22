//go:build integration
// +build integration

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/go-monolith/mono"
	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/helper"
	"github.com/go-monolith/mono/pkg/types"
)

type reminder struct {
	Text string `json:"text"`
}

var sendReminder = helper.StreamConsumerService[reminder]("reminders", "send")

// reminderInbox records what the handlers of all instances received.
type reminderInbox struct {
	mu       sync.Mutex
	received map[string][]time.Time
	msgs     map[string]*mono.Msg
}

func (in *reminderInbox) count(text string) int {
	in.mu.Lock()
	defer in.mu.Unlock()
	return len(in.received[text])
}

func (in *reminderInbox) handle(_ context.Context, reminders []reminder, msgs []*mono.Msg) error {
	in.mu.Lock()
	defer in.mu.Unlock()
	for i, r := range reminders {
		in.received[r.Text] = append(in.received[r.Text], time.Now())
		in.msgs[r.Text] = msgs[i]
		if err := msgs[i].Ack(); err != nil {
			return err
		}
	}
	return nil
}

func newReminderInbox() *reminderInbox {
	return &reminderInbox{received: map[string][]time.Time{}, msgs: map[string]*mono.Msg{}}
}

func reminderConfig(retention mono.RetentionPolicy) mono.StreamConsumerConfig {
	return mono.StreamConsumerConfig{
		Stream:         mono.StreamConfig{Name: "REMINDERS", Retention: retention},
		Fetch:          mono.FetchConfig{BatchSize: 5, Timeout: 200 * time.Millisecond},
		DelayedPublish: true,
	}
}

func startReminders(t *testing.T, inbox *reminderInbox, cfg mono.StreamConsumerConfig, opts ...mono.MonoFrameworkOption) mono.MonoApplication {
	t.Helper()
	fw, err := mono.NewMonoApplication(append(opts, mono.WithCustomLogger(&noOpsLogger{}))...)
	if err != nil {
		t.Fatalf("NewMonoApplication: %v", err)
	}
	m := &testModule{name: "reminders"}
	m.registerServicesFunc = func(c mono.ServiceContainer) error { return sendReminder.Register(c, cfg, inbox.handle) }
	if err := fw.Register(m); err != nil {
		t.Fatalf("Register: %v", err)
	}
	startWorkerPoolApp(t, fw)
	return fw
}

func embedded(dir string) []mono.MonoFrameworkOption {
	return []mono.MonoFrameworkOption{mono.WithNATSDontListen(), mono.WithNATSInProcessConn(), mono.WithJetStreamStorageDir(dir)}
}

func waitReminder(t *testing.T, inbox *reminderInbox, text string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for inbox.count(text) == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%q was not delivered", text)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestIntegration_DelayedPublish_DeliveredOnceAfterTheDelay(t *testing.T) {
	for name, retention := range map[string]mono.RetentionPolicy{"limits": types.LimitsPolicy, "work-queue": types.WorkQueuePolicy} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			inbox := newReminderInbox()
			fw := startReminders(t, inbox, reminderConfig(retention), embedded(t.TempDir())...)
			services := fw.Services("reminders")

			const delay = 1500 * time.Millisecond
			start := time.Now()
			ack, err := sendReminder.Publish(ctx, services, reminder{"later"}, helper.WithDelay(delay), helper.WithMsgID("later 1.*"))
			if err != nil {
				t.Fatalf("Publish: %v", err)
			}
			again, err := sendReminder.Publish(ctx, services, reminder{"later"}, helper.WithDelay(delay), helper.WithMsgID("later 1.*"))
			if err != nil || !again.Duplicate() || helper.DelayedID(again) != helper.DelayedID(ack) {
				t.Errorf("retried publish: %+v, %v; want a duplicate with the same id", again, err)
			}
			if _, err := sendReminder.Publish(ctx, services, reminder{"now"}); err != nil {
				t.Fatalf("Publish without a delay: %v", err)
			}
			if _, err := sendReminder.Publish(ctx, services, reminder{"past"}, helper.WithDeliverAt(start.Add(-time.Hour))); err != nil {
				t.Fatalf("Publish in the past: %v", err)
			}
			waitReminder(t, inbox, "now")
			waitReminder(t, inbox, "past")
			waitReminder(t, inbox, "later")
			if waited := inbox.received["later"][0].Sub(start); waited < delay {
				t.Errorf("delivered after %v, before the delay of %v", waited, delay)
			}
			time.Sleep(time.Second)
			for _, text := range []string{"now", "past", "later"} {
				if n := inbox.count(text); n != 1 {
					t.Errorf("%q was delivered %d times", text, n)
				}
			}
			if id, ok := types.DelayedID(inbox.msgs["later"]); !ok || id != helper.DelayedID(ack) || id != helper.DelayedIDForMsgID("later 1.*") {
				t.Errorf("message id %q, %v; ack id %q", id, ok, helper.DelayedID(ack))
			}
			if _, ok := types.DelayedID(inbox.msgs["now"]); ok {
				t.Error("a message without a delay is reported as delayed")
			}
			if err := sendReminder.CancelDelayed(ctx, services, helper.DelayedID(ack)); !errors.Is(err, monoerrors.ErrDelayedMessageNotFound) {
				t.Errorf("cancel after delivery: %v", err)
			}
		})
	}
}

func TestIntegration_DelayedPublish_Cancel(t *testing.T) {
	ctx := context.Background()
	inbox := newReminderInbox()
	fw := startReminders(t, inbox, reminderConfig(types.WorkQueuePolicy), embedded(t.TempDir())...)
	services := fw.Services("reminders")
	ids := map[string]string{}
	for _, text := range []string{"cancelled", "kept"} {
		ack, err := sendReminder.Publish(ctx, services, reminder{text}, helper.WithDelay(1500*time.Millisecond))
		if err != nil {
			t.Fatalf("Publish: %v", err)
		}
		ids[text] = helper.DelayedID(ack)
	}
	if err := sendReminder.CancelDelayed(ctx, services, "*"); !errors.Is(err, monoerrors.ErrInvalidConfiguration) {
		t.Errorf("cancel of every message: %v", err)
	}
	if err := sendReminder.CancelDelayed(ctx, services, ids["cancelled"]); err != nil {
		t.Fatalf("CancelDelayed: %v", err)
	}
	waitReminder(t, inbox, "kept")
	time.Sleep(time.Second)
	if n := inbox.count("cancelled"); n != 0 {
		t.Errorf("the cancelled message was delivered %d times", n)
	}
}

// The delay goes on while the application, and with it the server, is down.
func TestIntegration_DelayedPublish_SurvivesRestart(t *testing.T) {
	inbox := newReminderInbox()
	dir := t.TempDir()
	first := startReminders(t, inbox, reminderConfig(types.WorkQueuePolicy), embedded(dir)...)
	now := time.Now()
	for text, delay := range map[string]time.Duration{"due while down": time.Second, "due after": 5 * time.Second} {
		if _, err := sendReminder.Publish(context.Background(), first.Services("reminders"), reminder{text}, helper.WithDeliverAt(now.Add(delay))); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}
	if err := first.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	time.Sleep(time.Until(now.Add(1500 * time.Millisecond)))
	if n := inbox.count("due while down"); n != 0 {
		t.Fatalf("delivered %d times before the restart: the test proves nothing", n)
	}
	startReminders(t, inbox, reminderConfig(types.WorkQueuePolicy), embedded(dir)...)
	waitReminder(t, inbox, "due while down")
	waitReminder(t, inbox, "due after")
	if at := inbox.received["due after"][0]; at.Before(now.Add(5 * time.Second)) {
		t.Errorf("delivered %v early", now.Add(5*time.Second).Sub(at))
	}
	time.Sleep(time.Second)
	for _, text := range []string{"due while down", "due after"} {
		if n := inbox.count(text); n != 1 {
			t.Errorf("%q was delivered %d times", text, n)
		}
	}
}

func TestIntegration_DelayedPublish_TwoInstances(t *testing.T) {
	srv, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true, JetStream: true, StoreDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		t.Fatal("server not ready")
	}
	t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
	ext := mono.WithNATSExternalServer(types.ExternalNATSConfig{URLs: []string{srv.ClientURL()}})
	inbox := newReminderInbox()
	first := startReminders(t, inbox, reminderConfig(types.LimitsPolicy), ext)
	startReminders(t, inbox, reminderConfig(types.LimitsPolicy), ext)
	const n = 20
	for i := range n {
		if _, err := sendReminder.Publish(context.Background(), first.Services("reminders"), reminder{fmt.Sprint(i)}, helper.WithDelay(time.Second)); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}
	for i := range n {
		waitReminder(t, inbox, fmt.Sprint(i))
	}
	time.Sleep(time.Second)
	for i := range n {
		if got := inbox.count(fmt.Sprint(i)); got != 1 {
			t.Errorf("message %d was delivered %d times", i, got)
		}
	}
}

func TestIntegration_DelayedPublish_NotEnabled(t *testing.T) {
	cfg := reminderConfig(types.LimitsPolicy)
	cfg.DelayedPublish = false
	fw := startReminders(t, newReminderInbox(), cfg, embedded(t.TempDir())...)
	_, err := sendReminder.Publish(context.Background(), fw.Services("reminders"), reminder{"later"}, helper.WithDelay(time.Hour))
	if !errors.Is(err, monoerrors.ErrDelayedPublishNotEnabled) {
		t.Errorf("Publish: %v, want ErrDelayedPublishNotEnabled", err)
	}
}

// Enabling it on a service that is deployed updates its stream and its
// consumer in place, without delivering handled messages again.
func TestIntegration_DelayedPublish_EnabledOnExistingService(t *testing.T) {
	inbox := newReminderInbox()
	dir := t.TempDir()
	cfg := reminderConfig(types.LimitsPolicy)
	cfg.DelayedPublish = false
	first := startReminders(t, inbox, cfg, embedded(dir)...)
	if _, err := sendReminder.Publish(context.Background(), first.Services("reminders"), reminder{"before"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	waitReminder(t, inbox, "before")
	waitAcknowledged(t, first, "REMINDERS", "reminders-send", 1)
	if err := first.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	second := startReminders(t, inbox, reminderConfig(types.LimitsPolicy), embedded(dir)...)
	if _, err := sendReminder.Publish(context.Background(), second.Services("reminders"), reminder{"later"}, helper.WithDelay(time.Second)); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	waitReminder(t, inbox, "later")
	if n := inbox.count("before"); n != 1 {
		t.Errorf("the handled message was delivered %d times", n)
	}
}

// A consumer module publishes and cancels through its dependency under strict
// boundaries, and cannot reach the delayed subjects of an undeclared module.
func TestIntegration_DelayedPublish_StrictBoundaries(t *testing.T) {
	ctx := context.Background()
	inbox := newReminderInbox()
	fw, err := mono.NewMonoApplication(append(embedded(t.TempDir()), mono.WithCustomLogger(&noOpsLogger{}), mono.WithStrictModuleBoundaries())...)
	if err != nil {
		t.Fatal(err)
	}
	provider := &testModule{name: "reminders"}
	provider.registerServicesFunc = func(c mono.ServiceContainer) error {
		return sendReminder.Register(c, reminderConfig(types.LimitsPolicy), inbox.handle)
	}
	consumer := &delayedConsumerModule{}
	stranger := &testModule{name: "stranger"}
	for _, m := range []mono.Module{provider, consumer, stranger} {
		if err := fw.Register(m); err != nil {
			t.Fatal(err)
		}
	}
	startWorkerPoolApp(t, fw)
	ack, err := sendReminder.Publish(ctx, consumer.services, reminder{"x"}, helper.WithDelay(time.Hour))
	if err != nil {
		t.Fatalf("Publish through a dependency: %v", err)
	}
	if err := sendReminder.CancelDelayed(ctx, consumer.services, helper.DelayedID(ack)); err != nil {
		t.Errorf("CancelDelayed through a dependency: %v", err)
	}
	subject := types.DelayedSubject("reminders", "send", "x")
	if err := fw.EventBus("stranger").Publish(subject, nil); !errors.Is(err, monoerrors.ErrModuleBoundaryViolation) {
		t.Errorf("publish to an undeclared module's delayed subject: %v", err)
	}
	for _, pattern := range []string{subject, "mono.>", "mono.*.>", "mono.*.reminders.send.*", "mono.delayed.>"} {
		if _, err := fw.EventBus("stranger").Subscribe(pattern, func(context.Context, *mono.Msg) {}); !errors.Is(err, monoerrors.ErrModuleBoundaryViolation) {
			t.Errorf("subscribe to %s by another module: %v", pattern, err)
		}
	}
	if err := fw.EventBus("consumer").Publish(subject, nil); err != nil {
		t.Errorf("publish to a dependency's delayed subject: %v", err)
	}
}

type delayedConsumerModule struct{ services mono.ServiceContainer }

func (m *delayedConsumerModule) Name() string                { return "consumer" }
func (m *delayedConsumerModule) Start(context.Context) error { return nil }
func (m *delayedConsumerModule) Stop(context.Context) error  { return nil }
func (m *delayedConsumerModule) Dependencies() []string      { return []string{"reminders"} }
func (m *delayedConsumerModule) SetDependencyServiceContainer(_ string, c mono.ServiceContainer) {
	m.services = c
}

// Replacing DelayedPublish with AllowMsgSchedules, together with a change of
// the subjects, neither loses the messages that wait nor delivers them early.
func TestIntegration_DelayedPublish_SwitchedOff(t *testing.T) {
	for name, retention := range map[string]mono.RetentionPolicy{"limits": types.LimitsPolicy, "work-queue": types.WorkQueuePolicy} {
		t.Run(name, func(t *testing.T) {
			inbox := newReminderInbox()
			dir := t.TempDir()
			first := startReminders(t, inbox, reminderConfig(retention), embedded(dir)...)
			due := time.Now().Add(4 * time.Second)
			if _, err := sendReminder.Publish(context.Background(), first.Services("reminders"), reminder{"later"}, helper.WithDeliverAt(due)); err != nil {
				t.Fatalf("Publish: %v", err)
			}
			if err := first.Stop(context.Background()); err != nil {
				t.Fatalf("Stop: %v", err)
			}
			cfg := reminderConfig(retention)
			cfg.DelayedPublish = false
			cfg.Stream.AllowMsgSchedules = true
			cfg.Stream.Subjects = []string{"services.reminders.send", "services.reminders.send.>", "extra.x"}
			startReminders(t, inbox, cfg, embedded(dir)...)
			waitReminder(t, inbox, "later")
			if at := inbox.received["later"][0]; at.Before(due) {
				t.Errorf("delivered %v early", due.Sub(at))
			}
			time.Sleep(time.Second)
			if n := inbox.count("later"); n != 1 {
				t.Errorf("delivered %d times", n)
			}
		})
	}
}

// DelayedPublish can be enabled in the same deployment that adds a service to
// the work-queue stream, also one that is set up before the existing service.
func TestIntegration_DelayedPublish_EnabledWhileAddingAService(t *testing.T) {
	dir := t.TempDir()
	inbox := newReminderInbox()
	cfg := reminderConfig(types.WorkQueuePolicy)
	cfg.DelayedPublish = false
	first := startReminders(t, inbox, cfg, embedded(dir)...)
	if err := first.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	fw := newWorkerPoolApp(t, mono.WithJetStreamStorageDir(dir))
	m := &testModule{name: "reminders"}
	m.registerServicesFunc = func(c mono.ServiceContainer) error {
		added := reminderConfig(types.WorkQueuePolicy)
		added.DelayedPublish = false
		added.Stream.AllowMsgSchedules = true
		if err := c.RegisterStreamConsumerService("added-first", added, func(context.Context, []*mono.Msg) error { return nil }); err != nil {
			return err
		}
		return sendReminder.Register(c, reminderConfig(types.WorkQueuePolicy), inbox.handle)
	}
	if err := fw.Register(m); err != nil {
		t.Fatalf("Register: %v", err)
	}
	startWorkerPoolApp(t, fw)
	if _, err := sendReminder.Publish(context.Background(), fw.Services("reminders"), reminder{"later"}, helper.WithDelay(500*time.Millisecond)); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	waitReminder(t, inbox, "later")
}

func TestIntegration_DelayedPublish_SubjectsThatCoverEachOther(t *testing.T) {
	inbox := newReminderInbox()
	cfg := reminderConfig(types.LimitsPolicy)
	cfg.Stream.Subjects = []string{"tasks.>", "tasks.urgent"}
	fw := startReminders(t, inbox, cfg, embedded(t.TempDir())...)
	if _, err := sendReminder.Publish(context.Background(), fw.Services("reminders"), reminder{"later"}, helper.WithDelay(500*time.Millisecond)); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	waitReminder(t, inbox, "later")
}

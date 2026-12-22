//go:build integration
// +build integration

package integration_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/go-monolith/mono"
	"github.com/go-monolith/mono/pkg/types"
)

// pinnedRun records what the handlers of several instances do.
type pinnedRun struct {
	mu       sync.Mutex
	handled  []int    // payloads in the order they were acknowledged
	by       []string // the instance that did it, index-aligned
	running  map[string]bool
	overlaps int
	calls    map[string]int
}

func newPinnedRun() *pinnedRun {
	return &pinnedRun{running: map[string]bool{}, calls: map[string]int{}}
}

func (r *pinnedRun) snapshot() (handled []int, by []string, overlaps int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.handled), slices.Clone(r.by), r.overlaps
}

func (r *pinnedRun) count() int {
	handled, _, _ := r.snapshot()
	return len(handled)
}

func (r *pinnedRun) enter(instance string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls[instance]++
	r.running[instance] = true
	if len(r.running) > 1 {
		r.overlaps++
	}
}

func (r *pinnedRun) leave(instance string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.running, instance)
}

func (r *pinnedRun) ack(instance string, msg *mono.Msg) error {
	n, err := strconv.Atoi(string(msg.Data))
	if err != nil {
		return err
	}
	r.mu.Lock()
	r.handled = append(r.handled, n)
	r.by = append(r.by, instance)
	r.mu.Unlock()
	return msg.Ack()
}

func pinnedConfig(batch int, ttl time.Duration) mono.StreamConsumerConfig {
	return mono.StreamConsumerConfig{
		Stream:   mono.StreamConfig{Name: "LEDGER"},
		Consumer: mono.ConsumerConfig{PinnedTTL: ttl, MaxDeliver: 10},
		Fetch:    mono.FetchConfig{BatchSize: batch, Timeout: 200 * time.Millisecond},
		Delivery: types.DeliveryPinned,
	}
}

// startPinned starts one instance whose handler calls handle between entering
// and leaving.
func startPinned(t *testing.T, ext mono.MonoFrameworkOption, run *pinnedRun, instance string, cfg mono.StreamConsumerConfig, handle func(msgs []*mono.Msg) error) mono.MonoApplication {
	t.Helper()
	m := &testModule{name: "ledger"}
	m.registerServicesFunc = func(c mono.ServiceContainer) error {
		return c.RegisterStreamConsumerService("apply", cfg, func(_ context.Context, msgs []*mono.Msg) error {
			run.enter(instance)
			defer run.leave(instance)
			return handle(msgs)
		})
	}
	fw := newExternalApp(t, ext, m)
	startWorkerPoolApp(t, fw)
	return fw
}

func publishNumbers(t *testing.T, app mono.MonoApplication, from, to int) {
	t.Helper()
	for i := from; i < to; i++ {
		publishDurably(t, app, &mono.Msg{Subject: "services.ledger.apply", Data: []byte(strconv.Itoa(i))})
	}
}

func wantSequence(t *testing.T, got []int, n int) {
	t.Helper()
	want := make([]int, n)
	for i := range want {
		want[i] = i
	}
	if !slices.Equal(got, want) {
		t.Errorf("handled %v, want 0..%d in order", got, n-1)
	}
}

// One instance handles everything, in order; a clean stop hands over at once.
func TestIntegration_PinnedDelivery_OneInstanceAndHandOver(t *testing.T) {
	for _, batch := range []int{1, 10} {
		t.Run(strconv.Itoa(batch), func(t *testing.T) {
			ext := plainExternalServer(t)
			run := newPinnedRun()
			const ttl = 20 * time.Second // the test would time out waiting for it
			apps := map[string]mono.MonoApplication{}
			for _, name := range []string{"a", "b"} {
				apps[name] = startPinned(t, ext, run, name, pinnedConfig(batch, ttl), func(msgs []*mono.Msg) error {
					for _, msg := range msgs {
						if err := run.ack(name, msg); err != nil {
							return err
						}
					}
					return nil
				})
			}
			publishNumbers(t, apps["a"], 0, 50)
			eventually(t, "the first messages", func() bool { return run.count() == 50 })
			_, by, _ := run.snapshot()
			active, standby := by[0], "a"
			if active == "a" {
				standby = "b"
			}
			if slices.Contains(by, standby) {
				t.Fatalf("both instances handled messages: %v", by)
			}
			for name, app := range apps {
				if s := consumerStats(t, app, "apply"); s.PinnedClientID == "" || s.Active != (name == active) {
					t.Errorf("stats of %s: pinned %q, active %v; %s is active", name, s.PinnedClientID, s.Active, active)
				}
			}

			if err := apps[active].Stop(context.Background()); err != nil {
				t.Fatalf("Stop: %v", err)
			}
			stopped := time.Now()
			publishNumbers(t, apps[standby], 50, 100)
			waitWithin(t, 5*time.Second, func() bool { return run.count() == 100 }, "the standby did not take over at once")
			t.Logf("taken over within %v", time.Since(stopped).Round(time.Millisecond))
			handled, by, overlaps := run.snapshot()
			wantSequence(t, handled, 100)
			if overlaps != 0 || slices.Contains(by[50:], active) {
				t.Errorf("overlaps %d, handled by %v", overlaps, by[50:])
			}
		})
	}
}

// An instance that dies is replaced after PinnedTTL.
func TestIntegration_PinnedDelivery_TakeOverFromADeadInstance(t *testing.T) {
	ext := plainExternalServer(t)
	run := newPinnedRun()
	apps := map[string]mono.MonoApplication{}
	for _, name := range []string{"a", "b"} {
		apps[name] = startPinned(t, ext, run, name, pinnedConfig(1, 2*time.Second), func(msgs []*mono.Msg) error { return run.ack(name, msgs[0]) })
	}
	publishNumbers(t, apps["a"], 0, 5)
	eventually(t, "the first messages", func() bool { return run.count() == 5 })
	_, by, _ := run.snapshot()
	active, standby := by[0], "a"
	if active == "a" {
		standby = "b"
	}
	// Give the server time to record the last acknowledgement, then cut the
	// active instance off as a crash does.
	time.Sleep(200 * time.Millisecond)
	apps[active].EventBus("").(interface{ Conn() *nats.Conn }).Conn().Close()
	publishNumbers(t, apps[standby], 5, 10)
	waitWithin(t, 10*time.Second, func() bool { return run.count() == 10 }, "the standby did not take over")
	handled, by, _ := run.snapshot()
	wantSequence(t, handled, 10)
	if slices.Contains(by[5:], active) {
		t.Errorf("handled by %v", by)
	}
}

// A handler that runs longer than PinnedTTL keeps its instance active, also
// when its batch was not full: the messages that arrive meanwhile are neither
// handled by the other instance nor lost to a keepalive pull.
func TestIntegration_PinnedDelivery_HandlerLongerThanTTL(t *testing.T) {
	for _, batch := range []int{1, 10} {
		t.Run(strconv.Itoa(batch), func(t *testing.T) {
			ext := plainExternalServer(t)
			run := newPinnedRun()
			const ttl = 1200 * time.Millisecond
			cfg := pinnedConfig(batch, ttl)
			cfg.Consumer.MaxDeliver = 1 // a message taken by a keepalive pull would never come back
			apps := map[string]mono.MonoApplication{}
			for _, name := range []string{"a", "b"} {
				apps[name] = startPinned(t, ext, run, name, cfg, func(msgs []*mono.Msg) error {
					if string(msgs[0].Data) == "0" {
						time.Sleep(3 * ttl)
					}
					for _, msg := range msgs {
						if err := run.ack(name, msg); err != nil {
							return err
						}
					}
					return nil
				})
			}
			publishNumbers(t, apps["a"], 0, 1)
			eventually(t, "the long handler", func() bool {
				run.mu.Lock()
				defer run.mu.Unlock()
				return len(run.running) == 1
			})
			publishNumbers(t, apps["a"], 1, 30)
			eventually(t, "all messages", func() bool { return run.count() == 30 })
			handled, by, overlaps := run.snapshot()
			wantSequence(t, handled, 30)
			if overlaps != 0 {
				t.Errorf("two instances handled at once %d times", overlaps)
			}
			for _, name := range by {
				if name != by[0] {
					t.Fatalf("the pin moved: %v", by)
				}
			}
		})
	}
}

// With a batch size of 1 a message that fails holds back the ones after it.
func TestIntegration_PinnedDelivery_OrderThroughFailures(t *testing.T) {
	ext := plainExternalServer(t)
	run := newPinnedRun()
	var mu sync.Mutex
	failed := map[string]bool{}
	fw := startPinned(t, ext, run, "a", pinnedConfig(1, 5*time.Second), func(msgs []*mono.Msg) error {
		data := string(msgs[0].Data)
		mu.Lock()
		first := !failed[data]
		failed[data] = true
		mu.Unlock()
		if n, _ := strconv.Atoi(data); n%3 == 0 && first {
			return errors.Join(errors.New("not this time"), msgs[0].Nak())
		}
		return run.ack("a", msgs[0])
	})
	publishNumbers(t, fw, 0, 20)
	eventually(t, "all messages", func() bool { return run.count() == 20 })
	handled, _, _ := run.snapshot()
	wantSequence(t, handled, 20)
}

// The mode of a deployed consumer can be changed both ways, and the consumer
// goes on where it was.
func TestIntegration_PinnedDelivery_ChangedOnAnExistingConsumer(t *testing.T) {
	ext := plainExternalServer(t)
	run := newPinnedRun()
	for i, delivery := range []types.DeliveryMode{types.DeliveryShared, types.DeliveryPinned, types.DeliveryShared} {
		cfg := pinnedConfig(5, 0)
		cfg.Delivery = delivery
		fw := startPinned(t, ext, run, "a", cfg, func(msgs []*mono.Msg) error {
			for _, msg := range msgs {
				if err := run.ack("a", msg); err != nil {
					return err
				}
			}
			return nil
		})
		publishNumbers(t, fw, i*10, (i+1)*10)
		eventually(t, "the messages of this version", func() bool { return run.count() == (i+1)*10 })
		waitAcknowledged(t, fw, "LEDGER", "ledger-apply", uint64((i+1)*10))
		if s := consumerStats(t, fw, "apply"); (s.PinnedClientID != "") != (delivery == types.DeliveryPinned) {
			t.Errorf("%v: pinned client %q", delivery, s.PinnedClientID)
		}
		if err := fw.Stop(context.Background()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
	}
	handled, _, _ := run.snapshot()
	wantSequence(t, handled, 30)
}

// Stopping the active instance under load hands over at once too: a batch it
// was sent while stopping does not hold the standby up for AckWait.
func TestIntegration_PinnedDelivery_HandOverUnderLoad(t *testing.T) {
	for _, batch := range []int{1, 10} {
		t.Run(strconv.Itoa(batch), func(t *testing.T) {
			ext := plainExternalServer(t)
			run := newPinnedRun()
			start := func(name string) mono.MonoApplication {
				return startPinned(t, ext, run, name, pinnedConfig(batch, 20*time.Second), func(msgs []*mono.Msg) error {
					time.Sleep(3 * time.Millisecond)
					for _, msg := range msgs {
						if err := run.ack(name, msg); err != nil {
							return err
						}
					}
					return nil
				})
			}
			lastBy := func() string {
				_, by, _ := run.snapshot()
				return by[len(by)-1]
			}
			apps := map[string]mono.MonoApplication{"0": start("0")}
			const total = 6000
			publishNumbers(t, apps["0"], 0, total)
			eventually(t, "the first messages", func() bool { return run.count() > 0 })
			// AckWait is 30s and PinnedTTL 20s: a stall would show.
			for i := 1; i <= 15 && run.count() < total-500; i++ {
				next := strconv.Itoa(i)
				apps[next] = start(next)
				active := lastBy()
				if err := apps[active].Stop(context.Background()); err != nil {
					t.Fatalf("Stop: %v", err)
				}
				waitWithin(t, 5*time.Second, func() bool { return lastBy() == next }, "stop "+next+": the standby did not take over at once")
			}
			waitWithin(t, 60*time.Second, func() bool { return run.count() >= total }, "not every message was handled")
			handled, _, overlaps := run.snapshot()
			if overlaps != 0 {
				t.Errorf("two instances handled at once %d times", overlaps)
			}
			if batch == 1 {
				wantSequence(t, handled, total)
			}
		})
	}
}

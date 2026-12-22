//go:build integration
// +build integration

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/nats-io/nats.go"

	"github.com/go-monolith/mono"
	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/helper"
	"github.com/go-monolith/mono/pkg/types"
)

var (
	batchPlace = helper.StreamConsumerService[undecodableOrder]("orders", "place")
	batchPay   = helper.StreamConsumerService[undecodableOrder]("orders", "pay")
	batchOther = helper.StreamConsumerService[undecodableOrder]("orders", "other")
	batchPlain = helper.StreamConsumerService[undecodableOrder]("orders", "plain")
)

// startBatchApp runs "place" and "pay" on the stream ORDERS, which allows
// batches, "other" on a second one that does, and "plain" on one that does not.
func startBatchApp(t *testing.T, opts ...mono.MonoFrameworkOption) mono.MonoApplication {
	t.Helper()
	fw := newWorkerPoolApp(t, append(opts, mono.WithJetStreamStorageDir(t.TempDir()))...)
	m := &testModule{name: "orders"}
	m.registerServicesFunc = func(c mono.ServiceContainer) error {
		for _, r := range []struct {
			def    helper.StreamConsumerDefinition[undecodableOrder]
			stream string
			atomic bool
		}{{batchPlace, "ORDERS", true}, {batchPay, "ORDERS", true}, {batchOther, "OTHER", true}, {batchPlain, "PLAIN", false}} {
			cfg := mono.StreamConsumerConfig{Stream: mono.StreamConfig{Name: r.stream, AllowAtomicPublish: r.atomic}}
			if err := r.def.Register(c, cfg, func(_ context.Context, _ []undecodableOrder, msgs []*mono.Msg) error {
				for _, msg := range msgs {
					if err := msg.Ack(); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				return err
			}
		}
		return nil
	}
	if err := fw.Register(m); err != nil {
		t.Fatalf("Register: %v", err)
	}
	startWorkerPoolApp(t, fw)
	return fw
}

func TestIntegration_AtomicBatch(t *testing.T) {
	ctx := context.Background()
	fw := startBatchApp(t)
	bus := fw.EventBus("orders")
	order := undecodableOrder{ID: 1}

	ack, err := helper.PublishBatch(ctx, bus,
		helper.BatchService(batchPlace, order, helper.WithMsgID("place-1")),
		helper.BatchService(batchPay, order, helper.WithMsgID("pay-1")),
		helper.BatchService(batchPlace, undecodableOrder{ID: 2}, helper.WithMsgID("place-2")))
	if err != nil {
		t.Fatalf("PublishBatch: %v", err)
	}
	if ack.Stream() != "ORDERS" || ack.Count() != 3 || ack.Sequence() != 3 {
		t.Errorf("ack: stream %s, count %d, sequence %d", ack.Stream(), ack.Count(), ack.Sequence())
	}
	for seq, subject := range map[uint64]string{1: "services.orders.place", 2: "services.orders.pay", 3: "services.orders.place"} {
		msg, err := conflictStream(t, fw, "ORDERS").GetMsg(ctx, seq)
		if err != nil || msg.Subject != subject {
			t.Errorf("message %d: %+v, %v; want subject %s", seq, msg, err, subject)
		}
	}
	if ack, err := helper.PublishBatch(ctx, bus, helper.BatchService(batchOther, order)); err != nil || ack.Count() != 1 {
		t.Errorf("a batch of one message: %v, %v", ack, err)
	}
	waitAcknowledged(t, fw, "ORDERS", "orders-pay", 2)

	tooMany := make([]helper.BatchItem, types.MaxBatchMessages+1)
	for i := range tooMany {
		tooMany[i] = helper.BatchService(batchPlace, order)
	}
	for name, tc := range map[string]struct {
		items []helper.BatchItem
		want  error
	}{
		"retry of a stored batch": {[]helper.BatchItem{
			helper.BatchService(batchPlace, order, helper.WithMsgID("place-1")), helper.BatchService(batchPay, order, helper.WithMsgID("pay-1")),
			helper.BatchService(batchPlace, undecodableOrder{ID: 2}, helper.WithMsgID("place-2")),
		}, monoerrors.ErrBatchDuplicate},
		"one message is a duplicate": {[]helper.BatchItem{
			helper.BatchService(batchPay, order), helper.BatchService(batchPlace, order, helper.WithMsgID("place-1")), helper.BatchService(batchPay, order),
		}, monoerrors.ErrBatchDuplicate},
		"one message is rejected": {[]helper.BatchItem{
			helper.BatchService(batchPlace, order),
			helper.BatchMsg(&types.Msg{Subject: "services.orders.pay", Header: types.Header{"Nats-Expected-Last-Sequence": {"999"}}}),
			helper.BatchService(batchPlace, order),
		}, nil},
		"two streams":                {[]helper.BatchItem{helper.BatchService(batchPlace, order), helper.BatchService(batchOther, order)}, monoerrors.ErrBatchAcrossStreams},
		"a subject without a stream": {[]helper.BatchItem{helper.BatchService(batchPlace, order), helper.BatchMsg(&types.Msg{Subject: "nowhere"})}, nil},
		"too many messages":          {tooMany, monoerrors.ErrBatchTooLarge},
		"stream without batches":     {[]helper.BatchItem{helper.BatchService(batchPlain, order), helper.BatchService(batchPlain, order)}, monoerrors.ErrBatchNotEnabled},
		"payload too large": {[]helper.BatchItem{helper.BatchService(batchPlace, order),
			helper.BatchMsg(&types.Msg{Subject: "services.orders.pay", Data: make([]byte, 2<<20)})}, nats.ErrMaxPayload},
	} {
		t.Run(name, func(t *testing.T) {
			before := fmt.Sprint(streamMsgs(t, fw, "ORDERS"), streamMsgs(t, fw, "OTHER"), streamMsgs(t, fw, "PLAIN"))
			_, err := helper.PublishBatch(ctx, bus, tc.items...)
			if err == nil || tc.want != nil && !errors.Is(err, tc.want) {
				t.Errorf("err = %v, want %v", err, tc.want)
			}
			if after := fmt.Sprint(streamMsgs(t, fw, "ORDERS"), streamMsgs(t, fw, "OTHER"), streamMsgs(t, fw, "PLAIN")); after != before {
				t.Errorf("stored messages went from %s to %s", before, after)
			}
		})
	}
}

// The largest batch is stored whole.
func TestIntegration_AtomicBatch_LargestSize(t *testing.T) {
	fw := startBatchApp(t)
	items := make([]helper.BatchItem, types.MaxBatchMessages)
	for i := range items {
		items[i] = helper.BatchService(batchPlace, undecodableOrder{ID: i})
	}
	ack, err := helper.PublishBatch(context.Background(), fw.EventBus("orders"), items...)
	if err != nil || ack.Count() != len(items) || streamMsgs(t, fw, "ORDERS") != uint64(len(items)) {
		t.Errorf("ack %+v, err %v, stored %d", ack, err, streamMsgs(t, fw, "ORDERS"))
	}
}

// Every subject of a batch is held to the module's boundaries.
func TestIntegration_AtomicBatch_StrictBoundaries(t *testing.T) {
	fw := newWorkerPoolApp(t, mono.WithJetStreamStorageDir(t.TempDir()), mono.WithStrictModuleBoundaries())
	provider := &testModule{name: "orders"}
	provider.registerServicesFunc = func(c mono.ServiceContainer) error {
		return batchPlace.Register(c, mono.StreamConsumerConfig{
			Stream: mono.StreamConfig{Name: "ORDERS", Subjects: []string{"services.orders.place", "own.x"}, AllowAtomicPublish: true},
		}, func(context.Context, []undecodableOrder, []*mono.Msg) error { return nil })
	}
	for _, m := range []mono.Module{provider, &testModule{name: "stranger"}} {
		if err := fw.Register(m); err != nil {
			t.Fatal(err)
		}
	}
	startWorkerPoolApp(t, fw)
	batch := []helper.BatchItem{helper.BatchMsg(&types.Msg{Subject: "own.x"}), helper.BatchService(batchPlace, undecodableOrder{ID: 1})}
	if _, err := helper.PublishBatch(context.Background(), fw.EventBus("stranger"), batch...); !errors.Is(err, monoerrors.ErrModuleBoundaryViolation) {
		t.Errorf("undeclared module: %v, want ErrModuleBoundaryViolation", err)
	}
	if got := streamMsgs(t, fw, "ORDERS"); got != 0 {
		t.Errorf("%d messages stored", got)
	}
	if _, err := helper.PublishBatch(context.Background(), fw.EventBus("orders"), batch...); err != nil {
		t.Errorf("the module itself: %v", err)
	}
}

// Registrations of one stream that disagree on batches are rejected: the one
// set up last would win.
func TestIntegration_AtomicBatch_RegistrationsMustAgree(t *testing.T) {
	fw := newWorkerPoolApp(t, mono.WithJetStreamStorageDir(t.TempDir()))
	defer func() { _ = fw.Stop(context.Background()) }()
	m := &testModule{name: "orders"}
	m.registerServicesFunc = func(c mono.ServiceContainer) error {
		for name, atomic := range map[string]bool{"a": true, "b": false} {
			if err := c.RegisterStreamConsumerService(name, mono.StreamConsumerConfig{Stream: mono.StreamConfig{Name: "ORDERS", AllowAtomicPublish: atomic}},
				func(context.Context, []*mono.Msg) error { return nil }); err != nil {
				return err
			}
		}
		return nil
	}
	if err := fw.Register(m); err != nil {
		t.Fatal(err)
	}
	if err := fw.Start(context.Background()); !errors.Is(err, monoerrors.ErrInvalidConfiguration) {
		t.Errorf("Start: %v, want ErrInvalidConfiguration", err)
	}
}

// The server's limit of batches in progress is reported the same for a batch
// of one message and of several, as one that can be published again.
func TestIntegration_AtomicBatch_TooManyInProgress(t *testing.T) {
	fw := startBatchApp(t)
	bus := fw.EventBus("orders")
	for i := range 50 { // batches that are never committed
		if err := bus.PublishMsg(&types.Msg{Subject: "services.orders.place", Header: types.Header{
			types.HeaderNatsBatchID: {fmt.Sprint("open-", i)}, types.HeaderNatsBatchSequence: {"1"},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	for _, size := range []int{1, 2} {
		items := make([]helper.BatchItem, size)
		for i := range items {
			items[i] = helper.BatchService(batchPlace, undecodableOrder{ID: i})
		}
		if _, err := helper.PublishBatch(context.Background(), bus, items...); !errors.Is(err, monoerrors.ErrBatchIncomplete) {
			t.Errorf("batch of %d: %v, want ErrBatchIncomplete", size, err)
		}
	}
	if got := streamMsgs(t, fw, "ORDERS"); got != 0 {
		t.Errorf("%d messages stored", got)
	}
}

---
title: "Stream Consumer Services"
description: "Stream consumer services handle work that must not be lost, with durable JetStream messages and explicit acknowledgement."
---

A stream consumer service is for work that must not be lost. The sender **publishes** a message, which the server stores on disk (a JetStream *stream*); the provider's handler receives messages in batches and **acknowledges** each one when it is done. A message that is not acknowledged is delivered again.

```
order module                         JetStream stream                 archive module
     │  Publish(ctx, message)        ┌───────────────┐   batches      │
     │ ────────────────────────────▶ │ stored on disk│ ─────────────▶ │ handler
     │ ◀──── stored (sequence) ───── │               │ ◀──── Ack ──── │
     ▼ continues at once             └───────────────┘
```

## At a Glance

| | |
|---|---|
| **The sender gets** | "Stored", with the stream's sequence number. Never the handler's result |
| **Stored on disk** | Yes. Messages survive a crash or a restart of the application |
| **Delivery** | At least once: a message can arrive more than once, so handlers must be idempotent |
| **If the handler fails** | The message is delivered again, up to `MaxDeliver` times (3 by default) |
| **Handlers** | One batch at a time per instance |
| **Across instances** | Yes: all instances share the messages (or [one is active](#one-active-instance)) |
| **Who acknowledges** | Your handler, message by message |
| **Needs JetStream** | Yes |

**Use it when** losing a message is not acceptable (orders, payments, anything another system relies on), when work should be retried, or when messages are handled in batches.

**Choose another kind when** the caller needs the result ([Request-Reply](request-reply.md)), or a lost message does not matter ([Queue Group](queue-group.md)).

:::caution
**Requires JetStream.** Enable it with `mono.WithJetStreamStorageDir(dir)`. Without it, registering the service fails and `Start` returns an error wrapping `monoerrors.ErrJetStreamNotEnabled`.
:::

## Provide the Service

```go
// archive/contract/contract.go
type ArchiveRequest struct {
    OrderID string `json:"order_id"`
}

var ArchiveOrder = helper.StreamConsumerService[ArchiveRequest]("archive", "archive-order")
```

```go
// archive/module.go
func (m *ArchiveModule) RegisterServices(container mono.ServiceContainer) error {
    return contract.ArchiveOrder.Register(container,
        mono.StreamConsumerConfig{
            Stream: mono.StreamConfig{Name: "archive-orders"},
            Fetch:  mono.FetchConfig{BatchSize: 100, Timeout: 10 * time.Second},
        },
        m.handleArchiveOrders,
    )
}

// reqs[i] belongs to msgs[i]. The handler acknowledges each message itself.
func (m *ArchiveModule) handleArchiveOrders(ctx context.Context, reqs []contract.ArchiveRequest, msgs []*mono.Msg) error {
    for i, req := range reqs {
        if err := m.archive(ctx, &req); err != nil {
            msgs[i].Nak() // deliver again
            continue
        }
        msgs[i].Ack() // done
    }
    return nil
}
```

## Publish to the Service

```go
ack, err := archivecontract.ArchiveOrder.Publish(ctx, m.archive,
    archivecontract.ArchiveRequest{OrderID: "ORD-001"},
    helper.WithMsgID("archive-ORD-001"), // makes a retry safe
)
if err != nil {
    return err
}
fmt.Printf("Stored in %s at sequence %d\n", ack.Stream(), ack.Sequence())
```

A publish error does not prove that the message was not stored (the answer may have been lost). With `helper.WithMsgID`, publishing the same message again stores it once: derive the ID from the message's identity, such as the order ID.

## How It Behaves

### Acknowledging messages

| Call | Effect |
|------|--------|
| `msg.Ack()` | Done. The message is not delivered again |
| `msg.Nak()` | Failed. Deliver it again now |
| `msg.NakWithDelay(d)` | Failed. Deliver it again after `d` |
| `msg.Term()` | Give up on this message: never deliver it again |
| `msg.InProgress()` | Still working: restart the acknowledgement timer |

A message that is neither acknowledged nor terminated within `AckWait` (30 seconds by default) is delivered again. The handler's returned error is only logged; it does not acknowledge or reject anything.

### The stream and its consumer

- **`Stream.Name` is required.** The framework creates the stream, or updates it, at `Start`. Its subjects default to the service's own (`services.<module>.<service>` and below).
- **Retention** decides when a stored message is removed: `mono.LimitsPolicy` (the default) keeps messages until the stream's limits remove them, so they can be replayed; `mono.WorkQueuePolicy` removes a message once it is acknowledged.
- **The position survives restarts.** The service reads through a durable consumer named `<module>-<service>`, so after a restart it carries on where it stopped.
- **Some settings cannot be changed later**, for example the storage type. The API reference explains [what to do instead](../../api/container.md#changing-a-streams-storage-type-or-retention).

### Messages that cannot be decoded

With a typed handler, a message whose payload does not unmarshal is left out of the batch; the handler gets the others. The message is delivered again until `MaxDeliver` is reached. To remove it at its first delivery and keep a copy, use `TerminateUndecodable` (see [Dead letters](#dead-letters)).

## Options

Each option below is one field of `StreamConsumerConfig`. The details are in the API reference.

### Dead letters

After `MaxDeliver` deliveries without an acknowledgement, the server stops delivering a message. The framework always logs that at Error. To **keep** such messages, set `DeadLetter`:

```go
mono.StreamConsumerConfig{
    Stream:     mono.StreamConfig{Name: "orders", Retention: mono.WorkQueuePolicy},
    Consumer:   mono.ConsumerConfig{MaxDeliver: 5},
    DeadLetter: &types.DeadLetterConfig{TerminateUndecodable: true},
}
```

The message is then copied, with headers that say where it came from and why, to the stream `MONO_DEAD_LETTERS` or to a subject you choose. See [Dead Letters](../../api/container.md#dead-letters).

### Delayed messages

With `DelayedPublish: true` on the service, a sender can ask for a message to be delivered later: a reminder, a payment timeout, the next step of a long process. The server keeps the message until then, so it survives a restart.

```go
ack, err := contract.SendReminder.Publish(ctx, services, payload, helper.WithDelay(15*time.Minute))

// No longer needed:
err = contract.SendReminder.CancelDelayed(ctx, services, helper.DelayedID(ack))
```

See [Delayed Messages](../../api/container.md#delayed-messages) for the rules, in particular how stream limits affect a waiting message.

### One active instance

By default every instance pulls from the same consumer, so with several instances messages are handled at the same time and out of order. With `Delivery: types.DeliveryPinned`, one instance handles all messages in stream order and the others stand by, taking over when it stops:

```go
mono.StreamConsumerConfig{
    Stream:   mono.StreamConfig{Name: "ledger"},
    Fetch:    mono.FetchConfig{BatchSize: 1},
    Delivery: types.DeliveryPinned,
}
```

See [One Active Instance](../../api/container.md#one-active-instance), including why `BatchSize: 1` matters when order must survive failures.

### Several messages, all or none

`helper.PublishBatch` stores a group of messages in one stream, or none of them, for streams with `AllowAtomicPublish: true`:

```go
_, err := helper.PublishBatch(ctx, m.eventBus,
    helper.BatchEvent(contract.OrderCreatedV1, created, helper.WithMsgID("created-"+id)),
    helper.BatchService(contract.ChargeCard, charge, helper.WithMsgID("charge-"+id)),
)
```

See [Atomic Batches](../../api/container.md#atomic-batches).

## Watching a Consumer

`app.StreamConsumerStats(ctx)` reports, for each stream consumer service, how many messages are waiting, how many await acknowledgement, how many were redelivered or given up, and whether the consumer still exists. See [StreamConsumerStats](../../api/framework.md#streamconsumerstats).

## Without a Contract

```go
// Provider
container.RegisterStreamConsumerService("archive-order",
    mono.StreamConsumerConfig{Stream: mono.StreamConfig{Name: "archive-orders"}},
    func(ctx context.Context, msgs []*mono.Msg) error {
        for _, msg := range msgs {
            var req ArchiveRequest
            if err := json.Unmarshal(msg.Data, &req); err != nil {
                msg.Term() // malformed: retrying cannot help
                continue
            }
            if err := m.archive(ctx, &req); err != nil {
                msg.NakWithDelay(5 * time.Second)
                continue
            }
            msg.Ack()
        }
        return nil
    },
)

// Consumer
client, err := m.archive.GetStreamConsumerService("archive-order")
if err != nil {
    return err
}
ack, err := client.Publish(ctx, requestBytes)
```

## See Also

- [RegisterStreamConsumerService](../../api/container.md#registerstreamconsumerservice) and [GetStreamConsumerService](../../api/container.md#getstreamconsumerservice) in the API reference
- [Event Stream Consumers](../consumers/event-stream-consumer.md), the same durability for events
- [Services overview](index.md)

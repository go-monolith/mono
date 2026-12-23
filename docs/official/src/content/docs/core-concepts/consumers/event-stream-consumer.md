---
title: "Event Stream Consumers (JetStream)"
description: "Durable event consumption through JetStream: every event is delivered, also those published while the consumer was not running."
---

An event stream consumer gets **every** event, also the ones published while it was not running. The server stores the events on disk (a JetStream *stream*), delivers them in batches, and delivers an event again until the handler acknowledges it.

```
order module                      JetStream stream                    audit module
     │  EventStreamPublish        ┌───────────────┐    batches        │
     │ ─────────────────────────▶ │ stored on disk│ ────────────────▶ │ handler
     │ ◀──── stored (sequence) ── │               │ ◀───── Ack ────── │
     ▼ continues at once          └───────────────┘
```

## At a Glance

| | |
|---|---|
| **Built on** | JetStream |
| **Stored on disk** | Yes. Events survive a crash or a restart of the application |
| **Delivery** | At least once: an event can arrive more than once, so handlers must be idempotent |
| **Handler receives** | A batch of events |
| **If the handler fails** | The event is delivered again until it is acknowledged |
| **Handlers** | One batch at a time per instance |
| **Across instances** | Yes: the instances of a module share its events (or [one is active](#one-active-instance)) |
| **Acknowledgement** | Required: the handler acknowledges each event |
| **Needs JetStream** | Yes |

**Use it for** events another module must not miss: payments, orders, audit trails. Also when old events should be replayed, or handled in batches.

**Use an [Event Consumer](event-consumer.md) instead** when an occasional lost event is acceptable and you want the simplest setup.

The emitter publishes these events with `EventStreamPublish` (see [Emitting Events](index.md#emitting-events)).

:::caution
**Requires JetStream.** Enable it with `mono.WithJetStreamStorageDir(dir)`. Without it, registering the consumer fails and `Start` returns an error wrapping `monoerrors.ErrJetStreamNotEnabled`.
:::

## Typed Handler (Recommended)

```go
import (
    "github.com/go-monolith/mono/pkg/helper"

    "myapp/modules/order/contract" // the emitter's contract package
)

func (m *AuditModule) RegisterEventConsumers(registry mono.EventRegistry) error {
    config := mono.StreamConsumerConfig{
        Stream: mono.StreamConfig{
            Name:      "order-events", // named after the event, shared by its consumers
            Retention: mono.InterestPolicy,
        },
        Fetch: mono.FetchConfig{BatchSize: 10},
    }

    return helper.RegisterTypedEventStreamConsumer(registry, contract.OrderCreatedV1, config, m.handleOrderEvents, m)
}

// events[i] belongs to msgs[i]. The handler acknowledges each event itself.
func (m *AuditModule) handleOrderEvents(ctx context.Context, events []contract.OrderCreatedEvent, msgs []*mono.Msg) error {
    for i, event := range events {
        if err := m.auditLog(ctx, event); err != nil {
            msgs[i].NakWithDelay(5 * time.Second) // try again later
            continue
        }
        msgs[i].Ack() // done
    }
    return nil
}
```

## Raw Handler (Run-Time Lookup)

```go
func (m *AuditModule) RegisterEventConsumers(registry mono.EventRegistry) error {
    eventDef, ok := registry.GetEventByName("OrderCreated", "v1", "order")
    if !ok {
        return fmt.Errorf("event not found")
    }

    config := mono.StreamConsumerConfig{
        Stream: mono.StreamConfig{Name: "order-events", Retention: mono.InterestPolicy},
        Fetch:  mono.FetchConfig{BatchSize: 10, Timeout: 5 * time.Second},
    }

    return registry.RegisterEventStreamConsumer(eventDef, config, m.handleOrderEvents, m)
}

func (m *AuditModule) handleOrderEvents(ctx context.Context, msgs []*mono.Msg) error {
    for _, msg := range msgs {
        var event OrderCreatedEvent
        if err := json.Unmarshal(msg.Data, &event); err != nil {
            msg.Term() // malformed: retrying cannot help
            continue
        }
        if err := m.auditLog(ctx, event); err != nil {
            msg.NakWithDelay(5 * time.Second)
            continue
        }
        msg.Ack()
    }
    return nil
}
```

## How It Behaves

### Acknowledging events

| Call | Effect |
|------|--------|
| `msg.Ack()` | Done. The event is not delivered again |
| `msg.Nak()` | Failed. Deliver it again now |
| `msg.NakWithDelay(d)` | Failed. Deliver it again after `d` |
| `msg.Term()` | Give up on this event: never deliver it again |
| `msg.InProgress()` | Still working: restart the acknowledgement timer |

An event that is neither acknowledged nor terminated within `AckWait` (30 seconds by default) is delivered again. The handler's returned error is only logged; it does not acknowledge or reject anything.

### The stream and its consumer

- **`Stream.Name` is required.** The framework creates the stream, or updates it, at `Start`, with the event's subject.
- **Retention** decides when a stored event is removed: `mono.LimitsPolicy` (the default) keeps events until the stream's limits remove them, so they can be replayed; `mono.InterestPolicy` removes an event once every consumer has acknowledged it; `mono.WorkQueuePolicy` removes it once it is acknowledged, and allows only one consumer per event.
- **The position survives restarts.** Each registration reads through a durable consumer named `<consumer-module>-<event-module>-<event>-<version>`, for example `audit-order-OrderCreated-v1`. After a restart it carries on where it stopped.
- **By default there is no limit on deliveries**, so an event that always fails is delivered again and again. Set `Consumer.MaxDeliver` to stop after a number of attempts.

### Several modules consuming the same event

An event's subject belongs to one stream. Modules that consume the same event must therefore use the **same** `Stream.Name`, with `mono.InterestPolicy` or `mono.LimitsPolicy`; each module then gets every event, through its own durable consumer. Naming the stream after the event (`order-events`), not after the consumer, makes that natural.

| A second module registers the same event with | Result |
|---|---|
| The same stream name, interest or limits retention | Works: both modules get every event |
| Its own stream name | `Start` fails with `ErrStreamSubjectsOverlap` |
| The same stream name, work-queue retention | `Start` fails with `ErrWorkQueueConsumerConflict` |

Registrations that share a stream must also agree on its storage type.

### Events that cannot be decoded

With a typed handler, an event whose payload does not unmarshal is left out of the batch; the handler gets the others. The event stays in the stream and is delivered again. To remove it at its first delivery and keep a copy, use `TerminateUndecodable` (see [Dead letters](#dead-letters)).

## Options

### Dead letters

Once an event has been delivered `Consumer.MaxDeliver` times without an acknowledgement, the server stops delivering it. The framework logs that at Error. To **keep** such events, set `DeadLetter`, together with `MaxDeliver`:

```go
mono.StreamConsumerConfig{
    Stream:     mono.StreamConfig{Name: "order-events", Retention: mono.InterestPolicy},
    Consumer:   mono.ConsumerConfig{MaxDeliver: 5},
    DeadLetter: &types.DeadLetterConfig{TerminateUndecodable: true},
}
```

See [Dead Letters](../../api/container.md#dead-letters).

### One active instance

By default every instance of the consuming module pulls events, so with several instances events are handled at the same time and out of order. With `Delivery: types.DeliveryPinned`, one instance handles all events in stream order and the others stand by, taking over when it stops. See [One Active Instance](../../api/container.md#one-active-instance).

## Watching a Consumer

`app.StreamConsumerStats(ctx)` reports, for each event stream consumer, how many events are waiting, how many await acknowledgement, how many were redelivered or given up, and whether the consumer still exists. See [StreamConsumerStats](../../api/framework.md#streamconsumerstats).

## See Also

- [RegisterEventStreamConsumer](../../api/eventregistry.md#registereventstreamconsumer) in the API reference
- [Upgrading Legacy Consumers](../../api/eventregistry.md#upgrading-legacy-consumers), if you upgrade from v0.0.11 or earlier
- [Stream Consumer Services](../services/stream-consumer.md), the same durability for services
- [Event Consumers overview](index.md)

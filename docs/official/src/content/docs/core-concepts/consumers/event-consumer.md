---
title: "Event Consumers (NATS Core)"
description: "Fire-and-forget event consumption over NATS Core: events are handled as they happen, without persistence."
---

An event consumer gets events **as they happen**. The emitter publishes, every module that registered a consumer receives the event, and nothing is stored: an event published while a consumer is not running is lost for that consumer. In exchange it is simple and fast.

```
order module          Publish(OrderCreatedV1)
     │ ──────────────────────────────────────────┬──────────────────────┐
     ▼ continues at once                         ▼                      ▼
                                          notification            analytics
                                          handler runs            handler runs
```

## At a Glance

| | |
|---|---|
| **Built on** | NATS Core (publish/subscribe) |
| **Stored on disk** | No |
| **Delivery** | At most once: an event nobody was listening for is gone |
| **Handler receives** | One event |
| **If the handler fails** | The error is logged. The event is not delivered again |
| **Handlers** | One event at a time per instance, in arrival order (opt in to more) |
| **Across instances** | Yes: the instances of a module share its events, each event to one of them |
| **Acknowledgement** | None. `msg.Ack()` does nothing here |
| **Needs JetStream** | No |

**Use it for** live updates, notifications, metrics: reactions where an occasional lost event is acceptable.

**Use an [Event Stream Consumer](event-stream-consumer.md) instead** when every event must be handled, or when events should be replayed or handled in batches.

The emitter publishes these events with `Publish` (see [Emitting Events](index.md#emitting-events)).

## Typed Handler (Recommended)

Import the emitter's contract package and register with `helper.RegisterTypedEventConsumer`. The payload arrives decoded:

```go
import (
    "github.com/go-monolith/mono/pkg/helper"

    "myapp/modules/order/contract" // the emitter's contract package
)

func (m *NotificationModule) RegisterEventConsumers(registry mono.EventRegistry) error {
    return helper.RegisterTypedEventConsumer(
        registry,
        contract.OrderCreatedV1,
        m.handleOrderCreated,
        m,
    )
}

func (m *NotificationModule) handleOrderCreated(ctx context.Context, event contract.OrderCreatedEvent, msg *mono.Msg) error {
    return m.sendEmail(ctx, event.OrderID, event.CustomerID)
}
```

## Raw Handler (Run-Time Lookup)

Without importing the emitter, find the event by name and decode the payload yourself:

```go
func (m *NotificationModule) RegisterEventConsumers(registry mono.EventRegistry) error {
    eventDef, ok := registry.GetEventByName("OrderCreated", "v1", "order")
    if !ok {
        return fmt.Errorf("event not found: OrderCreated.v1 from order")
    }
    return registry.RegisterEventConsumer(eventDef, m.handleOrderCreated, m)
}

func (m *NotificationModule) handleOrderCreated(ctx context.Context, msg *mono.Msg) error {
    var event OrderCreatedEvent
    if err := json.Unmarshal(msg.Data, &event); err != nil {
        return err
    }
    return m.sendEmail(ctx, event.OrderID, event.CustomerID)
}
```

## How It Behaves

### Several instances: queue groups

Every consumer belongs to a queue group, by default named after its module. The instances of a module therefore **share** an event: each event is handled by one of them, not by all. Pass a name to choose the group yourself:

```go
return registry.RegisterEventConsumer(eventDef, m.handleOrderCreated, m, "notification-workers")
```

Two registrations of the same event in one module share the default group, so each event reaches only one of them. Give each its own queue group if both must see every event.

### Ordering and concurrency

By default an instance handles one event at a time, in arrival order. To handle events concurrently, register with options:

```go
return registry.RegisterEventConsumerWithOptions(eventDef, m.handleOrderCreated, m, mono.EventConsumerOptions{
    QueueGroup:     "notification-workers",
    ServiceOptions: mono.ServiceOptions{MaxConcurrency: 16},
})
```

`helper.RegisterTypedEventConsumerWithOptions` does the same for typed handlers. When every worker is busy, events wait; they are not dropped. Order is not kept across instances or with `MaxConcurrency` above 1.

### Errors and panics

The handler's error is logged and nothing else happens: the emitter is not told, and the event is not delivered again. A panic is recovered and logged with its stack; the consumer keeps running.

## See Also

- [RegisterEventConsumer](../../api/eventregistry.md#registereventconsumer) and [RegisterEventConsumerWithOptions](../../api/eventregistry.md#registereventconsumerwithoptions) in the API reference
- [Handler Concurrency](../../api/container.md#handler-concurrency-worker-pools)
- [Event Consumers overview](index.md)

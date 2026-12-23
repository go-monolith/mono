---
title: "Event Consumers"
description: "How modules react to events with NATS Core event consumers and durable JetStream event stream consumers."
---

An event says that something **happened**: an order was created, a payment failed. The module that publishes it (the **emitter**) does not know who listens, and the modules that react to it (the **consumers**) do not depend on the emitter. That is the difference from a [service](../services/index.md), where the caller names the module that does the work.

This page explains how events work and how to emit one. Each way of consuming an event has its own page:

| Consumer | In one sentence | Page |
|----------|-----------------|------|
| **Event Consumer** | Gets events as they happen; an event nobody was listening for is gone | [Event Consumers (NATS Core)](event-consumer.md) |
| **Event Stream Consumer** | Events are stored first; the consumer gets every one, in batches, and acknowledges them | [Event Stream Consumers (JetStream)](event-stream-consumer.md) |

## How Events Work

```
┌───────────────────┐
│   order module    │  1. declares its events in EmitEvents()
│   (emitter)       │  2. publishes OrderCreatedV1
└─────────┬─────────┘
          │
          ▼
  ┌──────────────┐
  │ EventRegistry│   the framework's catalogue of events
  └──────┬───────┘
         │  3. consumers register a handler in RegisterEventConsumers()
   ┌─────┴─────────────────┬──────────────────────┐
   ▼                       ▼                      ▼
┌──────────────┐   ┌──────────────┐       ┌──────────────┐
│ notification │   │  analytics   │       │    audit     │
│  (consumer)  │   │  (consumer)  │       │  (consumer)  │
└──────────────┘   └──────────────┘       └──────────────┘

The order module does not know its consumers.
The consumers do not list the order module in Dependencies().
```

## Events Do Not Create Dependencies

| Aspect | Services | Events |
|--------|----------|--------|
| **Dependency** | The consumer declares the provider in `Dependencies()` | None |
| **Direction** | One caller, one provider | One emitter, any number of consumers |
| **Found through** | The dependency's container | The `EventRegistry` |
| **Startup order** | Provider before consumer | Independent |
| **Who knows whom** | The consumer knows the provider | The emitter does not know its consumers |

A new module can start reacting to an existing event without any change to the emitter.

## Choosing a Consumer

```
May an event be lost (for example while the consumer is restarting)?
├── YES → Event Consumer         live updates, notifications, metrics
└── NO  → Event Stream Consumer  payments, orders, audit trails
```

| | Event Consumer | Event Stream Consumer |
|---|---|---|
| **Built on** | NATS Core | JetStream |
| **Stored on disk** | No | Yes |
| **Delivery** | At most once | At least once |
| **Handler receives** | One event | A batch of events |
| **Acknowledgement** | None | Required, per event |
| **Missed while the consumer is down** | Lost | Delivered when it is back |
| **Replay of old events** | No | Yes |
| **The emitter publishes with** | `Publish` | `EventStreamPublish` |

The two go together: an event that must be stored is published with `EventStreamPublish` and consumed by an event stream consumer.

## Emitting Events

### 1. Define the event

Put the definition and its payload type in the emitter's `contract` package, so consumers can import it without importing the module:

```go
// order/contract/contract.go
import "github.com/go-monolith/mono/pkg/helper"

type OrderCreatedEvent struct {
    OrderID    string  `json:"order_id"`
    CustomerID string  `json:"customer_id"`
    Amount     float64 `json:"amount"`
}

var OrderCreatedV1 = helper.EventDefinition[OrderCreatedEvent](
    "order",        // emitting module
    "OrderCreated", // event name
    "v1",           // version
)
```

The event's subject is `events.<module>.<version>.<event-name>`, here `events.order.v1.order-created`.

### 2. Declare it

```go
type OrderModule struct {
    eventBus mono.EventBus
}

// The framework hands the module its event bus
func (m *OrderModule) SetEventBus(bus mono.EventBus) {
    m.eventBus = bus
}

// The events this module emits
func (m *OrderModule) EmitEvents() []mono.BaseEventDefinition {
    return []mono.BaseEventDefinition{
        contract.OrderCreatedV1.ToBase(),
    }
}
```

### 3. Publish it

```go
event := contract.OrderCreatedEvent{OrderID: order.ID, CustomerID: order.CustomerID, Amount: order.Total}

// For event consumers: sent to whoever is listening now
err := contract.OrderCreatedV1.Publish(m.eventBus, event, nil)

// For event stream consumers: stored by the server first
ack, err := contract.OrderCreatedV1.EventStreamPublish(ctx, m.eventBus, event, nil)
```

## Consuming Events

A consumer module implements `EventConsumerModule` and registers its handlers in `RegisterEventConsumers`. The registry is only valid inside that method; do not keep it.

```go
func (m *NotificationModule) RegisterEventConsumers(registry mono.EventRegistry) error {
    return helper.RegisterTypedEventConsumer(registry, ordercontract.OrderCreatedV1, m.handleOrderCreated, m)
}
```

There are two ways to name the event:

- **Import the contract** (recommended): use the emitter's event definition with the typed helpers, as above. The payload arrives decoded, and a mistake is a compile error.
- **Look it up at run time:** `registry.GetEventByName("OrderCreated", "v1", "order")` returns the definition without importing anything from the emitter; the handler decodes the payload itself.

The pages for [event consumers](event-consumer.md) and [event stream consumers](event-stream-consumer.md) show both.

## Best Practices

**Do**

- Use an event stream consumer for events that must not be lost.
- Make handlers idempotent: a stored event can be delivered more than once.
- Version events (`v1`, `v2`) and add a new version rather than changing a published one.
- Keep event definitions in the emitter's `contract` package.

**Don't**

- Don't use an event to ask another module to do something for you; that is a service.
- Don't keep the `EventRegistry` after `RegisterEventConsumers` returns.
- Don't rely on the order of events across instances or with concurrent handlers.

## Next Steps

- [Event Consumers (NATS Core)](event-consumer.md)
- [Event Stream Consumers (JetStream)](event-stream-consumer.md)
- [EventRegistry API](../../api/eventregistry.md), for every method
- The [event-emitter example](../../../../../../../examples/event-emitter/README.md), for a complete application

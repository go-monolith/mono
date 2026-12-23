---
title: "Services"
description: "A service is something one module does for another module: process a payment, send an email, archive an order."
---

A service is something one module does **for** another module: process a payment, send an email, archive an order. The module that offers it is the **provider**; the module that uses it is the **consumer**, and it must declare the provider as a dependency so the framework starts the provider first.

This page explains what all services have in common. Each kind of service has its own page:

| Kind | In one sentence | Page |
|------|-----------------|------|
| **Request-Reply** | The caller waits for an answer | [Request-Reply Services](request-reply.md) |
| **Queue Group** | Hand work to one of several workers and carry on | [Queue Group Services](queue-group.md) |
| **Stream Consumer** | Work that must not be lost: stored, retried, replayable | [Stream Consumer Services](stream-consumer.md) |
| **Cron** | Work that runs on a schedule, once per occurrence | [Cron Services](cron.md) |
| **Channel** | Go channels between modules of one process | [Channel Services](channel.md) |

If a module only needs to **announce** that something happened, without knowing who reacts, use an event instead: see [Event Consumers](../consumers/index.md).

## Choosing a Kind

```
Does the work run on a schedule?
├── YES → Cron
└── NO → Does the caller need an answer?
    ├── YES → Request-Reply
    │         (Channel only if both modules always run in one process
    │          and you need microsecond latency)
    └── NO → Must the work survive a crash or a restart?
        ├── YES → Stream Consumer
        └── NO  → Queue Group
```

| | Request-Reply | Queue Group | Stream Consumer | Cron | Channel |
|---|---|---|---|---|---|
| **Caller gets** | The handler's answer or error | "Accepted for processing" | "Stored" (a sequence number) | Nothing (no caller) | Whatever the provider sends back |
| **Stored on disk** | No | No | Yes (JetStream) | Yes (JetStream) | No |
| **If the handler fails** | The caller gets the error | Logged; not retried | Redelivered, up to `MaxDeliver` times | Redelivered, up to 3 deliveries | The provider decides |
| **Who acknowledges** | The framework | The framework | Your handler | The framework | Nobody |
| **Works across instances** | Yes | Yes | Yes | Yes | No |
| **Needs JetStream** | No | No | Yes | Yes | No |
| **Typed contract** | Yes | Yes | Yes | No (no caller) | No |

Typical latencies are in [Inter-Module Communication](../inter-module-communication.md#performance-characteristics).

## How a Service Connects Two Modules

```
┌───────────────────────────────────────────────────────────────┐
│                  payment module (provider)                    │
│                                                               │
│   RegisterServices(container)                                 │
│     └─ "process-payment"  → handleProcessPayment()            │
│                                                               │
└───────────────────────────────────────────────────────────────┘
                             ▲
                             │ subject: services.payment.process-payment
                             │
┌───────────────────────────────────────────────────────────────┐
│                   order module (consumer)                     │
│                                                               │
│   Dependencies() → ["payment"]                                │
│   SetDependencyServiceContainer("payment", container)         │
│   contract.Process.Call(ctx, container, request)              │
│                                                               │
└───────────────────────────────────────────────────────────────┘
```

Three things follow from a module using another module's service:

| Step | Effect |
|------|--------|
| The consumer lists the provider in `Dependencies()` | The framework starts the provider before the consumer, and stops it after |
| The framework calls `SetDependencyServiceContainer` | The consumer receives the provider's container, to look services up on |
| The consumer calls the service through that container | The call travels over the embedded NATS server, in one process or across instances |

## Typed Service Contracts (Recommended)

Declare a service once, in the provider's `contract` sub-package, and use the same value on both sides. The service name, the payload types and the encoding are then written in one place, and the consumer never imports the provider's module package:

```go
// payment/contract/contract.go
var Process = helper.RequestReplyService[PaymentRequest, PaymentResponse]("payment", "process-payment")

// payment/module.go (provider)
func (m *PaymentModule) RegisterServices(container mono.ServiceContainer) error {
    return contract.Process.Register(container, m.process)
}

// order/module.go (consumer)
resp, err := paymentcontract.Process.Call(ctx, m.payment, paymentcontract.PaymentRequest{Amount: order.Total})
```

| Contract | Provider | Consumer |
|----------|----------|----------|
| `helper.RequestReplyService[Req, Resp]` | `Register(container, handler)` | `Call(ctx, container, req)` |
| `helper.QueueGroupService[T]` | `Register(container, pairs...)` | `Send(ctx, container, payload)` |
| `helper.StreamConsumerService[T]` | `Register(container, config, handler)` | `Publish(ctx, container, payload)` |

Payloads are encoded as JSON unless you change it with `WithMarshaler` / `WithUnmarshaler`. The [Module Boundaries Guide](../../guides/module-boundaries.md) shows where contracts live and how the framework checks that a module only calls what it declared.

## Declaring the Dependency

A consumer does three things, whatever the kind of service:

```go
type OrderModule struct {
    payment mono.ServiceLookup // the read side of the payment module's container
}

// 1. Declare the dependency
func (m *OrderModule) Dependencies() []string {
    return []string{"payment"}
}

// 2. Receive the provider's container
func (m *OrderModule) SetDependencyServiceContainer(dep string, container mono.ServiceContainer) {
    if dep == "payment" {
        m.payment = container
    }
}

// 3. Call the service (here through a contract)
func (m *OrderModule) createOrder(ctx context.Context, order *Order) error {
    resp, err := paymentcontract.Process.Call(ctx, m.payment, paymentcontract.PaymentRequest{Amount: order.Total})
    if err != nil {
        return fmt.Errorf("payment failed: %w", err)
    }
    m.logger.Info("Payment processed", "txn", resp.TransactionID)
    return nil
}
```

The container a module receives for a dependency is for **looking services up**. Registering on it is a boundary violation; holding it as a `mono.ServiceLookup` makes that a compile error.

### Startup Order

The framework works the order out from `Dependencies()`:

```
Registered:
  order      → depends on payment, inventory
  payment    → no dependencies
  inventory  → no dependencies
  shipping   → depends on order

Start:  payment → inventory → order → shipping
Stop:   shipping → order → inventory → payment   (the reverse)
```

A cycle (`order` depends on `payment`, `payment` on `order`) fails `Start` with an error wrapping `monoerrors.ErrCircularDependency`, which names the chain.

## Without a Contract

A contract wraps the container's own methods, which take the service name as a string and raw bytes. Use them when you cannot share a contract package:

```go
// Provider
func (m *PaymentModule) RegisterServices(container mono.ServiceContainer) error {
    return container.RegisterRequestReplyService("process-payment", m.handleProcessPayment)
}

func (m *PaymentModule) handleProcessPayment(ctx context.Context, req *mono.Msg) ([]byte, error) {
    var request PaymentRequest
    if err := json.Unmarshal(req.Data, &request); err != nil {
        return nil, err
    }
    return json.Marshal(PaymentResponse{TransactionID: generateID(), Status: "approved"})
}

// Consumer
client, err := m.payment.GetRequestReplyService("process-payment")
if err != nil {
    return fmt.Errorf("payment service not available: %w", err)
}
reqData, _ := json.Marshal(PaymentRequest{Amount: order.Total})
resp, err := client.Call(ctx, reqData)
```

`helper.CallRequestReplyService`, `helper.SendQueueGroupService` and `helper.PublishStreamConsumerService` do the encoding for you without a contract. Every method is in the [ServiceContainer API](../../api/container.md).

## Subject Naming

Every service gets a NATS subject, computed by the framework from the module and service names:

```
services.<module>.<service>      for example  services.payment.process-payment
```

You only choose the service name, in kebab-case.

## Services vs Events

| Aspect | Services | Events |
|--------|----------|--------|
| **Coupling** | The consumer depends on the provider | The emitter and its consumers do not know each other |
| **Direction** | One caller, one provider | One emitter, any number of consumers |
| **Answer** | Possible (Request-Reply) | None |
| **Found through** | The dependency's container | The `EventRegistry` |
| **Startup order** | Provider first | Independent |

Use a **service** when the caller knows which module does the work, or needs its answer. Use an **event** when a module reports what happened and leaves the reaction to others. See [Event Consumers](../consumers/index.md).

## Best Practices

**Do**

- Keep each service focused on one job, with a name that says it (`process-payment`, not `handle`).
- Declare every module whose services you call in `Dependencies()`.
- Register and call through a typed contract in `<module>/contract`.
- Pick the kind by what the caller needs: an answer, a hand-off, or durability.

**Don't**

- Don't call another module's Go code directly; go through its services.
- Don't create dependency cycles; move the shared part into a third module, or use an event.
- Don't register on, or otherwise change, a dependency's container.
- Don't share mutable state between modules.

## Next Steps

- Read the page of the kind you need: [Request-Reply](request-reply.md), [Queue Group](queue-group.md), [Stream Consumer](stream-consumer.md), [Cron](cron.md), [Channel](channel.md)
- [Event Consumers](../consumers/index.md), for communication without a dependency
- [ServiceContainer API](../../api/container.md), for every method and option
- The [multi-module example](../../../../../../../examples/multi-module/README.md), for a complete application

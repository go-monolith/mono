# Mono Framework Architecture

An overview of how the framework is built: components, lifecycle, and how modules talk to each other. The rules, limits and reasons are in the [foundation specification](../spec/foundation.md); API details are in the godoc.

## Overview

All modules run in one process and communicate through NATS, embedded by default. A module selection can run some of them in further processes of the same binary (`WithModuleSelection`). Module code does not change when the application connects to an external NATS instead (`WithNATSExternalServer`).

```
┌──────────────────────────────────────────────────────────────┐
│ Application: your modules, middleware and plugins            │
│   order          payment          notification          ...  │
└──────────────────────────────┬───────────────────────────────┘
                               │ dependency views, scoped event bus
┌──────────────────────────────▼───────────────────────────────┐
│ Framework                                                    │
│   MonoApplication    ServiceContainer    EventBus            │
│   lifecycle          EventRegistry       worker pools        │
│   middleware chain   boundary checks     Logger              │
└──────────────────────────────┬───────────────────────────────┘
                               │ in-process connection
┌──────────────────────────────▼───────────────────────────────┐
│ NATS server (embedded, or external)                          │
│   Core: publish/subscribe, request-reply, queue groups       │
│   JetStream (optional): streams, schedules, KV, object store │
└──────────────────────────────────────────────────────────────┘
```

| Component | Purpose | Code |
|-----------|---------|------|
| `MonoApplication` | Registration, `Start`/`Stop`, health, stats, boundary reports | `internal/app` |
| Lifecycle manager | Starts and stops modules, runs handlers, sets up streams, consumers and schedules | `internal/lifecycle` |
| `ServiceContainer` | One per module: registers its services, creates clients for them | `internal/container` |
| `EventBus` | Publish/subscribe, request-reply, access to JetStream; scoped to each module | `internal/eventbus` |
| `EventRegistry` | Event definitions and consumer registrations | `internal/registry` |
| Boundary recorder | Records how modules use each other and detects violations | `internal/boundary` |
| Worker pools | Bounded concurrency per service and event consumer | `internal/workerpool` |
| NATS manager | Embedded server, client connection, TLS, clustering | `internal/nats` |

`pkg/` is the public API and never imports `internal/`. The full tree is in the foundation spec under [Directory Structure](../spec/foundation.md#directory-structure).

## Modules

A module implements `Module` (`Name`, `Start`, `Stop`) and any of these optional interfaces:

| Interface | Adds | Use |
|-----------|------|-----|
| `DependentModule` | `Dependencies`, `SetDependencyServiceContainer` | Call other modules |
| `ServiceProviderModule` | `RegisterServices` | Offer services |
| `ServiceConsumerModule` | `ConsumeServices` | Declare the contracts it calls, checked at start |
| `EventBusAwareModule` | `SetEventBus` | Use the event bus |
| `EventEmitterModule` | `EmitEvents` (and `SetEventBus`) | Declare the events it emits |
| `EventConsumerModule` | `RegisterEventConsumers` | Handle events |
| `HealthCheckableModule` | `Health` | Report health |
| `JetStreamRequiredModule` | `RequiresJetStream` | Fail the start without JetStream |
| `UsePluginModule` | `SetPlugin` | Receive plugins |

Two more kinds are registered like modules but run outside the dependency order:

- **`PluginModule`** starts first and stops last. Built in: `kv-jetstream`, `fs-jetstream`.
- **`MiddlewareModule`** starts after the plugins and hooks into module lifecycle, registrations and outgoing messages. Built in: `requestid`, `accesslog`, `audit`.

How to structure a module: [Hexagonal Architecture Guide](hexagonal-architecture.md).

## Lifecycle

### Start

1. Wait for JetStream, when it is enabled.
2. Start plugins, then middleware.
3. Resolve the dependency order and collect `EmitEvents()` of every module.
4. For each module, in dependency order:
   1. Create its `ServiceContainer`
   2. `SetPlugin`
   3. `SetDependencyServiceContainer`
   4. Validate `ConsumeServices()`
   5. `SetEventBus`
   6. `RegisterServices`
   7. `RegisterEventConsumers`
   8. `Start`
5. Start the channel service routers.
6. Create NATS subscriptions, streams, consumers and schedules.

Services answer only after step 6, so a module cannot call another one from its `Start`. When a step fails, everything started is stopped in reverse order and `Start` may be called again.

### Stop

1. Fetch loops take no new batches; their running handlers finish.
2. Subscriptions are drained and worker pools emptied, module by module in reverse dependency order.
3. The runtime context that handlers receive is cancelled.
4. Modules stop in reverse dependency order, then middleware, then plugins.
5. The NATS connection is drained and the embedded server stopped.

Timeouts and a `Stop` that does not return: [Starting and Stopping](../spec/foundation.md#starting-and-stopping).

## Communication

### Services

A service has one provider. The caller must declare the provider as a dependency.

| Kind | Use it for | Delivery | Answer |
|------|------------|----------|--------|
| **Channel** | Lowest latency (~µs), bidirectional, always in-process | Go channel | Through the channel |
| **Request-reply** | A result the caller waits for (~1ms) | At most once | Response or error |
| **Queue group** | Asynchronous work, one instance per group handles a message | At most once, no redelivery | ACK that the message was accepted (default mode) |
| **Stream consumer** | Work that must survive a restart; batches | At least once (JetStream) | Stored in the stream |
| **Cron** | Recurring or one-shot jobs, one occurrence across the cluster | At least once (JetStream) | None |

Request-reply, queue group and stream consumer services are declared once as a typed contract, which provider and caller share:

```go
// payment/contract
var Process = helper.RequestReplyService[ProcessPaymentRequest, ProcessPaymentResponse]("payment", "process")

// provider, in RegisterServices
return contract.Process.Register(container, m.process)

// caller, with the container received for "payment"
resp, err := paymentcontract.Process.Call(ctx, container, req)
```

```
caller            NATS             worker pool        handler
  │── request ─────▶│                   │                │
  │                 │── dispatch ──────▶│── run ────────▶│
  │◀── response or error ───────────────┴────────────────│
```

A full worker pool rejects the request with `ErrServiceOverloaded`. The caller's deadline travels with the request and bounds the handler's context.

### Events

An event has one emitter and any number of consumers, which the emitter does not know.

```go
// order/contract
var OrderCreatedV1 = helper.EventDefinition[OrderCreatedEvent]("order", "OrderCreated", "v1")

// emitter: declared in EmitEvents(), then published
err := contract.OrderCreatedV1.Publish(bus, event, nil)

// consumer, in RegisterEventConsumers
return helper.RegisterTypedEventConsumer(registry, ordercontract.OrderCreatedV1, m.handleOrderCreated, m)
```

| Consumer | Registered with | Delivery |
|----------|-----------------|----------|
| **Event consumer** | `helper.RegisterTypedEventConsumer` | NATS Core: low latency, lost when nobody listens |
| **Event stream consumer** | `helper.RegisterTypedEventStreamConsumer` | JetStream: persistent, batches, at least once, acknowledged by the handler |

## Subjects

| Category | Pattern | Example |
|----------|---------|---------|
| Service | `services.<module>.<service>` | `services.payment.process` |
| Event | `events.<module>.<version>.<event-name>` | `events.order.v1.order-created` |
| Framework | `_mono.` (reserved), `mono.delayed.`, `mono.dead-letter.`, `mono.dead-letter-cleanup.` | `mono.dead-letter.<stream>.<consumer>` |

Tokens are kebab-case. Wildcards are allowed in subscriptions only, for example `events.order.>`.

## See Also

- [Foundation Specification](../spec/foundation.md): rules, limits and decisions
- [Hexagonal Architecture Guide](hexagonal-architecture.md): structuring a module
- [Documentation site](https://gomono.dev): user guides
- [Examples](../../examples/): runnable applications
- [API reference](https://pkg.go.dev/github.com/go-monolith/mono)

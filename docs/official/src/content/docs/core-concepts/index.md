---
title: "🧠 Core Concepts"
description: "The ideas the Mono Framework is built on: modules, services, events and the architecture."
---

This section explains the ideas the framework is built on. Read it once and the API reference will make sense.

## The Idea in One Minute

A Mono application is **one Go program made of modules**. Modules do not call each other's code. They send messages through a NATS server that runs inside the same process:

```
┌────────────────────────── your application (one binary) ──────────────────────────┐
│                                                                                   │
│   ┌───────────┐        ┌───────────┐        ┌───────────┐        ┌───────────┐    │
│   │   order   │        │  payment  │        │   email   │        │   audit   │    │
│   │  module   │        │  module   │        │  module   │        │  module   │    │
│   └─────┬─────┘        └─────┬─────┘        └─────┬─────┘        └─────┬─────┘    │
│         │   services: "do this for me"            │                    │          │
│         │   events:   "this happened"             │                    │          │
│   ══════╧════════════════════╧════════════════════╧════════════════════╧══════    │
│                         embedded NATS server (messaging)                          │
│                         JetStream (optional: stores messages on disk)             │
└───────────────────────────────────────────────────────────────────────────────────┘
```

Because modules only exchange messages, the same code runs as a single process on a laptop and as several instances that share the work in production.

## The Concepts

### 1. [Modules](modules.md)

A module is a unit of your application with a name, a `Start` and a `Stop`. It may also offer services, call other modules, and emit or consume events.

- **Read it to learn:** the module interface, the lifecycle, and the optional interfaces a module can implement.

### 2. [Services](services/index.md)

A service is something one module does for another. The caller names the provider and depends on it, so the framework starts the provider first. There are five kinds, each with its own page:

| Kind | Use it when | Page |
|------|-------------|------|
| Request-Reply | The caller needs the answer | [Request-Reply Services](services/request-reply.md) |
| Queue Group | Work is handed off and may be lost in a crash | [Queue Group Services](services/queue-group.md) |
| Stream Consumer | Work must not be lost | [Stream Consumer Services](services/stream-consumer.md) |
| Cron | Work runs on a schedule | [Cron Services](services/cron.md) |
| Channel | Two modules of one process exchange a high volume | [Channel Services](services/channel.md) |

### 3. [Event Consumers](consumers/index.md)

An event announces that something happened. The emitter does not know who listens, and consumers do not depend on the emitter. There are two ways to consume one:

| Consumer | Use it when | Page |
|----------|-------------|------|
| Event Consumer | An occasional lost event is acceptable | [Event Consumers (NATS Core)](consumers/event-consumer.md) |
| Event Stream Consumer | Every event must be handled | [Event Stream Consumers (JetStream)](consumers/event-stream-consumer.md) |

### 4. [Inter-Module Communication](inter-module-communication.md)

One page that compares the six ways modules communicate (four kinds of service, two kinds of event consumer) and helps you choose.

### 5. [Architecture](architecture.md)

How the pieces fit together: the embedded NATS server, JetStream, the startup and shutdown sequence, and subject naming.

## Suggested Reading Order

1. **[Modules](modules.md)**: how an application is structured.
2. **[Services](services/index.md)**: how modules call each other, then the page of the kind you need.
3. **[Event Consumers](consumers/index.md)**: how modules react to each other without depending on each other.
4. **[Inter-Module Communication](inter-module-communication.md)**: come back here whenever you have to choose a pattern.
5. **[Architecture](architecture.md)**: when you want to know what happens underneath.

## Key Principles

### Modules are the unit of organization

Each module has one responsibility, can be tested on its own, and has its own start and stop.

### Modules communicate only through messages

A module reaches another through a **service** or an **event**, never by calling its Go code or sharing its state. This is what keeps modules independent and lets the application run on several instances.

### The framework owns the lifecycle

You register modules; the framework works out the start order from their dependencies, starts them, routes messages, and stops everything in the reverse order.

### Start with the simplest pattern

Request-Reply covers most calls between modules. Add durability (Stream Consumer, Event Stream Consumer) where a lost message would be a real problem, not everywhere.

## Common Questions

**When should I create a new module?**

When a part of the application has a distinct responsibility that could be developed and tested on its own: orders, payments, notifications.

**Can modules call each other directly?**

They can, since it is all Go, but then the framework cannot see or check the call, and the modules can no longer run on different instances. Use a service or an event. The framework records boundary crossings (`app.ModuleBoundaries()`), `WithStrictModuleBoundaries()` rejects them, and `monotest.CheckImports` checks the import rule. See the [Module Boundaries Guide](../guides/module-boundaries.md).

**How do I declare that a module needs another?**

```go
func (m *OrderModule) Dependencies() []string {
    return []string{"payment"}
}
```

The framework then starts `payment` before `order`. See [Declaring the Dependency](services/index.md#declaring-the-dependency).

**What is the difference between a service and an event?**

A service is a request to one known module ("charge this card"). An event is a statement of fact to whoever is interested ("an order was created"). See [Services or Events?](inter-module-communication.md#services-or-events).

**Do I need to run a NATS server?**

No. By default the application starts its own NATS server inside the process. Several instances can form a cluster (`WithNATSClustering`), and an application can instead connect to a NATS server you operate (`WithNATSExternalServer`). See the [Framework API](../api/framework.md#withnatsexternalserver) and the [Clustering Guide](../guides/clustering.md).

**Can I scale only some modules?**

Yes. Start the same binary again with `MONO_MODULES=image,pdf` and `MONO_NATS_STATELESS=true`. It then runs only these modules, joins the cluster of the main applications, and shares the work with them. See the [Module Selection guide](../guides/module-selection.md).

**Do I need JetStream?**

Only for what stores messages: stream consumer services, cron services and event stream consumers. Enable it with `WithJetStreamStorageDir`.

## Next Steps

- [Modules](modules.md)
- [Services](services/index.md)
- [Event Consumers](consumers/index.md)
- Working code: the [basic example](../../../../../../examples/basic/README.md) and the [multi-module example](../../../../../../examples/multi-module/README.md)

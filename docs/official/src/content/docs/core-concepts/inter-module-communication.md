---
title: "Inter-Module Communication"
description: "How modules communicate through services and events, and how to choose between the patterns."
---

Modules never call each other's Go code. They talk in one of two ways, and this page helps you pick:

- **Services:** one module asks another to do something. The caller names the provider and depends on it.
- **Events:** a module announces that something happened. Whoever is interested reacts, and nobody depends on anybody.

Each pattern has its own page with examples; this page compares them.

## Services or Events?

| | Services | Events |
|---|---|---|
| **What it expresses** | "Do this for me" | "This happened" |
| **Creates a dependency** | Yes: the consumer lists the provider in `Dependencies()` | No |
| **Who receives it** | The one provider | Every module that registered a consumer |
| **Startup order** | The provider starts first | Independent |
| **Found through** | The dependency's `ServiceContainer` | The `EventRegistry` |
| **Read more** | [Services](services/index.md) | [Event Consumers](consumers/index.md) |

Use a **service** when the caller knows which module does the work, or needs its answer. Use an **event** when the module only reports a fact and leaves the reaction to others.

## The Six Patterns

### Services

| Pattern | The caller gets | Stored on disk | Use it for | Page |
|---------|-----------------|----------------|------------|------|
| **Request-Reply** | The answer | No | Calls whose result is needed | [Request-Reply Services](services/request-reply.md) |
| **Queue Group** | "Accepted" | No | Background work that may be lost in a crash | [Queue Group Services](services/queue-group.md) |
| **Stream Consumer** | "Stored" | Yes | Work that must not be lost | [Stream Consumer Services](services/stream-consumer.md) |
| **Channel** | The provider's reply | No | High-volume exchange inside one process | [Channel Services](services/channel.md) |

A [Cron Service](services/cron.md) is registered like these, but it is run by a schedule, not called by another module, so it is not a way for modules to communicate and is left out of this page.

### Events

| Pattern | Stored on disk | Delivery | Use it for | Page |
|---------|----------------|----------|------------|------|
| **Event Consumer** | No | At most once | Live updates, notifications | [Event Consumers (NATS Core)](consumers/event-consumer.md) |
| **Event Stream Consumer** | Yes | At least once | Events nobody may miss | [Event Stream Consumers (JetStream)](consumers/event-stream-consumer.md) |

## Choosing the Right Pattern

```
Does the caller know which module does the work?
│
├── YES → a service
│   ├── Caller needs the answer?            → Request-Reply
│   │     (same process, microseconds matter → Channel)
│   └── No answer needed
│       ├── Must survive a crash?           → Stream Consumer
│       └── Otherwise                       → Queue Group
│
└── NO, it only announces what happened → an event
    ├── An event may be lost?               → Event Consumer
    └── Every event must be handled?        → Event Stream Consumer
```

### Examples

| Scenario | Pattern | Dependency |
|----------|---------|------------|
| Charge a card and use the result | Request-Reply | Yes |
| Send a welcome email | Queue Group | Yes |
| Archive every order, without losing one | Stream Consumer | Yes |
| Remind a customer in 15 minutes | Stream Consumer with a [delayed message](services/stream-consumer.md#delayed-messages) | Yes |
| Feed clicks to an in-process analytics module | Channel | Yes |
| Show "order created" in a live dashboard | Event Consumer | No |
| Keep an audit trail of every order | Event Stream Consumer | No |

## Who Acknowledges a Message

The patterns differ in who confirms that a message was handled, which decides what happens when a handler fails:

| Pattern | Acknowledged by | When the handler fails |
|---------|-----------------|------------------------|
| Request-Reply | The framework: the reply | The caller gets the error |
| Queue Group | The framework, before the handler runs | Logged; not retried |
| Stream Consumer | Your handler (`msg.Ack()`) | Delivered again |
| Channel | Nobody | The provider decides |
| Event Consumer | Nobody | Logged; not retried |
| Event Stream Consumer | Your handler (`msg.Ack()`) | Delivered again |

The full table is in the [ServiceContainer API](../api/container.md#who-acknowledges-a-message).

## Performance Characteristics

Indicative latencies (not benchmarked by this project; actual figures depend on message size, load and configuration):

| Pattern | Latency | Stored on disk |
|---------|---------|----------------|
| Channel | ~1µs (in-process) | No |
| Request-Reply | ~1ms | No |
| Queue Group | ~1ms | No |
| Stream Consumer | higher (persistence) | Yes |
| Event Consumer | ~1ms | No |
| Event Stream Consumer | higher (persistence) | Yes |

## Subject Naming Conventions

Every service and event has a NATS subject, which the framework computes:

| Kind | Subject | Example |
|------|---------|---------|
| Service | `services.<module>.<service>` | `services.payment.process-payment` |
| Event | `events.<module>.<version>.<event-name>` (name in kebab-case) | `events.order.v1.order-created` |
| Reserved | `_mono.*` | Internal use only |

An event may have a custom subject if it is kebab-case and contains the version token. Wildcards are allowed in subscriptions, not in definitions.

## Next Steps

- [Services](services/index.md) and [Event Consumers](consumers/index.md), with a page per pattern
- [Module Boundaries Guide](../guides/module-boundaries.md), for contracts and how the framework checks them
- [Architecture](architecture.md), for how the pieces fit together
- The [multi-module example](../../../../../../examples/multi-module/README.md), a complete application

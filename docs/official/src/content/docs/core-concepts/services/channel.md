---
title: "Channel Services"
description: "A channel service connects two modules with plain Go channels."
---

A channel service connects two modules with plain Go channels. Messages never leave the process and are not copied to the NATS server, which makes it the fastest way for modules to talk, and the only kind of service that does **not** work across instances.

```
order module                                  analytics module
     │   in <- message                              │
     │ ───────────── Go channel "in" ─────────────▶ │  goroutine reads in
     │ ◀──────────── Go channel "out" ───────────── │  and writes out
```

## At a Glance

| | |
|---|---|
| **The caller gets** | Whatever the provider sends on the `out` channel, if anything |
| **Stored on disk** | No |
| **If the handler fails** | The provider decides; the framework is not involved |
| **Handlers** | A goroutine the provider starts itself |
| **Across instances** | No: both modules must run in the same process |
| **Who acknowledges** | Nobody |
| **Typed contract** | No |
| **Needs JetStream** | No |

**Use it when** two modules of one process exchange a high volume of messages and microseconds matter, for example feeding metrics to an analytics module.

**Choose another kind when** the modules may ever run in different instances, or you want the framework's worker pools, deadlines and error replies: use [Request-Reply](request-reply.md).

:::caution
**Single process only.** A channel service cannot be reached from another instance of the application. With a [module selection](../../guides/module-selection.md#channel-services-stay-together), the modules it connects must run in the same process, or `Start` fails with `ErrChannelServiceSplit`.
:::

## Provide the Service

The provider creates the two channels, starts a goroutine that reads `in` and writes `out`, and registers them:

```go
func (m *AnalyticsModule) RegisterServices(container mono.ServiceContainer) error {
    in := make(chan *mono.Msg, 100)
    out := make(chan *mono.Msg, 100)

    go m.processEvents(in, out)

    return container.RegisterChannelService("events", in, out)
}

func (m *AnalyticsModule) processEvents(in <-chan *mono.Msg, out chan<- *mono.Msg) {
    for msg := range in {
        // Handle the message, then answer
        out <- msg
    }
}
```

## Use the Service

The consumer declares the provider in `Dependencies()` and gets the channels from the provider's container, passing **its own module name**:

```go
func (m *OrderModule) SetDependencyServiceContainer(dep string, container mono.ServiceContainer) {
    if dep == "analytics" {
        in, out, err := container.GetChannelService("events", m.Name())
        if err != nil {
            return // handle the error
        }
        m.eventsIn, m.eventsOut = in, out
    }
}

// Later, while the application runs:
m.eventsIn <- &mono.Msg{
    Data:  []byte(`{"type":"click","target":"button-1"}`),
    Reply: m.Name(), // the answer comes back to this module only
}
response := <-m.eventsOut
```

`MustGetChannelService` does the same and panics when the service does not exist.

## How It Behaves

- **Each consumer has its own `out` channel.** The framework routes what the provider sends on `out` to the consumer named in `msg.Reply`, or to every consumer when `msg.Reply` is empty. Set `Reply` to your module name on a request, as above, and have the provider keep it on the answer; otherwise every consumer receives every answer.
- **Answers are delivered only while the application runs.** The routing starts after every module has started and stops when shutdown begins. A module that waits for an answer inside its own `Start` or `Stop` waits for nothing.
- **Messages are shared, not copied.** Both sides hold the same `*mono.Msg`; do not change a message after sending it.
- **Back-pressure works in one direction only.** A full `in` channel blocks the consumer that sends. A consumer's full `out` channel does not block the provider: the framework drops the message and logs a warning. Keep reading `out`, and size the buffers for your load.
- **The provider owns the goroutine.** Stop it in the module's `Stop`.

## See Also

- [RegisterChannelService](../../api/container.md#registerchannelservice) and [GetChannelService](../../api/container.md#getchannelservice) in the API reference
- The [analytics example](../../../../../../../examples/analytics/README.md)
- [Services overview](index.md)

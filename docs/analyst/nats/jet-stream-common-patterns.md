# JetStream Patterns

Which JetStream feature serves which need, and what the framework offers for it. The client API itself (`github.com/nats-io/nats.go/jetstream`) is documented upstream: [README](https://github.com/nats-io/nats.go/blob/main/jetstream/README.md), [API reference](https://pkg.go.dev/github.com/nats-io/nats.go/jetstream). The version in use is in `go.mod`.

| Need | JetStream feature | In the framework |
|------|-------------------|------------------|
| Durable work for one module | Stream with a durable pull consumer | `helper.StreamConsumerService` |
| Durable event handling | Durable pull consumer on an event stream | `helper.RegisterTypedEventStreamConsumer` |
| Recurring or one-shot jobs | Message schedules | `RegisterCronService` |
| Deliver a message later | One-shot message schedule | `helper.WithDelay`, `helper.WithDeliverAt` |
| Safe publish retry | Message ID in the duplicate window | `helper.WithMsgID` |
| Store several messages or none | Atomic batch publish | `helper.PublishBatch` |
| One active consumer, in order | Pinned priority group | `StreamConsumerConfig.Delivery: DeliveryPinned` |
| Keep messages given up after `MaxDeliver` | Advisories (JetStream has no dead-letter queue) | `DeadLetterConfig` |
| Key-value storage | KV bucket | Plugin `kv-jetstream` |
| File storage | Object store | Plugin `fs-jetstream` |
| Anything else | Any | `EventBus.EventStream()` |

## Working with JetStream Directly

Prefer the framework's features. `EventStream()` is not covered by the module boundary checks, and what you create through it is yours to name, monitor and clean up.

- **Pull, not push**: pull consumers give back-pressure. The framework uses only pull consumers.
- **Durable**: set `Durable` on a consumer that must keep its position. The server deletes a non-durable one that nothing pulls.
- **Acknowledge explicitly**, after the work is done. A message without an acknowledgement is redelivered after `AckWait`, so handlers must be idempotent.
- **`Fetch` over `FetchContext`**: cancelling a `FetchContext` leaves the pull request open on the server, and messages delivered to it are lost until `AckWait`.
- **A publish error does not prove that nothing was stored**: retry with the same message ID.

Rules and limits: [JetStream](../../spec/foundation.md#jetstream) in the foundation spec.

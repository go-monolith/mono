---
title: "Cron Services"
description: "A cron service runs a handler on a schedule: every night, every five minutes, once at a given time."
---

A cron service runs a handler on a schedule: every night, every five minutes, once at a given time. The schedule lives on the NATS server, not in your process, so with several instances **one** of them gets each occurrence, and nothing fires twice.

```
        NATS server (JetStream)                       report module
┌────────────────────────────────┐
│ schedule: "@daily"             │   one message      ┌──────────────┐
│   fires once per occurrence    │ ─────────────────▶ │ instance 1   │  one of them
│                                │   per occurrence   │ instance 2   │  handles it
└────────────────────────────────┘                    └──────────────┘
```

## At a Glance

| | |
|---|---|
| **Caller** | None. Nothing calls a cron service; the server's schedule drives it |
| **Stored on disk** | Yes: the schedule and its occurrences survive restarts |
| **Delivery** | At least once: an occurrence can arrive again after a crash, so handlers must be idempotent |
| **If the handler fails** | The occurrence is delivered again (up to 3 deliveries) |
| **Handlers** | One occurrence at a time per instance |
| **Across instances** | Yes: each occurrence goes to one instance |
| **Who acknowledges** | The framework: `nil` acknowledges, an error asks for redelivery |
| **Needs JetStream** | Yes |

**Use it for** recurring work: nightly rollups, cache warm-ups, clean-up jobs, heartbeats.

**Choose another kind when** the work is triggered by a module rather than by time. To deliver one message later (a reminder, a timeout), publish a [delayed message](stream-consumer.md#delayed-messages) to a stream consumer service.

:::caution
**Requires JetStream.** Enable it with `mono.WithJetStreamStorageDir(dir)`. Without it, registering the service fails and `Start` returns an error wrapping `monoerrors.ErrJetStreamNotEnabled`.
:::

## Register the Service

A cron service has no contract and no consumer side: a module only registers it.

```go
func (m *ReportModule) RegisterServices(container mono.ServiceContainer) error {
    return container.RegisterCronService(
        "nightly-rollup",
        mono.CronServiceConfig{
            Schedule: "@daily",
            Payload:  []byte(`{"job":"rollup"}`), // delivered with every occurrence
        },
        m.handleRollup,
    )
}

// Return nil when the job is done, an error to have the occurrence delivered again.
// Do not call msg.Ack() or msg.Nak(): the framework acknowledges for you.
func (m *ReportModule) handleRollup(ctx context.Context, msg *mono.Msg) error {
    return m.runRollup(ctx, msg.Data)
}
```

## Schedule Formats

| Form | Example | Notes |
|------|---------|-------|
| Cron expression | `"0 0 * * *"` (daily at midnight) | Five fields, or six with seconds first (`"0 0 0 * * *"`). `TimeZone` sets an IANA time zone |
| Alias | `"@daily"`, `"@hourly"`, `"@weekly"` | |
| Interval | `"@every 5m"` | At least one second |
| One time | `"@at 2026-07-01T09:00:00Z"` | RFC 3339; fires once |

Other fields of `CronServiceConfig`:

| Field | Purpose |
|-------|---------|
| `Payload` | A fixed payload delivered with each occurrence |
| `SourceSubject` | Deliver the last message seen on a subject instead of `Payload` (one or the other) |
| `TimeZone` | Time zone for cron expressions |
| `TTL` | Message TTL of each occurrence (at least one second) |
| `Replicas` | Copies of the schedule in a cluster; use 3 in a cluster of three or more servers |
| `Deprecated` | Stop the schedule but keep the code (see below) |
| `DeadLetter` | Keep occurrences that failed on every delivery (see [Dead Letters](../../api/container.md#dead-letters)) |

## How It Behaves

- **Occurrences that fired while the application was down are delivered** when it starts again; occurrences already handled are not repeated. The schedule fires only while a NATS server is running. If the embedded server was down too, as with a single instance, the missed occurrences are not all made up: expect about one after the restart, however many were due. A job that must cover every period should work out what is missing itself.
- **Long jobs are not delivered twice.** While the handler runs, the framework tells the server that the occurrence is in progress. There is no time limit: give a long job a limit of its own and return an error when it passes.
- **A panic in the handler** counts as an error: it is logged with its stack and the occurrence is delivered again.
- **Middleware does not wrap cron handlers** (access log, audit, request ID).

## Changing and Retiring a Schedule

- **Change:** edit `Schedule`, `Payload`, `TimeZone`, `TTL` or `SourceSubject` and deploy. The stored schedule is replaced. An unchanged schedule is left alone, so an `@every` interval keeps running across restarts.
- **Retire, in two steps:** first deploy with `Deprecated: true`, which removes the schedule from the server and stops the handler while the code stays (set it back to `false` to start again). In a later release, delete the `RegisterCronService` call.

```go
container.RegisterCronService("nightly-rollup", mono.CronServiceConfig{
    Schedule:   "@daily",
    Payload:    []byte(`{"job":"rollup"}`),
    Deprecated: true,
}, m.handleRollup)
```

Deleting the call without the first step leaves the schedule on the server with nobody to handle it; the framework logs a warning at startup when it finds one.

## See Also

- [RegisterCronService](../../api/container.md#registercronservice) in the API reference, for every field and rule
- The [cron-scheduler example](../../../../../../../examples/cron-scheduler/README.md)
- [Services overview](index.md)

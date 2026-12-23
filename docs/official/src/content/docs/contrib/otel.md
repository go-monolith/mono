---
title: "OpenTelemetry Middleware"
description: "OpenTelemetry tracing and metrics middleware for the Mono Framework, from the go-monolith/contrib repository."
---

[![Go Reference](https://pkg.go.dev/badge/github.com/go-monolith/contrib/v1/otel.svg)](https://pkg.go.dev/github.com/go-monolith/contrib/v1/otel)

The `otel` middleware instruments a Mono application with [OpenTelemetry](https://opentelemetry.io/). It counts the messages each handler processes, times request-reply calls, starts a span for every handler call, carries the trace context to downstream service calls, and gives you a `*slog.Logger` whose records are exported through OpenTelemetry.

Read this page to export metrics, traces and logs from your modules, to see which spans and metrics you get, and to follow one request across modules.

Think of it as a parcel tracking system. Every handler call gets a tracking stamp (a span); when a module calls another module's service, the tracking number travels with the message in its headers, so you can see the whole journey of a request, how long each stop took and where it failed.

:::note
Source: [`go-monolith/contrib/v1/otel`](https://github.com/go-monolith/contrib/tree/main/v1/otel). The middleware's `Name()` is `otel` unless you change it with `WithName`.
:::

## Go Version Support

The module supports the Go version in the `go` directive of its `go.mod` (currently Go 1.26) and newer.

## Install

```bash
go get github.com/go-monolith/contrib/v1/otel
```

You also need the OpenTelemetry SDK and an exporter of your choice, for example:

```bash
go get go.opentelemetry.io/otel/sdk \
       go.opentelemetry.io/otel/sdk/metric \
       go.opentelemetry.io/otel/sdk/log \
       go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc \
       go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc \
       go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc
```

## Signature

```go
func New(opts ...Option) (*Middleware, error)

// The OpenTelemetry-bridged logger (nil unless logs are enabled)
func (m *Middleware) Logger() *slog.Logger

// Trace helpers for handlers ("" when the context has no valid span)
func GetTraceID(ctx context.Context) string
func GetSpanID(ctx context.Context) string
func GetTraceContext(ctx context.Context) (traceID, spanID string)
```

The middleware does **not** create or shut down providers: you build them, pass them in, and shut them down after the application stops.

## Usage

```go
package main

import (
    "context"
    "log"
    "log/slog"

    "github.com/go-monolith/contrib/v1/otel"
    "github.com/go-monolith/mono"
    "go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
    "go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
    "go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
    sdklog "go.opentelemetry.io/otel/sdk/log"
    sdkmetric "go.opentelemetry.io/otel/sdk/metric"
    sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func main() {
    ctx := context.Background()

    // 1. Build the providers (your responsibility)
    traceExporter, err := otlptracegrpc.New(ctx)
    if err != nil {
        log.Fatal(err)
    }
    tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithBatcher(traceExporter))

    metricExporter, err := otlpmetricgrpc.New(ctx)
    if err != nil {
        log.Fatal(err)
    }
    meterProvider := sdkmetric.NewMeterProvider(
        sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExporter)),
    )

    logExporter, err := otlploggrpc.New(ctx)
    if err != nil {
        log.Fatal(err)
    }
    loggerProvider := sdklog.NewLoggerProvider(
        sdklog.WithProcessor(sdklog.NewBatchProcessor(logExporter)),
    )

    // 2. Build the middleware; Logger() is ready as soon as New returns
    otelModule, err := otel.New(
        otel.WithTracerProvider(tracerProvider), // enables traces and propagation
        otel.WithMeterProvider(meterProvider),   // enables metrics with this provider
        otel.WithLoggerProvider(loggerProvider), // enables the OTel logger
    )
    if err != nil {
        log.Fatal(err)
    }

    // Module code that logs through slog now exports to OpenTelemetry
    slog.SetDefault(otelModule.Logger())

    // 3. Register it like any middleware (any position relative to modules)
    app, err := mono.NewMonoApplication()
    if err != nil {
        log.Fatal(err)
    }
    app.Register(otelModule)
    app.Register(NewGreetingModule())

    if err := app.Start(ctx); err != nil {
        log.Fatal(err)
    }

    // ... run until shutdown

    // 4. Stop the application first, then flush and close the providers
    app.Stop(ctx)
    tracerProvider.Shutdown(ctx)
    meterProvider.Shutdown(ctx)
    loggerProvider.Shutdown(ctx)
}
```

With no options at all, `otel.New()` records metrics through the **global** `MeterProvider` (`otel.GetMeterProvider()`), which discards them until you install one with `otel.SetMeterProvider`. Traces and logs stay off.

## Config

| Function | Argument Type | Description | Default |
|----------|---------------|-------------|---------|
| `WithName` | `string` | Middleware name; also the default meter, tracer and logger name | `"otel"` |
| `WithMeterProvider` | `metric.MeterProvider` | Provider for metrics; also turns metrics on | global provider |
| `WithMeterName` | `string` | Instrumentation scope name of the meter | the middleware name |
| `WithMetricsDisabled` | none | Turns metrics off | metrics on |
| `WithTracerProvider` | `trace.TracerProvider` | Provider for traces; turns traces **and** propagation on | traces off |
| `WithTracerName` | `string` | Instrumentation scope name of the tracer | the middleware name |
| `WithTracesDisabled` | none | Turns traces off | traces off |
| `WithPropagationDisabled` | none | Stops injecting trace context into outgoing messages (spans are still created) | on when traces are on |
| `WithLoggerProvider` | `log.LoggerProvider` | Provider for log export; turns the OTel logger on | logs off |
| `WithLogLevel` | `slog.Level` | Minimum level the OTel logger exports | `slog.LevelInfo` |
| `WithLogsDisabled` | none | Turns the OTel logger off (`Logger()` returns `nil`) | logs off |

`metric`, `trace` and `log` are the OpenTelemetry API packages `go.opentelemetry.io/otel/metric`, `go.opentelemetry.io/otel/trace` and `go.opentelemetry.io/otel/log`.

:::caution
**Options are applied in order, and the provider options turn their signal back on.** `WithTracerProvider` re-enables propagation, `WithMeterProvider` re-enables metrics and `WithLoggerProvider` re-enables logs. Put `WithPropagationDisabled`, `WithMetricsDisabled` or `WithLogsDisabled` **after** the matching provider option.
:::

## Traces

When traces are on, every wrapped handler call runs inside a span of kind `SERVER`.

### Span name and status

| Handler type | Span name |
|--------------|-----------|
| Request-reply and queue group services | `{module}/{service}` |
| Stream consumer service | `{module}/{service} [batch]` |
| Event consumer | `{module}/event:{event}` |
| Event stream consumer | `{module}/event:{event} [batch]` |

`{module}` is the module that registered the service or consumes the event. When the handler returns an error, the span records it and its status is `Error` with the error message; otherwise the status is `Ok`.

### Attributes

| Attribute | Set on |
|-----------|--------|
| `mono.module` | Every span |
| `mono.service` | Service spans |
| `mono.event` | Event consumer spans |
| `mono.service_type` | Every span: `request_reply`, `queue_group`, `stream_consumer`, `event_consumer` or `event_stream_consumer` |
| `mono.batch_size` | Batch spans: the number of messages in the batch |

A batch gets **one** span, whose parent is taken from the first message's headers.

### Reading the trace ID in a handler

Put the IDs in your own log lines or error responses so you can jump from a log to the trace:

```go
func (m *GreetingModule) greet(ctx context.Context, msg *mono.Msg) ([]byte, error) {
    traceID, spanID := otel.GetTraceContext(ctx)
    slog.InfoContext(ctx, "greeting", "trace_id", traceID, "span_id", spanID)
    return []byte("hello"), nil
}
```

## Context Propagation

The middleware uses the W3C Trace Context format (`traceparent` and `tracestate` headers) only. It does not use the global propagator and does not carry baggage.

- **Incoming:** before starting a span, it reads `traceparent` from the message headers, so the span joins the caller's trace.
- **Outgoing:** in the `OnOutgoingMessage` hook it writes the span of the call's context into the message headers. The framework runs that hook for request-reply calls, queue group sends and stream consumer publishes.

So when a handler passes its `ctx` to a downstream service call, the callee's span becomes a child of the caller's span, across modules and across instances.

Limits:

- **Events and channel services** do not pass through `OnOutgoingMessage`: an event consumer span starts a new trace unless the published message already carries a `traceparent` header.
- A call made with a context that has no span (for example from an HTTP handler with no tracing) starts a new trace in the callee. To join an HTTP trace, start a span in the HTTP layer (for example with `otelhttp`) and pass that context to the service client.
- The callee's span is the only span for the call: no client span is created on the caller's side.

## Metrics

| Metric | Instrument | Unit | Attributes |
|--------|------------|------|------------|
| `mono.message.count` | `Int64Counter` | `{message}` | `module_name`, `service_name`, `service_type`, `error` |
| `mono.service.request_reply.duration` | `Float64Histogram` | `s` | `module_name`, `service_name`, `service_type` (`request_reply`), `error` |

- `service_name` is the event name for event consumers.
- `error` is a boolean: `true` when the handler returned an error.
- Batch handlers add the batch size to `mono.message.count` in one step.
- Only request-reply handlers are timed.

The meter and tracer report the instrumentation scope version `v1.0.0` (`otel.Version`).

## Logs

With `WithLoggerProvider`, `Logger()` returns a `*slog.Logger` built on the OpenTelemetry slog bridge (`otelslog`) and filtered at `WithLogLevel`. Records go **only** to the `LoggerProvider`, not to stdout. Use it in one of these ways:

- **`slog.SetDefault(otelModule.Logger())`**: package-level `slog` calls in your modules export to OpenTelemetry.
- **Inject it into your modules** as a `*slog.Logger`.
- **Pass it to other middleware**, for example the [JWT middleware](jwt.md)'s `jwt.WithLogger(otelModule.Logger())`. The JWT middleware captures `slog.Default()` when its `New` runs, so build it after `slog.SetDefault` or pass the logger explicitly.

The framework's own log lines do not use `slog.Default()`. To export them too, give the application the OTel logger through a small adapter, because `mono.WithLogger` takes a `mono.Logger`, not a `*slog.Logger`:

```go
type slogLogger struct{ *slog.Logger }

func (l slogLogger) With(args ...any) mono.Logger    { return slogLogger{l.Logger.With(args...)} }
func (l slogLogger) WithModule(m string) mono.Logger { return slogLogger{l.Logger.With("module", m)} }
func (l slogLogger) WithError(err error) mono.Logger { return slogLogger{l.Logger.With("error", err)} }
```

```go
app, err := mono.NewMonoApplication(
    mono.WithLogger(slogLogger{otelModule.Logger()}),
)
```

:::caution
`Logger()` returns `nil` when logs are off. Check it before calling `slog.SetDefault` or wrapping it.
:::

## What Is Instrumented

| Handler type | Metrics | Span |
|--------------|---------|------|
| Request-reply service | count + duration | yes |
| Queue group service | count | yes |
| Stream consumer service | count (batch size) | one per batch |
| Event consumer | count | yes |
| Event stream consumer | count (batch size) | one per batch |
| Channel and cron services | no | no |
| Services registered by a plugin | no | no |

Only handlers registered while the middleware is started are wrapped. The framework starts plugins first, then middleware, then modules, so every module's handlers are covered. Plugins bypass all middleware, so their services are not instrumented.

## Ordering with Other Middleware

The last registered middleware runs first. Register `otel` **after** the [JWT middleware](jwt.md) so that calls JWT rejects are still counted (with `error=true`) and traced. See [Registering Contrib and Built-in Middleware Together](index.md#registering-contrib-and-built-in-middleware-together).

## Troubleshooting

### No metrics are exported

**Cause**: No `WithMeterProvider` and no global provider: the global default discards measurements. Or `WithMetricsDisabled` came before `WithMeterProvider`.

**Solution**: Pass `WithMeterProvider(meterProvider)`, or call `otel.SetMeterProvider` from `go.opentelemetry.io/otel` before `app.Start`.

### No spans are exported

**Cause**: Traces are off by default.

**Solution**: Pass `WithTracerProvider(tracerProvider)`, and shut the provider down after `app.Stop` so batched spans are flushed.

### Each module's span is in a separate trace

**Cause**: The downstream call does not use the handler's `ctx`, the call is an event, or `WithPropagationDisabled` is set.

**Solution**: Pass the handler's `ctx` to the service client; for events, see [Context Propagation](#context-propagation).

### `New` returns "LoggerProvider is required when LogsEnabled is true"

**Cause**: `WithLoggerProvider(nil)`.

**Solution**: Pass a real `LoggerProvider`, or leave the option out.

## Example

A runnable program with stdout exporters, a greeting module that returns its trace and span IDs, and a caller module that calls it, is in [`contrib/examples/v1/otel`](https://github.com/go-monolith/contrib/tree/main/examples/v1/otel).

## Related Documentation

- [Contrib Middleware](index.md)
- [JWT Middleware](jwt.md)
- [Middleware System](../middleware/index.md)
- [Logging](../guides/logging.md)

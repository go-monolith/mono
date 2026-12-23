---
title: "🎁 Contrib Middleware"
description: "The go-monolith/contrib repository holds middleware that is maintained alongside the Mono Framework but released separately, because each one brings third-party dependencies that the core framework does not need."
---

The [go-monolith/contrib](https://github.com/go-monolith/contrib) repository holds middleware that is maintained alongside the Mono Framework but released separately, because each one brings third-party dependencies that the core framework does not need.

Read this page to choose a contrib middleware, to install it, and to see how it fits next to the [built-in middleware](../middleware/index.md).

:::note
**Go version support:** each contrib module supports the Go version in the `go` directive of its `go.mod` (currently Go 1.26) and newer. See [Go's release policy](https://go.dev/doc/devel/release).
:::

## How Contrib Middleware Fits

Think of the core framework as a building with its own front-desk services (access log, audit, request ID) and the contrib repository as specialist contractors you bring in: a security desk (JWT) and a monitoring room (OpenTelemetry). They plug into the same doorways, the six `mono.MiddlewareModule` hooks, so you register them exactly like built-in middleware.

Each contrib middleware:

- is its own Go module under `github.com/go-monolith/contrib/v1/<name>`, with its own version tags (`v1/<name>/vX.Y.Z`),
- implements `mono.MiddlewareModule`, so `app.Register(...)` is all the wiring it needs,
- follows the framework's [ordering rule](../middleware/index.md#ordering): the **last** registered middleware runs **first**.

## Middleware Implementations

| Middleware | Package | What it does | Page |
|------------|---------|--------------|------|
| JWT | `github.com/go-monolith/contrib/v1/jwt` | Validates a `Bearer` token in the `Authorization` header of each incoming message (HMAC, RSA, ECDSA or a JWKS endpoint) and puts the claims in the handler context | [JWT](jwt.md) |
| OpenTelemetry | `github.com/go-monolith/contrib/v1/otel` | Records message metrics, creates a span per handler call, propagates W3C trace context to downstream service calls, and offers an OpenTelemetry-bridged `*slog.Logger` | [OpenTelemetry](otel.md) |

### Which handlers each middleware covers

| Handler type | JWT | OpenTelemetry |
|--------------|-----|---------------|
| Request-reply service | Validated | Metrics + span |
| Queue group service | Validated | Metrics + span |
| Stream consumer service (batch) | **Not wrapped**: validate each message yourself | Metrics + one span per batch |
| Event consumer | Validated | Metrics + span |
| Event stream consumer (batch) | **Not wrapped**: validate each message yourself | Metrics + one span per batch |
| Channel and cron services | Not wrapped | Not wrapped |
| Services registered by a plugin (`RegisterPlugin`) | **Not wrapped**: plugins bypass all middleware | Not wrapped |
| Outgoing service calls (`OnOutgoingMessage`) | Not changed: the token is **not** forwarded | `traceparent` injected when tracing is on |

:::caution
Plugins start before the middleware chain is built and get a service container without it, so no middleware, contrib or built-in, sees a plugin's services. If you use `jwt` as your authentication boundary, don't expose a sensitive service from a plugin. See [Plugins](../plugins/index.md).
:::

## Installation

Each middleware is installed on its own:

```bash
# JWT
go get github.com/go-monolith/contrib/v1/jwt

# OpenTelemetry
go get github.com/go-monolith/contrib/v1/otel
```

## Registering Contrib and Built-in Middleware Together

Position relative to modules does not matter. Among middleware, each one wraps the handler produced by the one registered before it, so the last registered runs first on an incoming message.

A practical order:

```go
app, err := mono.NewMonoApplication()
if err != nil {
    return err
}

// 1. jwt: registered first, runs last, right before your handler
jwtModule, err := jwt.New(jwt.WithJWKSEndpoint("https://auth.example.com/.well-known/jwks.json"))
if err != nil {
    return err
}
app.Register(jwtModule)

// 2. accesslog: logs every call, including the ones jwt rejects
accessModule, err := accesslog.New(accesslog.WithOutput(os.Stdout))
if err != nil {
    return err
}
app.Register(accessModule)

// 3. otel: counts and traces every call, including the ones jwt rejects
otelModule, err := otel.New(otel.WithTracerProvider(tracerProvider))
if err != nil {
    return err
}
app.Register(otelModule)

// 4. requestid: registered last, runs first, so every layer sees the ID
requestIDModule, err := requestid.New()
if err != nil {
    return err
}
app.Register(requestIDModule)

// Application modules (any position)
app.Register(&OrderModule{})
```

An incoming request then runs through:

```
Request
  ├→ Request ID (extracts or generates the ID)
  ├→ OpenTelemetry (starts the span, records metrics)
  ├→ Access Log (logs the call with the request ID)
  ├→ JWT (validates the token, puts claims in ctx, or rejects the call)
  └→ Handler
```

If you register `jwt` **last** instead, it runs first and a rejected call never reaches the access log or OpenTelemetry: you get no record of failed authentication.

## Related Documentation

- [JWT Middleware](jwt.md)
- [OpenTelemetry Middleware](otel.md)
- [Middleware System](../middleware/index.md)
- [contrib repository](https://github.com/go-monolith/contrib)

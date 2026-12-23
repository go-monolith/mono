---
title: "JWT Middleware"
description: "JWT authentication middleware for Mono Framework services, from the go-monolith/contrib repository."
---

[![Go Reference](https://pkg.go.dev/badge/github.com/go-monolith/contrib/v1/jwt.svg)](https://pkg.go.dev/github.com/go-monolith/contrib/v1/jwt)

The `jwt` middleware authenticates the messages that reach your module handlers. It reads a `Bearer` token from the `Authorization` header of each incoming message, verifies its signature and standard claims, and puts the validated claims into the handler's `context.Context`. A message without a valid token is rejected before your handler runs.

Read this page to protect your services and event consumers with JWTs, to choose a key source (shared secret, public key or JWKS endpoint), and to read the claims in a handler.

Think of it as a badge reader on every door into your modules: it checks that the badge was issued by an authority you trust and has not expired, then pins the holder's details to the request so the handler knows who is calling. It checks one person at a time, which is why it does not stand at the batch doors (stream consumers), where a whole group walks in together.

:::note
Source: [`go-monolith/contrib/v1/jwt`](https://github.com/go-monolith/contrib/tree/main/v1/jwt). The middleware's `Name()` is `jwt`.
:::

## Go Version Support

The module supports the Go version in the `go` directive of its `go.mod` (currently Go 1.26) and newer.

## Install

```bash
go get github.com/go-monolith/contrib/v1/jwt
```

## Signature

```go
func New(opts ...Option) (*Middleware, error)

// Direct access for handlers the middleware does not wrap
func (m *Middleware) Validator() *TokenValidator
func (v *TokenValidator) Extract(msg *mono.Msg) (string, error)
func (v *TokenValidator) Validate(ctx context.Context, token string) (jwt.MapClaims, error)

// Reading the claims in a handler
func ClaimsFromContext(ctx context.Context) (jwt.MapClaims, bool)
func MustClaimsFromContext(ctx context.Context) jwt.MapClaims
func SubjectFromContext(ctx context.Context) (string, bool)
func IssuerFromContext(ctx context.Context) (string, bool)

// PEM helpers for WithPublicKey
func ParseRSAPublicKeyFromPEM(pemData []byte) (*rsa.PublicKey, error)
func ParseECDSAPublicKeyFromPEM(pemData []byte) (*ecdsa.PublicKey, error)
```

`jwt.MapClaims` in these signatures is the `MapClaims` type of [`github.com/golang-jwt/jwt/v5`](https://pkg.go.dev/github.com/golang-jwt/jwt/v5) (a `map[string]interface{}`). You can index it without importing that package.

## Usage

```go
package main

import (
    "context"
    "log"

    "github.com/go-monolith/contrib/v1/jwt"
    "github.com/go-monolith/mono"
)

func main() {
    app, err := mono.NewMonoApplication()
    if err != nil {
        log.Fatal(err)
    }

    jwtModule, err := jwt.New(
        jwt.WithSecret([]byte("change-me-to-a-256-bit-secret")),
        jwt.WithAllowedAlgorithms("HS256"),
        jwt.WithExpectedIssuer("https://auth.example.com"),
    )
    if err != nil {
        log.Fatal(err)
    }

    // Register the middleware (any position relative to modules)
    app.Register(jwtModule)
    app.Register(NewProjectModule())

    if err := app.Start(context.Background()); err != nil {
        log.Fatal(err)
    }
    defer app.Stop(context.Background())

    // ...
}
```

Once the application starts, every request-reply, queue group and event consumer handler that a module registers is protected. Where you call `app.Use` doesn't matter, because handlers are wrapped at `Start`. Services that a [plugin](../plugins/index.md) registers are **not** protected, because plugins bypass all middleware. A sender must put the token in a header:

```
Authorization: Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...
```

The header name is matched case-insensitively and the `Bearer ` prefix is matched case-insensitively. Both are fixed in this version: there is no option to read the token from another header.

## Config

`New` applies the options in order, then the defaults. Exactly **one** key source must be set, or `New` returns `jwt.ErrNoKeySourceConfigured` or `jwt.ErrMultipleKeySourcesConfigured`.

### Key source (exactly one)

| Option | Argument Type | Description |
|--------|---------------|-------------|
| `WithSecret` | `[]byte` | Shared HMAC secret for `HS256`, `HS384` and `HS512` tokens |
| `WithSecretProvider` | `jwt.SecretProvider` (`func(issuer string) ([]byte, error)`) | Looks up the HMAC secret by the token's `iss` claim, for multi-tenant setups. A token without `iss`, or one your function returns an error for, is rejected |
| `WithPublicKey` | `crypto.PublicKey` | RSA or ECDSA public key for `RS*` and `ES*` tokens. Parse PEM files with `ParseRSAPublicKeyFromPEM` or `ParseECDSAPublicKeyFromPEM` |
| `WithJWKSEndpoint` | `string` | URL of a JWKS document (`http` or `https`), for identity providers that rotate keys (Auth0, Keycloak, Okta and others). Tokens must carry a `kid` header; keys without a `kid` in the JWKS are ignored |

### JWKS settings (only with `WithJWKSEndpoint`)

| Option | Argument Type | Description | Default |
|--------|---------------|-------------|---------|
| `WithJWKSCacheTTL` | `time.Duration` | How long fetched keys count as fresh. Older keys are still served while a background refresh runs. Zero or negative keeps the default | `1h` |
| `WithJWKSRefreshInterval` | `time.Duration` | Interval of the background refresh. **Zero keeps the default; pass a negative value to disable it** | `50m` |
| `WithJWKSMinRefreshInterval` | `time.Duration` | Minimum time between two refreshes triggered by tokens (stale key, unknown `kid`, bad signature). Zero keeps the default; a negative value disables the limit | `30s` (`jwt.DefaultJWKSMinRefreshInterval`) |

Each JWKS request times out after 10 seconds; this is not configurable.

### Validation settings

| Option | Argument Type | Description | Default |
|--------|---------------|-------------|---------|
| `WithExpectedIssuer` | `string` | Required value of the `iss` claim (exact match, so a trailing slash matters) | `""` (not checked) |
| `WithExpectedAudience` | `...string` | Accepted values of the `aud` claim; at least one must match | none (not checked) |
| `WithRequiredClaims` | `...string` | Claims that must be present and not empty | none |
| `WithAllowedAlgorithms` | `...string` | Signing algorithms to accept | all of `HS256/384/512`, `RS256/384/512`, `ES256/384/512` (`jwt.DefaultAllowedAlgorithms`) |
| `WithClockSkew` | `time.Duration` | Tolerance applied to `exp`, `nbf` and `iat`. **Zero keeps the default** | `1m` |

`exp`, `nbf` and `iat` are checked only when the token contains them. A token without `exp` never expires; add `"exp"` to `WithRequiredClaims` if every token must have one.

### Behaviour settings

| Option | Argument Type | Description | Default |
|--------|---------------|-------------|---------|
| `WithSkipPaths` | `...string` | Services and event consumers that are not validated (see [Skip Paths](#skip-paths)) | none |
| `WithOptional` | `bool` | Let messages whose token cannot be extracted (no `Authorization` header, or one without the `Bearer ` prefix) through, with no claims in the context. A token that is present but fails validation is still rejected | `false` |
| `WithLogger` | `*slog.Logger` | Logger for the middleware, its validator and the JWKS key provider. `nil` is ignored | `slog.Default()` at the time `New` is called |

:::caution
**`New` captures `slog.Default()` once.** If you replace the default logger later (for example with the [OpenTelemetry middleware](otel.md)'s logger), pass it with `WithLogger`, or lines such as `background JWKS refresh failed; serving stale keys` go to the old logger.
:::

## How Validation Works

For each wrapped handler call the middleware:

1. Extracts the token from the `Authorization` header. A missing header gives `ErrMissingAuthHeader`; a value without the `Bearer ` prefix, or with nothing after it, gives `ErrInvalidAuthHeader`. With `WithOptional(true)`, either case calls the handler without claims instead.
2. Checks the algorithm against the allowed list (`ErrUnsupportedAlgorithm`).
3. Gets the key: the static secret or public key, the secret for the token's `iss` (`WithSecretProvider`), or the JWKS key for the token's `kid`.
4. Verifies the signature (`ErrInvalidSignature`).
5. Checks `exp`, `nbf` and `iat` with the clock skew, then the issuer, audience and required claims.
6. Puts the claims into the context and calls your handler.

When any step fails, your handler is **not** called and the error is returned instead. A request-reply caller then receives it as a remote error: per [How Handler Errors Reach the Caller](../guides/error-handling.md#how-handler-errors-reach-the-caller), `errors.Is` does not work across the call, so compare the error message (for example `remote.Message == jwt.ErrTokenExpired.Error()`).

### Pinning the algorithm

By default all nine HMAC, RSA and ECDSA algorithms are allowed, and a token whose algorithm does not fit the key type fails signature verification. Pin the algorithms you actually issue so that a token signed another way is rejected up front:

```go
jwt.New(
    jwt.WithPublicKey(publicKey),
    jwt.WithAllowedAlgorithms("RS256"),
)
```

### JWKS caching

- **Startup:** `Start` fetches the key set once. If the endpoint cannot be reached, `Start` fails, and so does `app.Start`.
- **Background refresh:** every `JWKSRefreshInterval` the key set is fetched again. A failed refresh keeps the previous keys.
- **Known key, fresh cache:** served from the cache, no network call.
- **Known key, cache older than `JWKSCacheTTL`:** served from the cache at once (stale-while-revalidate) while one background refresh starts. The request never waits for it.
- **Unknown `kid`:** one synchronous refresh, then the lookup is retried. A key that is still missing gives `ErrKeyNotFound`; a failed refresh gives `ErrJWKSFetchFailed`.
- **Bad signature with a known `kid`:** one synchronous refresh and one retry, to cover a re-issued key.
- **Rate limit:** refreshes triggered by tokens run at most once per `JWKSMinRefreshInterval`. Inside that window, unknown or invalid tokens are rejected without a network call. Startup and background refreshes are never rate-limited.

Because stale keys are served until a refresh succeeds, a key that your identity provider retires stays accepted until the next successful refresh. Keep `JWKSRefreshInterval` shorter than your provider's key retirement grace period.

## Reading Claims in a Handler

The claims are in the context of every handler the middleware wraps, including typed handlers registered with the `helper` package:

```go
func (m *ProjectModule) RegisterServices(container mono.ServiceContainer) error {
    return helper.RegisterTypedRequestReplyService(
        container, "get", json.Unmarshal, json.Marshal, m.getProject,
    )
}

func (m *ProjectModule) getProject(ctx context.Context, req GetProjectRequest, msg *mono.Msg) (ProjectResponse, error) {
    userID, ok := jwt.SubjectFromContext(ctx)
    if !ok {
        return ProjectResponse{}, errors.New("token has no subject")
    }

    claims, _ := jwt.ClaimsFromContext(ctx)
    role, _ := claims["role"].(string) // custom claims are untyped: always check

    return m.projects.Get(ctx, userID, role, req.ID)
}
```

| Helper | Returns |
|--------|---------|
| `ClaimsFromContext(ctx)` | All claims and `true`, or `nil, false` when the call was not validated (optional mode without a token, a skipped path, or a handler the middleware does not wrap) |
| `MustClaimsFromContext(ctx)` | All claims; **panics** with `jwt: claims not found in context` when there are none. Use it only where validation is certain |
| `SubjectFromContext(ctx)` | The `sub` claim when it is a string |
| `IssuerFromContext(ctx)` | The `iss` claim when it is a string |

JSON numbers in custom claims arrive as `float64` and arrays as `[]interface{}`.

## Batch Handlers: Validate Each Message

Stream consumer services and event stream consumers receive a **batch** of messages, and each message may come from a different user. Validating only the first one would be unsafe, so the middleware does not wrap them. Give the module the validator and check each message yourself:

```go
type AuditTrailModule struct {
    tokens *jwt.TokenValidator
}

func NewAuditTrailModule(tokens *jwt.TokenValidator) *AuditTrailModule {
    return &AuditTrailModule{tokens: tokens}
}

func (m *AuditTrailModule) handleBatch(ctx context.Context, msgs []*mono.Msg) error {
    for _, msg := range msgs {
        token, err := m.tokens.Extract(msg)
        if err != nil {
            continue // or return err to fail the batch
        }
        claims, err := m.tokens.Validate(ctx, token)
        if err != nil {
            continue // or return err to fail the batch
        }
        userID, _ := claims["sub"].(string)
        // ... process msg for userID
    }
    return nil
}
```

```go
jwtModule, _ := jwt.New(jwt.WithJWKSEndpoint(jwksURL))
app.Register(jwtModule)
app.Register(NewAuditTrailModule(jwtModule.Validator()))
```

`Validate` uses the same keys, cache and rules as the middleware, and you can also call it from code outside any handler, such as an HTTP gateway that wants to reject a request early.

## Calling a Protected Service

The middleware validates **incoming** messages only. It does not forward the token on outgoing calls, so a module that calls a protected service must set the header itself with `CallMsg`:

```go
type GatewayModule struct {
    projects mono.ServiceContainer // the project module's services
}

// Name, Start and Stop omitted.

func (m *GatewayModule) Dependencies() []string { return []string{"project"} }

func (m *GatewayModule) SetDependencyServiceContainer(dependency string, container mono.ServiceContainer) {
    if dependency == "project" {
        m.projects = container
    }
}

// GetProject forwards the end user's Authorization header value ("Bearer ...").
func (m *GatewayModule) GetProject(ctx context.Context, authorization string, req []byte) ([]byte, error) {
    client, err := m.projects.GetRequestReplyService("get")
    if err != nil {
        return nil, err
    }
    resp, err := client.CallMsg(ctx, &mono.Msg{
        Header: mono.Header{"Authorization": {authorization}},
        Data:   req,
    })
    if err != nil {
        return nil, err
    }
    return resp.Data, nil
}
```

The same applies to a protected handler that calls another protected service: copy the header from its incoming `msg` (`msg.Header.Get("Authorization")`, using the key the sender used) to the outgoing message.

## Skip Paths

`WithSkipPaths` leaves selected handlers unprotected. Each entry is compared with three names of a handler:

| Entry | Matches |
|-------|---------|
| `"auth.Login"` | The `Login` service of the `auth` module |
| `"health"` | Every service and event consumer of the `health` module |
| `"Ping"` | A service or event named `Ping` in **any** module |

For an event consumer, the names are the consuming module's name and the event name (`"notification.UserCreated"`). Matching is exact and case-sensitive.

```go
jwt.New(
    jwt.WithSecret(secret),
    jwt.WithSkipPaths("auth.Login", "auth.Register", "health"),
)
```

Use `WithOptional(true)` instead when the same handler serves both anonymous and signed-in callers; branch on `ClaimsFromContext`.

## Ordering with Other Middleware

The middleware has no ordering requirement of its own. To have rejected calls recorded by the access log and OpenTelemetry, register `jwt` **before** them, so that it runs last, right in front of your handler. See [Registering Contrib and Built-in Middleware Together](index.md#registering-contrib-and-built-in-middleware-together).

## Errors

| Error | Cause |
|-------|-------|
| `ErrMissingAuthHeader` | No `Authorization` header (and `WithOptional` is off) |
| `ErrInvalidAuthHeader` | Header without the `Bearer ` prefix, or empty after it |
| `ErrInvalidToken` | The token cannot be parsed |
| `ErrUnsupportedAlgorithm` | The token's algorithm is not allowed |
| `ErrInvalidSignature` | Signature verification failed |
| `ErrTokenExpired` | `exp` is in the past (beyond the clock skew) |
| `ErrTokenNotYetValid` | `nbf` is in the future (beyond the clock skew) |
| `ErrInvalidIssuedAt` | `iat` is in the future (beyond the clock skew) |
| `ErrInvalidClaims` | A time claim is not a number |
| `ErrInvalidIssuer` | `iss` is missing or differs from `WithExpectedIssuer` |
| `ErrInvalidAudience` | `aud` is missing or contains none of the expected values |
| `ErrMissingRequiredClaim` | A claim from `WithRequiredClaims` is missing or empty |
| `ErrKeyNotFound` | The token's `kid` is not in the JWKS, even after a refresh |
| `ErrJWKSFetchFailed` | The JWKS could not be fetched and no cached key could answer |
| `ErrNoKeySourceConfigured` | `New` was given no key source |
| `ErrMultipleKeySourcesConfigured` | `New` was given more than one key source |

## Troubleshooting

### Every call fails with "missing authorization header"

**Cause**: The sender does not set the header. Service clients do not copy it from the context or from the incoming message.

**Solution**: Send the call with `CallMsg` and an `Authorization` header (see [Calling a Protected Service](#calling-a-protected-service)), or exempt the handler with `WithSkipPaths`.

### Claims are missing in a stream consumer

**Cause**: Batch handlers are not wrapped.

**Solution**: Validate each message with `Validator()` (see [Batch Handlers](#batch-handlers-validate-each-message)).

### A plugin's service accepts calls without a token

**Cause**: Plugins start before the middleware chain is built and get a service container without it, so `jwt` never sees their services.

**Solution**: Expose the service from a regular module instead, or check the token inside the handler with `Validator()` (see [Batch Handlers](#batch-handlers-validate-each-message) for the calls).

### `WithClockSkew(0)` still accepts a token that expired 30 seconds ago

**Cause**: Zero means "use the default" (1 minute).

**Solution**: Pass a tiny positive value, such as `time.Second`.

### `app.Start` fails with "failed to fetch JWKS"

**Cause**: The initial JWKS fetch failed (wrong URL, network, invalid JSON).

**Solution**: Check that the endpoint answers from the host running the application; the fetch times out after 10 seconds.

### "key not found" right after a key rotation

**Cause**: A token-triggered refresh ran less than `JWKSMinRefreshInterval` ago.

**Solution**: Retry after the interval (30 seconds by default), and check that the identity provider publishes a `kid` for every signing key.

## Example

A complete program with the static-secret, static-key and JWKS strategies, an HTTP gateway and a protected module is in [`contrib/examples/v1/jwt`](https://github.com/go-monolith/contrib/tree/main/examples/v1/jwt).

## Related Documentation

- [Contrib Middleware](index.md)
- [OpenTelemetry Middleware](otel.md)
- [Middleware System](../middleware/index.md)
- [Error Handling](../guides/error-handling.md)

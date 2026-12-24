# Hexagonal Architecture Guide

How to structure a module as Ports and Adapters, and what the framework checks for you. The code below comes, shortened, from the working example in [`examples/multi-module/`](../../examples/multi-module/).

**Use it** when a module has rules worth testing on their own, or depends on other modules, databases or external APIs. A module with little logic needs only `contract/` and `module.go`, with the logic in the handler, as the inventory, payment and notification modules of the example do.

## Overview

| Part | File | Holds |
|------|------|-------|
| **Contract** | `contract/` | What the module publishes: DTOs, typed service and event definitions |
| **Ports** | `ports.go` | Interfaces the domain needs from outside, in the module's own terms |
| **Domain** | `service.go` | The module's rules, plain Go over the ports |
| **Adapters** | `adapter.go` | Implement the ports over other modules' contracts and translate the DTOs |
| **Module** | `module.go` | The `mono.Module`: wires adapters behind ports, binds the domain to its own contract |

```
                 ┌──────────────────────── Module ─────────────────────────┐
┌──────────┐     │  ┌─────────────────┐            ┌────────────────────┐  │
│ Request  │     │  │ Driving adapter │            │ Domain             │  │
│ (NATS)   │────▶│  │ module.go       │───────────▶│ service.go         │  │
└──────────┘     │  │ (own contract)  │            └─────────┬──────────┘  │
                 │  └─────────────────┘                      │ ports.go    │
                 │                                 ┌─────────▼──────────┐  │     ┌──────────┐
                 │                                 │ Driven adapter     │  │     │ Other    │
                 │                                 │ adapter.go         │──│────▶│ module   │
                 │                                 │ (their contract)   │  │     │ (NATS)   │
                 │                                 └────────────────────┘  │     └──────────┘
                 └─────────────────────────────────────────────────────────┘
```

Dependencies point inwards: the module and its adapters know the domain, the domain knows only its ports.

### Import rules

| File | May import | Imported by |
|------|------------|-------------|
| `contract/` | Standard library, `pkg/types`, `pkg/helper`, other contract packages | Any module, the host program, tests |
| `ports.go`, `service.go` | Standard library | The module itself |
| `adapter.go`, `module.go` | The framework, its own and the providers' `contract` packages | `main.go` (constructs the module) |

A consumer imports `<provider>/contract` and nothing else of the provider. This keeps it independent of the provider's internals, and lets modules share events without an import cycle. `monotest.CheckImports` checks the rule for `contract/` and between modules; the rule for `ports.go` and `service.go` is kept by review.

## Contract

A contract declares a service once, and both sides use that value. Service names are never string literals in module code.

```go
// inventory/contract/contract.go
type CheckStockRequest struct {
    ProductID string `json:"product_id"`
    Quantity  int    `json:"quantity"`
}

type CheckStockResponse struct {
    Available bool `json:"available"`
    Stock     int  `json:"stock"`
}

var CheckStock = helper.RequestReplyService[CheckStockRequest, CheckStockResponse]("inventory", "check-stock")
```

| Constructor | Use | Provider | Consumer |
|-------------|-----|----------|----------|
| `helper.RequestReplyService[Req, Resp]` | Synchronous call with a result | `Register(container, handler, opts...)` | `Call(ctx, container, req)` |
| `helper.QueueGroupService[T]` | Asynchronous work, load balanced | `Register(container, pairs...)` | `Send(ctx, container, payload)` |
| `helper.StreamConsumerService[T]` | Durable work, at least once | `Register(container, config, handler)` | `Publish(ctx, container, payload, opts...)` |
| `helper.EventDefinition[T]` | Broadcast to any number of consumers | `Publish(bus, event, headers)` (the emitter) | `helper.RegisterTypedEventConsumer` |

- **Names** must be kebab-case; the service constructors panic otherwise, at process start.
- **Serialization** is JSON. `WithMarshaler` and `WithUnmarshaler` return a copy with another codec.
- **Channel and cron services** have no contract type: the first are in-process, the second have no caller.

## Ports

The consumer owns its ports. They ask for what the domain needs (`Available`), not for what a provider offers (`CheckStock` with a stock count), so a change of the provider's DTO stops at the adapter.

```go
// order/ports.go
type InventoryPort interface {
    Available(ctx context.Context, productID string, quantity int) (bool, error)
}

type PaymentPort interface {
    Charge(ctx context.Context, orderID string, amount float64, currency string) (approved bool, err error)
}

type NotificationPort interface {
    OrderPlaced(ctx context.Context, order PlacedOrder) error
}

type EventsPort interface {
    OrderPlaced(ctx context.Context, order PlacedOrder) error
}
```

A thin module may use a provider's DTOs in its ports. Switch to its own types once the domain does more than forward the call.

## Domain

```go
// order/service.go
func (s *Service) PlaceOrder(ctx context.Context, order NewOrder) (Result, error) {
    // ... validate the order, create orderID

    available, err := s.inventory.Available(ctx, order.ProductID, order.Quantity)
    if err != nil {
        return Result{}, fmt.Errorf("place order %s: %w", orderID, err)
    }
    if !available {
        return Result{OrderID: orderID, Status: StatusOutOfStock}, nil
    }

    // ... charge the payment, build placed

    // Best effort: the order stays placed when this fails.
    if err := s.events.OrderPlaced(ctx, placed); err != nil {
        fmt.Printf("failed to publish OrderCreated for order %s: %v\n", orderID, err)
    }
    return Result{OrderID: orderID, Status: StatusSuccess}, nil
}
```

- **No infrastructure**: no framework, no `*mono.Msg`, no event bus, no other module's DTO.
- **Critical calls** return their error; **best-effort calls** log it and go on.
- **Business rules** (a positive quantity) belong here, so that every way into the module applies them. The driving adapter checks only the shape of its input.

## Adapters

A driven adapter implements one port. Only this file knows which module answers it.

```go
// order/adapter.go
type inventoryAdapter struct{ services mono.ServiceLookup }

func (a inventoryAdapter) Available(ctx context.Context, productID string, quantity int) (bool, error) {
    resp, err := inventorycontract.CheckStock.Call(ctx, a.services, inventorycontract.CheckStockRequest{
        ProductID: productID,
        Quantity:  quantity,
    })
    if err != nil {
        return false, fmt.Errorf("inventory check failed: %w", err)
    }
    return resp.Available, nil
}

// Publishing an event is a call to the outside like any other.
type eventsAdapter struct{ bus mono.EventBus }

func (a eventsAdapter) OrderPlaced(_ context.Context, order PlacedOrder) error {
    return contract.OrderCreatedV1.Publish(a.bus, contract.OrderCreatedEvent{
        OrderID:   order.OrderID,
        ProductID: order.ProductID,
        Amount:    order.Amount,
        Timestamp: order.PlacedAt,
    }, nil)
}
```

Store a dependency's container as `mono.ServiceLookup`, its read side: registering on it then does not compile. `Call` passes the caller's deadline on to the handler.

## Module

```go
// order/module.go
var (
    _ mono.DependentModule        = (*OrderModule)(nil)
    _ mono.ServiceProviderModule  = (*OrderModule)(nil)
    _ mono.EventEmitterModule     = (*OrderModule)(nil)
    _ types.ServiceConsumerModule = (*OrderModule)(nil)
)

func (m *OrderModule) Dependencies() []string {
    return []string{"inventory", "payment", "notification"}
}

// Every contract this module calls; validated at start.
func (m *OrderModule) ConsumeServices() []types.BaseServiceDefinition {
    return []types.BaseServiceDefinition{
        inventorycontract.CheckStock.ToBase(),
        paymentcontract.Process.ToBase(),
        notificationcontract.OnOrderCreated.ToBase(),
    }
}

func (m *OrderModule) EmitEvents() []mono.BaseEventDefinition {
    return []mono.BaseEventDefinition{contract.OrderCreatedV1.ToBase()}
}

// Put the adapters behind the ports.
func (m *OrderModule) SetDependencyServiceContainer(dependency string, container mono.ServiceContainer) {
    switch dependency {
    case "inventory":
        m.inventory = inventoryAdapter{services: container}
    case "payment":
        m.payment = paymentAdapter{services: container}
    case "notification":
        m.notification = notificationAdapter{services: container}
    }
}

func (m *OrderModule) SetEventBus(bus mono.EventBus) {
    m.events = eventsAdapter{bus: bus}
}

func (m *OrderModule) RegisterServices(container mono.ServiceContainer) error {
    return contract.PlaceOrder.Register(container, m.placeOrder)
}

// Every port is set by now; NewService fails when one is missing.
func (m *OrderModule) Start(_ context.Context) error {
    service, err := NewService(m.inventory, m.payment, m.notification, m.events)
    if err != nil {
        return fmt.Errorf("order module: %w", err)
    }
    m.service = service
    return nil
}

// The driving adapter: contract DTO in, domain call, contract DTO out.
func (m *OrderModule) placeOrder(ctx context.Context, req contract.CreateOrderRequest, _ *mono.Msg) (contract.CreateOrderResponse, error) {
    result, err := m.service.PlaceOrder(ctx, NewOrder{
        ProductID: req.ProductID,
        Quantity:  req.Quantity,
        Amount:    req.Amount,
        Currency:  req.Currency,
    })
    if err != nil {
        return contract.CreateOrderResponse{}, err
    }
    return contract.CreateOrderResponse{OrderID: result.OrderID, Status: string(result.Status), Message: result.Message}, nil
}
```

The framework calls these methods in the order given in [Lifecycle](mono-framework-architecture.md#lifecycle), and delivers requests only after every module started.

A consumer of the event imports the emitter's contract. It does not have to depend on the emitter:

```go
// notification/module.go
func (m *NotificationModule) RegisterEventConsumers(registry mono.EventRegistry) error {
    return helper.RegisterTypedEventConsumer(registry, ordercontract.OrderCreatedV1, m.handleOrderCreated, m)
}
```

## What the Framework Checks

| When | Check |
|------|-------|
| **Compile time** | Request and response types; `ServiceLookup` cannot register |
| **Registration** | A contract registered on another module's container fails with `ErrServiceContractMismatch` |
| **Start** | Each contract in `ConsumeServices()` comes from a declared dependency or a plugin, exists, and has the right type. Otherwise the module's start fails |
| **Runtime** | Modules get a read-only view of each dependency and a scoped event bus, which detect the violations below |
| **Tests** | `monotest.CheckModule` for one module, `monotest.CheckImports` for the import rule |

| Violation | Cause |
|-----------|-------|
| `register-on-dependency` | Changing a dependency's container |
| `channel-consumer-mismatch` | Getting a channel service under another module's name |
| `undeclared-service-use` | Using a dependency's service that is missing from `ConsumeServices()` (only for modules that implement it) |
| `undeclared-service-subject` | Publishing or requesting to a service of a module that is not a dependency |
| `foreign-service-subscription` | Subscribing to another module's service or delayed subjects, also through a wildcard or a consumer filter |
| `runtime-context-replaced` | Calling `SetRuntimeContext` on the bus |

By default a violation is counted, logged once and let through. With `mono.WithStrictModuleBoundaries()` it fails with `ErrModuleBoundaryViolation`. Run without it first, fix what `app.ModuleBoundaries()` reports, then turn it on:

```go
for _, r := range app.ModuleBoundaries() {
    fmt.Println(r.Module, "uses", r.Observed, "unused", r.UnusedDependencies, r.UnusedContracts, "violations", r.Violations)
}
```

**Not checked**: what happens inside a module, JetStream access through `EventStream()`, and modules that hold the application object. `app.Services(name)` and `app.EventBus(name)` are for the host program and tests only. More in the [foundation spec](../spec/foundation.md#module-boundaries-ports-and-adapters).

## Testing

| Test | Covers | Needs |
|------|--------|-------|
| Domain with fake ports | The module's rules | Nothing |
| `monotest.CheckModule`, one per module | Adapters, wiring, boundaries | No NATS |
| `monotest.CheckImports`, one per application | The import rule | The `go` command |
| Integration test | JetStream, middleware, worker pools | Embedded NATS |

**Domain with fake ports:**

```go
// order/service_test.go
type fakeInventory struct{ available bool }

func (f fakeInventory) Available(context.Context, string, int) (bool, error) { return f.available, nil }

func TestPlaceOrder_OutOfStock(t *testing.T) {
    service, err := order.NewService(fakeInventory{available: false}, fakePayment{}, fakeNotification{}, fakeEvents{})
    if err != nil {
        t.Fatal(err)
    }
    result, err := service.PlaceOrder(context.Background(), order.NewOrder{ProductID: "laptop", Quantity: 1, Amount: 999.99})
    if err != nil || result.Status != order.StatusOutOfStock {
        t.Fatalf("result = %+v, err = %v", result, err)
    }
}
```

**Conformance**, with stand-ins for the dependencies:

```go
func TestOrderModuleConformance(t *testing.T) {
    bus := monotest.NewEventBus()

    inventory := monotest.NewContainer("inventory", bus)
    if err := inventorycontract.CheckStock.Register(inventory, func(context.Context, inventorycontract.CheckStockRequest, *mono.Msg) (inventorycontract.CheckStockResponse, error) {
        return inventorycontract.CheckStockResponse{Available: true, Stock: 5}, nil
    }); err != nil {
        t.Fatal(err)
    }
    // ... payment and notification likewise

    monotest.CheckModule(t, order.NewModule(),
        monotest.WithDependency("inventory", inventory),
        monotest.WithDependency("payment", payment),
        monotest.WithDependency("notification", notification),
        monotest.WithExercise(func(ctx context.Context, h *monotest.Harness) error {
            _, err := contract.PlaceOrder.Call(ctx, h.Container(), contract.CreateOrderRequest{ProductID: "laptop", Quantity: 1, Amount: 10})
            return err
        }))
}
```

**Import rule**, in the root directory of the application:

```go
func TestImportRules(t *testing.T) {
    monotest.CheckImports(t)
}
```

**Integration**: with an embedded server (`mono.WithNATSDontListen()`, `mono.WithNATSInProcessConn()`), the test calls a module as another module would: `ordercontract.PlaceOrder.Call(ctx, app.Services("order"), req)`.

Options and rules: [`monotest.spec.md`](../../monotest/monotest.spec.md), [Testing Guide](https://gomono.dev/guides/testing/).

## See Also

- [Framework Architecture](mono-framework-architecture.md)
- [Foundation Specification](../spec/foundation.md)
- [Module Boundaries guide](https://gomono.dev/guides/module-boundaries/): migrating existing modules
- [Multi-Module Example](../../examples/multi-module/)

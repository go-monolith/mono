---
title: "Request-Reply Services"
description: "A request-reply service answers its caller: the consumer sends a request, waits, and gets the handler's response or its error."
---

A request-reply service answers its caller: the consumer sends a request, waits, and gets the handler's response or its error. It is the service to reach for first, and the right one whenever the next step needs the result.

```
order module                                   payment module
     │   Call(ctx, request)                          │
     │ ───────── services.payment.process ─────────▶ │  handler runs
     │ ◀──────────── response or error ───────────── │
     ▼ continues with the result
```

## At a Glance

| | |
|---|---|
| **The caller gets** | The handler's response, or its error |
| **Stored on disk** | No. A request that no instance could take is not kept |
| **Handlers** | Run concurrently, on a bounded worker pool per instance |
| **Across instances** | Yes: any instance that registered the service may answer |
| **Who acknowledges** | The framework: the reply is the acknowledgement |
| **Needs JetStream** | No |

**Use it when** the caller needs the answer (validate a card, check stock, look something up) or must know that the work succeeded before it carries on.

**Choose another kind when** the caller does not need to wait ([Queue Group](queue-group.md)), or the work must survive a crash ([Stream Consumer](stream-consumer.md)).

## Provide the Service

Declare the contract in the provider's `contract` package, then register a typed handler:

```go
// payment/contract/contract.go
type PaymentRequest struct {
    Amount float64 `json:"amount"`
}

type PaymentResponse struct {
    TransactionID string `json:"transaction_id"`
}

var ProcessPayment = helper.RequestReplyService[PaymentRequest, PaymentResponse]("payment", "process-payment")
```

```go
// payment/module.go
func (m *PaymentModule) RegisterServices(container mono.ServiceContainer) error {
    return contract.ProcessPayment.Register(container, m.handleProcessPayment)
}

func (m *PaymentModule) handleProcessPayment(ctx context.Context, req contract.PaymentRequest, msg *mono.Msg) (contract.PaymentResponse, error) {
    if req.Amount <= 0 {
        return contract.PaymentResponse{}, fmt.Errorf("invalid amount")
    }
    return contract.PaymentResponse{TransactionID: "TXN-001"}, nil
}
```

## Call the Service

The consumer declares `payment` in `Dependencies()` and keeps the container it receives (see [Declaring the Dependency](index.md#declaring-the-dependency)):

```go
ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
defer cancel()

resp, err := paymentcontract.ProcessPayment.Call(ctx, m.payment, paymentcontract.PaymentRequest{Amount: 100})
if err != nil {
    return err
}
fmt.Println("Transaction:", resp.TransactionID)
```

## How It Behaves

### Timeouts and deadlines

- The call waits until the context's deadline; without one, 30 seconds.
- The handler's `ctx` carries the **caller's deadline**. Pass it to database and service calls so they stop when the caller gives up.
- `ctx` is cancelled when the handler returns. For work that must outlive the request, derive from `context.WithoutCancel(ctx)`.
- A request whose deadline passed while it waited for a free worker is dropped without running the handler: the caller is gone.

### Errors

| The caller sees | When |
|-----------------|------|
| A `*monoerrors.RemoteError` | The handler returned an error. It carries the error's message and type name; `errors.Is` with a sentinel of the provider's package does not work across the call |
| `monoerrors.ErrServiceOverloaded` | Every worker is busy and the waiting queue is full. The request was not handled: retry, ideally later or on another instance |
| `monoerrors.ErrServiceUnavailable` | No instance serves the service, or the one reached is shutting down |
| `monoerrors.ErrHandlerPanic` | The handler panicked. The panic is logged with its stack; the service keeps running |
| A timeout error | No answer within the deadline |

A request that reached a handler is always answered, including a `nil` response (an empty reply). See the [Error Handling Guide](../../guides/error-handling.md#how-handler-errors-reach-the-caller).

### Concurrency

Each instance runs the handler on a worker pool, so one slow request does not hold up the others. By default up to `runtime.GOMAXPROCS(0) * 4` requests are handled at once.

```go
contract.ProcessPayment.Register(container, m.handleProcessPayment,
    mono.WithMaxConcurrency(32), // handlers running at once
    mono.WithMaxPending(128),    // requests waiting for a worker
)
```

:::caution
**Handlers run concurrently.** A handler that uses unsynchronized state must register with `mono.WithMaxConcurrency(1)`, which handles one request at a time in arrival order.
:::

`mono.WithDefaultServiceConcurrency(n)` sets the default for every request-reply service of the application. See [Handler Concurrency](../../api/container.md#handler-concurrency-worker-pools).

## Without a Contract

```go
// Provider
container.RegisterRequestReplyService("process-payment", func(ctx context.Context, req *mono.Msg) ([]byte, error) {
    var request PaymentRequest
    if err := json.Unmarshal(req.Data, &request); err != nil {
        return nil, err
    }
    return json.Marshal(PaymentResponse{TransactionID: "TXN-001"})
})

// Consumer
client, err := m.payment.GetRequestReplyService("process-payment")
if err != nil {
    return err
}
resp, err := client.Call(ctx, requestBytes) // resp.Data holds the response
```

## See Also

- [RegisterRequestReplyService](../../api/container.md#registerrequestreplyservice) and [GetRequestReplyService](../../api/container.md#getrequestreplyservice) in the API reference
- [Error Handling Guide](../../guides/error-handling.md)
- [Services overview](index.md)

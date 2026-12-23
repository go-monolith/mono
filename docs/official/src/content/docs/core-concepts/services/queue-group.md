---
title: "Queue Group Services"
description: "A queue group service hands work to a group of workers: the sender is told that a worker accepted the message and carries on, and one instance of the group handles it."
---

A queue group service hands work to a group of workers: the sender is told that a worker **accepted** the message and carries on, and one instance of the group handles it. Use it for work the caller does not have to wait for, such as sending an email.

```
order module                                    email module
     │   Send(ctx, message)                    ┌──────────────┐
     │ ───── services.email.send-email ──────▶ │ instance 1   │  one of them
     │ ◀──────────── accepted ──────────────── │ instance 2   │  handles it
     ▼ continues at once                       └──────────────┘
```

## At a Glance

| | |
|---|---|
| **The sender gets** | "Accepted for processing", before the handler runs. Never the handler's result |
| **Stored on disk** | No. A message is handled once or, if the instance dies first, not at all |
| **If the handler fails** | The error is logged. The message is not delivered again |
| **Handlers** | One at a time per instance, in arrival order (opt in to more) |
| **Across instances** | Yes: the instances of a queue group share the messages |
| **Who acknowledges** | The framework. `msg.Ack()` in the handler does nothing |
| **Needs JetStream** | No |

**Use it when** the work is a hand-off (notifications, cache refreshes, log shipping) and losing a message in a crash is acceptable.

**Choose another kind when** the caller needs the result ([Request-Reply](request-reply.md)), or no message may be lost ([Stream Consumer](stream-consumer.md)).

## Provide the Service

```go
// email/contract/contract.go
type EmailRequest struct {
    To      string `json:"to"`
    Subject string `json:"subject"`
    Body    string `json:"body"`
}

var SendEmail = helper.QueueGroupService[EmailRequest]("email", "send-email")
```

```go
// email/module.go
import "github.com/go-monolith/mono/pkg/types"

func (m *EmailModule) RegisterServices(container mono.ServiceContainer) error {
    return contract.SendEmail.Register(container,
        types.TypedQGHP[contract.EmailRequest]{QueueGroup: "email-workers", Handler: m.handleSendEmail},
    )
}

func (m *EmailModule) handleSendEmail(ctx context.Context, req contract.EmailRequest, msg *mono.Msg) error {
    return m.sendEmail(ctx, &req) // an error is logged, nothing more
}
```

A registration is one or more **pairs** of a queue group name and a handler (`QGHP`: queue group handler pair).

## Send to the Service

```go
err := emailcontract.SendEmail.Send(ctx, m.email, emailcontract.EmailRequest{
    To:      "user@example.com",
    Subject: "Welcome",
    Body:    "Welcome to our app!",
})
if err != nil {
    // Not accepted: no worker online, overloaded, or timed out
    return err
}
// Accepted. The email is sent in the background.
```

## How It Behaves

### What `Send` tells you

| `Send` returns | Meaning |
|----------------|---------|
| `nil` | A worker accepted the message. Whether the handler succeeds is not reported |
| `monoerrors.ErrServiceUnavailable` | No instance subscribes to the service, or it is shutting down |
| `monoerrors.ErrServiceOverloaded` | The group's worker pool and its waiting queue are full; the message was not accepted |
| A timeout error | No answer within the context's deadline (5 seconds without one) |

### Ordering and concurrency

By default each instance handles the messages of a queue group one at a time, in the order they arrive. A handler whose messages are independent can opt in to concurrency on its pair:

```go
container.RegisterQueueGroupService("send-notification",
    mono.QGHP{
        QueueGroup: "notification-workers",
        Handler:    m.handleNotification,
        Options:    mono.ServiceOptions{MaxConcurrency: 16},
    },
)
```

With several instances, or `MaxConcurrency` above 1, messages are no longer handled in order.

### Several queue groups: every group gets every message

Pairs with different queue group names each receive every message, and within each group one instance handles it. Use this when different handlers must all see a message:

```go
container.RegisterQueueGroupService("order-placed",
    mono.QGHP{QueueGroup: "audit-writers", Handler: m.writeAuditRecord},
    mono.QGHP{QueueGroup: "search-indexers", Handler: m.indexOrder},
)
```

`Send` then returns `nil` as soon as **one** group accepted the message, and an error only when every group rejected it. A group that was full does not handle that message and logs a warning. If every handler must get every message, publish an event instead and let each module consume it with an [Event Stream Consumer](../consumers/event-stream-consumer.md).

### Sends without waiting

`mono.WithQueueGroupOptimisticWindow(d)` makes sends faster for busy senders: after a first acknowledged send, further sends within the window are published without waiting for the acknowledgement. Such a send cannot report that nobody accepted it. See [WithQueueGroupOptimisticWindow](../../api/framework.md#withqueuegroupoptimisticwindow).

## Without a Contract

```go
// Provider
container.RegisterQueueGroupService("send-email",
    mono.QGHP{QueueGroup: "email-workers", Handler: func(ctx context.Context, msg *mono.Msg) error {
        var req EmailRequest
        if err := json.Unmarshal(msg.Data, &req); err != nil {
            return err
        }
        return m.sendEmail(ctx, &req)
    }},
)

// Consumer
client, err := m.email.GetQueueGroupService("send-email")
if err != nil {
    return err
}
err = client.Send(ctx, requestBytes)
```

## See Also

- [RegisterQueueGroupService](../../api/container.md#registerqueuegroupservice) and [GetQueueGroupService](../../api/container.md#getqueuegroupservice) in the API reference
- [Handler Concurrency](../../api/container.md#handler-concurrency-worker-pools)
- [Services overview](index.md)

---
title: "👋 Welcome"
description: "Documentation of the Mono Framework, a Go framework for building distributed modular monolith applications powered by NATS.io."
---

Welcome to the Mono Framework documentation—a Go framework for building **distributed modular monolith** applications powered by NATS.io.

:::note
These docs are for the **Mono Framework**. [GitHub Repository](https://github.com/go-monolith/mono)
:::

## What is Mono Framework?

Mono Framework enables building applications as a collection of loosely-coupled modules that communicate via NATS messaging. Start with a single binary monolith for simplicity, then scale horizontally to a distributed cluster when needed—**without changing your code**.

Powered by NATS.io's distributed architecture, your application can seamlessly evolve from a single instance to a highly scalable distributed system.

### Why Distributed Modular Monolith?

| Approach | Development | Deployment | Scaling |
|----------|-------------|------------|---------|
| Traditional Monolith | Simple | Single binary | Vertical only |
| Microservices | Complex | Many services | Horizontal |
| **Distributed Modular Monolith** | **Simple** | **Single binary** | **Horizontal** |

- **Develop** like a monolith: single codebase, simple debugging, no network complexity during development
- **Deploy** like microservices: run multiple instances behind a load balancer, scale horizontally on demand
- **Communicate** through NATS: modules use messaging patterns that work identically whether running in one process or distributed across a cluster

### Key Features

- **Distributed Modular Monolith** - Start simple, scale horizontally without code changes
- **NATS.io Powered** - Built on NATS distributed messaging for high scalability and resilience
- **Embedded NATS** - By default every instance runs its own NATS server; instances form a cluster with `WithNATSClustering` (or a NATS config file) for HA deployments, or connect to a NATS server you operate with `WithNATSExternalServer`
- **Event-Driven Communication** - Publish/subscribe patterns for loose coupling
- **Five Service Patterns** - Channel, Request-Reply, Queue Group, Stream Consumer, and Cron services
- **JetStream Persistence** - Durable messaging with at-least-once delivery guarantees
- **Lifecycle Management** - Automatic dependency resolution and ordered startup/shutdown
- **Built-in Middleware** - Access logging, audit trails, and request ID injection
- **Contrib Middleware** - JWT authentication and OpenTelemetry instrumentation from [go-monolith/contrib](contrib/index.md)
- **Plugin System** - Extensible architecture for custom functionality

## Quick Start

### Installation

```bash
go get github.com/go-monolith/mono
```

### Basic Example

```go
package main

import (
    "context"
    "log"
    "time"

    "github.com/go-monolith/mono"
)

type GreetingModule struct{}

func (m *GreetingModule) Name() string              { return "greeting" }
func (m *GreetingModule) Start(context.Context) error  { return nil }
func (m *GreetingModule) Stop(context.Context) error   { return nil }

func main() {
    app, err := mono.NewMonoApplication(
        mono.WithLogLevel(mono.LogLevelInfo),
        mono.WithShutdownTimeout(10*time.Second),
    )
    if err != nil {
        log.Fatal(err)
    }

    app.Register(&GreetingModule{})

    if err := app.Start(context.Background()); err != nil {
        log.Fatal(err)
    }

    // Application is running with embedded NATS server...

    app.Stop(context.Background())
}
```

## Where Next

| If you want to...                    | Start here                                                     |
| ------------------------------------ | -------------------------------------------------------------- |
| Set up the framework in your project | [📦 Installation](getting-started/installation.md)             |
| Build your first module quickly      | [⚡ Quick Start](getting-started/quickstart.md)                |
| Understand how to organize your app  | [📁 Project Structure](getting-started/project-structure.md)   |
| Learn how modules work and their lifecycle | [Modules](core-concepts/modules.md)                      |
| Let one module call another | [Services](core-concepts/services/index.md) |
| Let modules react to what happens elsewhere | [Event Consumers](core-concepts/consumers/index.md) |
| Choose between the communication patterns | [Inter-Module Communication](core-concepts/inter-module-communication.md) |
| Understand the framework architecture | [Architecture](core-concepts/architecture.md)                 |
| Add authentication or observability  | [🎁 Contrib Middleware](contrib/index.md)                    |
| Look up API details                  | [📚 API Reference](api/index.md), or the [godoc](https://pkg.go.dev/github.com/go-monolith/mono) |
| Read the source or report an issue   | [GitHub Repository](https://github.com/go-monolith/mono)       |

### Examples

| Example | Shows |
| ------- | ----- |
| [Basic](../../../../../examples/basic/README.md) | Simple "Hello World" module |
| [Multi-Module](../../../../../examples/multi-module/README.md) | Order system with dependencies and service patterns |
| [Analytics](../../../../../examples/analytics/README.md) | Channel-based services for high-performance communication |
| [Event Emitter](../../../../../examples/event-emitter/README.md) | Event publishing and consumption patterns |
| [Cron Scheduler](../../../../../examples/cron-scheduler/README.md) | Server-scheduled cron services |
| [NATS Config](../../../../../examples/nats-config/README.md) | NATS config file with programmatic overrides |
| [AutoTLS](../../../../../examples/auto-tls/README.md) | Let's Encrypt certificates for the client listener |
| [Kubernetes Cluster](../../../../../examples/k8s-cluster/README.md) | Clustered JetStream on Kubernetes |

---

Ready to get started? Head to [Installation](getting-started/installation.md).

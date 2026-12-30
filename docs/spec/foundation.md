# Foundation Specification

This document records the framework's rules, limits and the reasons behind decisions that the code does not show. API details are in the godoc of `pkg/`, user guides in `docs/official/`.

## Project Overview

The Monolith-Framework is a Go framework for modular monolith applications built around an embedded NATS.io server:

- Modular design within a single deployable unit: one binary, run whole or, with a module selection, in several processes
- Embedded NATS server with JetStream persistence and clustering, or a client connection to an external NATS
- Event-driven inter-module communication (publish/subscribe)
- Service containers for dependency injection between modules
- Lifecycle management with automatic dependency resolution

## Core Principles

These are non-negotiable principles that guide all decisions. Treat this as a constitution for this project:

- **Modular Monolith Architecture**: The framework must support modular design within a monolith deployment model, avoiding microservices complexity while maintaining clear module boundaries. Modules should be independently developable and testable. By default they all run in a single process; a module selection may spread the modules of the same binary over several processes, without a change to the modules.

- **Developer Experience First**: The framework must prioritize ease of use, clear APIs, and comprehensive documentation. Developers should quickly understand concepts and build applications without fighting the framework.

- **Built-in Message Queue System**: NATS.io is a native, embedded component—not optional. It's the core communication mechanism for inter-module messaging and event-driven architecture. Modules communicate through NATS, not direct calls.

- **Simplicity over Complexity**: APIs should be intuitive and follow Go conventions. Prefer composition over inheritance. Configuration and behavior must be explicit and discoverable.

- **Fail Fast**: Validate configuration and dependencies early during initialization. Surface errors immediately rather than failing silently later.

### Architecture Constraints

- **Go-Only**: The framework and all components must be written entirely in Go. No language interop.

- **Minimal Dependencies**: Keep external dependencies to the absolute minimum: the NATS.io modules, the Go standard library, `golang.org/x/crypto` (ACME for AutoTLS) and `github.com/google/uuid`.

- **Standard Tooling**: The framework must work seamlessly with standard Go tools: go mod, go test, go build, go vet, go doc. No special build tools required.

- **No Secrets in Code**: Sensitive information must never be hardcoded. Modules load secrets from environment variables or secret management systems.

### Testing Approaches

- **Unit Tests for All Public APIs**: Every public function, method, and interface must have comprehensive unit tests covering happy paths, error cases, and edge conditions.

- **Integration Tests for Module Interactions**: Integration tests verify module interactions through NATS and other integration points, validating end-to-end scenarios including message publishing, subscription, and error handling.

- **Example-Driven Documentation**: Runnable examples serve as both documentation and verification that examples work correctly.

## Architecture

### Core Interfaces

- **MonoFramework** (alias `mono.MonoApplication`): registration, lifecycle, health, stats and boundary reports
- **Module**: base interface of all modules (`Name`, `Start`, `Stop`); optional interfaces under "Module Interface Hierarchy"
- **EventBus**: publish/subscribe, request/reply and access to JetStream (`EventStream()`)
- **ServiceContainer**: one per module, registers and looks up services; `ServiceLookup` is its read side
- **EventRegistry**: event definitions and consumer registrations
- **Logger**: structured logging with module context

### Service Communication Patterns

| Kind | Transport | Semantics |
|------|-----------|-----------|
| Channel | Go channels | In-process, bidirectional, ~microseconds. The handler owns its errors |
| Request-reply | NATS Core | Synchronous call, ~1ms. Errors go to the caller |
| Queue group | NATS Core | Asynchronous, one instance per group handles a message, no redelivery |
| Stream consumer | JetStream durable pull consumer | Persistent, batches, at least once. The handler acknowledges |
| Cron | JetStream message scheduler | One occurrence per schedule across the cluster, at least once. The framework acknowledges |

Events have two kinds of consumer:

- **Event consumer** (NATS Core): low latency, no persistence.
- **Event stream consumer** (JetStream): durable pull consumer with batches and explicit acknowledgement.

Emitters declare events in `EmitEvents()`; consumers register handlers in `RegisterEventConsumers(registry)`.

### Module Interface Hierarchy

Modules implement any combination of:

- **DependentModule**: declares dependencies and receives their containers
- **ServiceProviderModule**: registers services
- **ServiceConsumerModule**: declares the service contracts it calls (see "Module Boundaries (Ports and Adapters)")
- **EventBusAwareModule**: receives the event bus
- **EventEmitterModule**: declares events (embeds EventBusAwareModule)
- **EventConsumerModule**: registers event consumer handlers
- **HealthCheckableModule**: reports health
- **JetStreamRequiredModule**: needs JetStream; `Start` fails without it
- **UsePluginModule**: receives plugin instances
- **MiddlewareModule**: hooks for module lifecycle, service and event consumer registration, and outgoing messages. A middleware that provides services gets a container like a module's. `OnConfigurationChange` is deprecated and never called
- **RollbackAwareMiddleware**: tells the rollback of a failed `Start` from the final `Stop`
- **PluginModule**: starts first, stops last, outside the dependency graph. Its services are served at `services.<plugin name>.<service>`. A plugin that registers services must not share its name with a module or another such plugin

### Module Lifecycle

`Start` runs in this order:

1. Wait for JetStream and protect non-durable consumers (see "JetStream Readiness in a Cluster")
2. Start plugins, then middleware (in registration order)
3. Resolve the dependency order and collect `EmitEvents()` of every module. This runs before any regular module receives its event bus
4. Start each module in dependency order:
   1. Create and bind its ServiceContainer
   2. `SetPlugin` for each plugin
   3. `SetDependencyServiceContainer` for each dependency
   4. `ConsumeServices` is read and validated
   5. `SetEventBus`
   6. `RegisterServices`
   7. `RegisterEventConsumers`
   8. `Start`, then the `module.started` hook
5. Start the channel service routers
6. Create NATS subscriptions, streams, consumers and schedules

Services are therefore not reachable from a module's `Start`: subscriptions exist only after every module started.

- **Dependency order** is topological and deterministic: ties follow registration order. Cycles and missing dependencies are rejected.
- **With a module selection**, 4.1 to 4.7 run for every module first, then the channel service rule is checked, then the active modules are started (see "Module Selection").
- **No framework lock is held** while module or middleware code runs, so that code may query the framework.
- **Middleware hooks**: `module.stopping` is sent before a module's `Stop` (also in a rollback), so middleware can stop work that uses the module's resources; `module.stopped` after it.

### Module Selection

`WithModuleSelection`, or `MONO_MODULES` and `MONO_MODULES_EXCEPT` read by `WithDeploymentFromEnv`, choose at runtime which registered modules a process runs (`internal/lifecycle/selection.go`). The same binary then runs as a main application and as separately scaled groups of modules on one NATS.

- **Every process registers every module.** The ones not selected are idle: prepared like the others, but never started, stopped or subscribed. Decided against registering only the selected ones: dependencies and event definitions would be missing, and each process would write shared streams without the other registrations.
- **Always active**: middleware modules and plugins.
- **Channel service rule**: modules connected by a channel service are all active or all idle, or `Start` fails with `ErrChannelServiceSplit` before any module's `Start`. Two are connected when one declares the other in `Dependencies()` and the other registers a channel service. This is strict, since a module may look the service up only in its `Start`, which never runs for an idle one.
- **Stream plan**: made from all registrations. Of the settings that are not merged, those of the last registration in the plan are written, so that every process writes the same.
- **Streams of idle modules**: a stream is written by the processes that run a consumer of it. A process of an earlier version that starts late removes the subjects a release added, and those processes do not write the stream again. So a process in which all consumers of a stream are idle adds missing subjects at `Start` (best effort, at most 15s), and changes nothing else.
  - It does so only when every consumer of the plan exists with its filter. Before that, an unfiltered consumer of the earlier version would get the new messages, or none would. It logs a warning instead, and nothing is stored on them until the consumers' process has started: update workers first. A JetStream publish then fails; an event's `Publish` is NATS Core and gets no error.
  - Decided against writing the whole configuration: settings a middleware changed at registration are not known there.
- **Middleware registration hooks** do not see the registrations of idle modules.
- **NATS**: a process that scales must not become a voting JetStream member, since it still counts for the quorum after it stopped. It is one of two; the documentation recommends the client:
  - **Stateless** (`WithNATSStateless`, `MONO_NATS_STATELESS`), next to a cluster: the embedded server joins without JetStream, and requests go to the servers that store data. `Start` waits for them, since an answer missing before the first route is up reads like JetStream being disabled. Rejected without a cluster. A single storing server cannot form a JetStream cluster: `Start` then fails after the ready timeout with an error that points to `MONO_NATS_URL`. That case looks the same as a lost majority, so the error names both. The mesh grows with the square of the servers.
  - **Client** (`MONO_NATS_URL`), works next to one main application, a cluster or a NATS server run separately. It drops the options of the embedded server. Recommended because it needs one port and one connection, does not grow the mesh, and gets no more work about 35s after its network failed, against 60s for a stateless one with default pings. The client port must then be protected, since it gives access to every service.
- **Warning**: a process with `ModuleSelection.Only` and neither of them logs what it does instead. No error, since a main application may list its modules.
- **Health**: idle modules are reported with `Idle` and not counted.
- **Limits**: tested with processes on one machine only. No process checks that a module runs anywhere else. Stream settings that a middleware changes at registration are not applied to idle modules' registrations.

### Subject Naming Conventions

- **Services**: `services.<module>.<service>`, computed by the container, exactly three tokens, no wildcards
- **Events**: `events.<module>.<version>.<event-name>` by default (`helper.EventDefinition`); a custom subject has the form `events.<...>.<event-type>` with at least three tokens. Definitions have no wildcards; subscriptions may
- **Tokens**: kebab-case
- **Reserved**: event definitions cannot use `_mono.`. The framework itself uses `mono.delayed.`, `mono.dead-letter.` and `mono.dead-letter-cleanup.`, and the streams `MONO_CRON_*`, `MONO_DEAD_LETTERS` and `MONO_DEAD_LETTER_ADVISORIES`

## Starting and Stopping

### Failed and Retried Start

- **Rollback**: when `Start` fails, everything started is stopped in reverse order: subscriptions, modules, middleware, plugins. The application returns to the created state and `Start` may be called again.
- **Nothing carries over**: the event registry is restored to its state before the attempt (what the application registered itself is kept), channel routers of the attempt are cancelled, and its fetch loops hand no further batch to a handler.
- **Panics** during start become errors wrapping `ErrModulePanic` (`ErrModuleStartFailed` for a plugin) and are rolled back the same way.
- **Rollback context**: the rollback has its own context, because the `Start` context has usually ended and modules would skip their cleanup. Its budget is `ShutdownTimeout` (30s without one), or the deadline of a `Stop` that aborted the start.
- **Middleware logs**: `RollbackStart` is called instead of `Stop` on a `RollbackAwareMiddleware`, so the audit and access logs stay open for the retry. The application's `Stop` gives them their final `Stop` if no retry came.

### Start and Stop Guard

Only one `Start` and one `Stop` run at a time.

- **`Start` while starting, running, stopping or stopped** fails without effect. A stopped application cannot be restarted.
- **`Stop` during `Start`** cancels the start context and waits for the rollback (up to 2s beyond its own context) before it stops the NATS server. `Start` returns an error wrapping `context.Canceled`.
- **`Stop` during `Stop`** waits for the first and returns its result.
- **Start context**: stays live after a successful `Start` until `Stop` has finished, so modules may keep it for their goroutines.
- **Limit**: `Stop` called from a module's own `Start` or `Stop` waits for itself until its context ends.

### Graceful Shutdown Sequence

1. Fetch loops stop taking new batches. Their handlers in flight are awaited first, while every responder is still subscribed. Pinned consumers are then handed over.
2. Subscriptions are drained and worker pools emptied, module by module in reverse dependency order, so a finishing handler can still call the modules it depends on.
3. The runtime context, which every handler receives, is cancelled.
4. Modules are stopped in reverse dependency order, then middleware, then plugins.
5. The NATS client connection is drained (at most 5s) and the embedded server is stopped.

- **Timeouts**: `WithShutdownTimeout` (30s) bounds steps 1–4 when the caller's context has no deadline. `WithShutdownDrainTimeout` (30s, capped at `ShutdownTimeout`) bounds steps 1–2 together. A reserve for module `Stop` is kept from it: 5s or a quarter of the remaining time, whichever is smaller. Keep both below the orchestrator's termination grace period (30s in Kubernetes).
- **Unfinished work** is counted and logged; shutdown goes on.
- **Fetch loops are not awaited**, only their handlers: a pending fetch returns within `Fetch.Timeout`, and what it brings back is left for redelivery. `jetstream.FetchContext` is not used, because it leaves the pull request open on the server for 30s and messages delivered to it are lost until `AckWait`.

### Stop That Does Not Return

- **Bounded**: each `Stop` of a module, middleware or plugin, and each stop hook of a middleware, is awaited until its context ended plus 250ms, then abandoned. One extra second is shared by the whole shutdown, for `Stop` calls that begin after the context ended.
- **Reported**: the shutdown continues and returns an error wrapping `ErrStopAbandoned` that names it. `Start` is refused while an abandoned `Stop` still runs, and an abandoned hook's middleware gets no further hooks until it returns.
- **Limits**: an abandoned `Stop` runs on after the NATS server stopped. When `Stop` aborts a `Start`, several modules that do not return (about four) can outlast its 2s wait; the server is then stopped under the rollback and an error returned.

### Health

- `Healthy` requires: running, NATS connected, and every `HealthCheckableModule` healthy (a panicking check counts as unhealthy). Other modules are not counted.
- `FrameworkHealth.JetStream` reports whether JetStream is usable and is nil when it is disabled. It is deliberately **not** part of `Healthy`: without quorum every server loses JetStream, and counting it would have the survivors restarted. Use it in a readiness probe, never in a liveness probe.

## Handlers

### Handler Concurrency (Worker Pools)

nats.go runs one subscription's callbacks one at a time, so one slow handler would delay every later message. Each request-reply service, queue group and event consumer therefore has a bounded worker pool.

| | Default concurrency | When pool and queue are full |
|---|---|---|
| Request-reply | `GOMAXPROCS × 4` (`WithDefaultServiceConcurrency`) | Rejected with `ErrServiceOverloaded`; without a reply subject, dropped and counted |
| Queue group, ACK mode | 1 | Rejected with `ErrServiceOverloaded` |
| Queue group, optimistic mode | 1 | Held back (back-pressure) |
| Event consumer | 1 | Held back, also when the event carries a reply subject |

- **Options**: `ServiceOptions{MaxConcurrency, MaxPending}`, set with `WithMaxConcurrency`, `WithMaxPending`, `QGHP.Options` or `RegisterEventConsumerWithOptions`. `MaxPending` defaults to `16 × MaxConcurrency`, at least 256, to absorb bursts before shedding load.
- **Serial by default** for queue groups and events: handlers that count or apply state changes in order rely on arrival order. A concurrency of 1 is strictly in order.
- **Events are never rejected or answered**: an event published through JetStream has the publish acknowledgement's inbox as reply subject, and an error sent there would fail a publish the stream had stored.
- **Queue group ACK** is sent by the framework once the pool accepted the message, before the handler runs. If the ACK cannot be sent the handler is skipped, since the sender will re-send. Handler errors are only logged.
- **Several queue groups on one service**: every group receives the message, and the send succeeds when one group accepted it. It fails with `ErrServiceOverloaded` when every group rejected it, or 250ms after the first rejection without an ACK. A group that rejected a message does not handle it later, and logs a warning. Decided against holding it back in the full group: the sender would time out, re-send, and have it handled twice. The sender counts the groups of its own registration, so during a deploy that adds a group it can report an overload although the new group accepted the message.
- **A worker that gets no processor**: with few CPUs a started goroutine can wait milliseconds for its turn, behind the client, server and subscription goroutines that keep waking each other: long enough to fill the queue of a fast handler. When half of the queue is taken and the worker has still not run, the pool starts a second goroutine for the same place; the first to run takes it. Order and concurrency are unchanged. This makes such rejections rarer but does not rule them out.
- **During shutdown** a late request is answered with `ErrServiceUnavailable`; a late event is dropped with a warning.
- **Not pooled**: stream consumer, event stream consumer and cron services, which are pull loops.

### Request Deadlines

- **Headers**: request-reply and queue group clients send the context deadline as `Mono-Deadline` (Unix milliseconds) and `Mono-Timeout` (remaining milliseconds). The default is 30s for request-reply and 5s for queue groups in ACK mode. Middleware may change or remove them.
- **Request-reply handlers** run with a context that ends at the caller's deadline and is cancelled when the handler returns. Background work must derive from `context.WithoutCancel(ctx)`.
- **Expired requests are dropped** before the handler runs (queue wait counts) once the deadline passed by more than the skew allowance (`WithDeadlineSkewAllowance`, 250ms).
- **Clock skew**: `Mono-Deadline` counts only when it is within 24h and agrees with arrival plus `Mono-Timeout` within the allowance; otherwise arrival plus `Mono-Timeout` is used.
- **Queue groups and events are never dropped for expiry**: the ACK promised processing, and an event has no caller. Their handlers get the runtime context.
- **Nested calls** inherit the deadline. It is not capped at the callee's default.
- **Not covered**: time spent in the NATS client buffer is seen only through `Mono-Deadline`.

### Handler Errors and Panics

- **Request-reply**: an error reaches the caller at once. A nil response is an empty reply. A reply that cannot be sent (too large) returns `ErrReplyFailed`: the handler did run.
- **Error types on the wire**: `Mono-Error: true` with `Mono-Error-Type`. `overloaded`, `shutting-down`, `handler-panic` and `reply-failed` are the framework's; a user error type that would equal one gets the suffix `-error`.
- **Panics** in framework-dispatched handlers and event bus callbacks are recovered and logged with the stack, and the subscription goes on. A request-reply caller gets `ErrHandlerPanic` with a fixed text, since the panic value may hold request data.
- **Acknowledgement after an error or panic**: cron occurrences are Nak'd. Stream and event stream batches are left alone, so what the handler did not acknowledge is redelivered after `AckWait`; an immediate Nak would redeliver at fetch speed.
- **Undecodable messages** (typed batch handlers): the message is left out, the handler gets the others, and the error wraps `helper.ErrUndecodableMessage`. The message is neither acknowledged nor terminated, unless `DeadLetterConfig.TerminateUndecodable` is set.

### Dead Letters

A message delivered `MaxDeliver` times is not delivered again. The default is 3 for stream consumer and cron services; event stream consumers have no limit unless configured. The framework logs every given-up or terminated message at Error and counts it. A message the server terminated because it was no longer in the stream is logged at Warn and counted as `Deleted`: after a server of a cluster restarted, this is mostly a message that was handled and acknowledged. It is not hidden, since a purge or a stream limit can give the same reason. The reason `Message deleted by stream limits` stays an Error. With a `DeadLetterConfig` a given-up message is also kept:

- **Copy**: the message is published to the dead-letter subject (default `mono.dead-letter.<stream>.<consumer>` in `MONO_DEAD_LETTERS`) with `Mono-Dead-Letter-*` headers, at least once, across restarts and instances. The server's advisories are kept in `MONO_DEAD_LETTER_ADVISORIES` for 7 days.
- **Original**: deleted from a work-queue stream. Deleted from an interest stream once no other consumer has to handle or dead-letter it. Kept on a limits stream.
- **Too large** for the added headers: the dead letter has no payload and the original is kept.
- **Terminated by the handler** (`Msg.Term`): not dead-lettered; that is the handler's decision.
- **Rejected**: a dead-letter subject the consumer itself receives, and any registration on the two framework streams. A dead-letter subject on an interest stream without a consumer for it fails and is retried, since the server would acknowledge without keeping it.

## JetStream

Rules common to everything below:

- **Nothing is deleted or moved automatically.** The framework cannot tell what was left behind from what another running version or application uses. It reports and names the `nats` command to run. The exception is a legacy durable on a work-queue stream (see "Event Stream Consumer Durable Naming").
- **Extra lookups happen only after a rejection**, so a `Start` that succeeds makes few requests.
- **Conflicting registrations are rejected before anything is created**, in one stream plan built from all registrations.
- **Durable state survives restarts**, so a configuration the server rejects would fail every `Start`. Errors therefore name the registration, the stream and both values.

### JetStream Required (Fail Fast)

Without JetStream, these fail `Start` at once with `ErrJetStreamNotEnabled`: registering a stream consumer service, cron service or event stream consumer, and starting a module, middleware or plugin whose `RequiresJetStream()` is true (kv-jetstream and fs-jetstream are). Otherwise the missing API looks like a cluster still forming, and `Start` would only fail after the ready timeout.

**Not covered**: event stream consumers the application registers before `Start` fail only at stream setup.

### JetStream Readiness in a Cluster

- **Wait**: `Start` waits until JetStream answers before it starts plugins and modules, since a cluster has no JetStream until it has a quorum. Failing instead would restart the servers and tear down the routes the others wait for.
- **Retry**: stream, consumer and schedule setup is retried while the error clears by itself (timeouts, no responders, no leader or peers yet). Other errors fail at once. The exception is "stream not found" right after a setup step wrote that stream, which a forming cluster can answer: the step is run again for up to 15s.
- **Create before update**: a stream is written with a create request, and with an update only when that is rejected. In a cluster, nats-server (v2.15.4) leaves an update of a stream that is just being created unanswered, and often the create too, so processes that start together on an empty cluster waited 5 to 30s. What remains is up to 4s in which the server lists consumers that have no leader yet.
- **Bounds**: `WithJetStreamReadyTimeout` (2 minutes) for the wait and for each step, 15s per attempt, and the `Start` context.
- **Non-durable consumers** (`internal/jsprotect`): the server deletes one about 5s after it starts unless something pulls it. Right after server start, and again in `Start`, the framework raises that threshold to 1h for pull consumers still at the default, so setup has time to convert its own. Best effort: in a cluster, a consumer whose leader is elected more than 5s before quorum can still be lost.

### Stream Plan (Registrations Sharing a Stream)

Writing a stream replaces its whole configuration, so registrations that share a stream are planned together (`internal/lifecycle/stream_plan.go`):

- **Subjects**: every write sends the union of all registrations' subjects, without those another one covers. Two that overlap without either covering the other are rejected.
- **Filters**: when registrations listen on different subjects, each consumer is filtered on its own. A caller's own filter is kept. Existing durables get their filter before new consumers are created.
- **When sharing ends**, a filter the framework set (metadata `mono.filter`) stays, since the stream may still hold the removed registrations' messages.
- **Must agree** across registrations of a stream: storage type, work-queue retention, the settings that can only be switched on, and `AllowAtomicPublish`. Other settings are not merged; the registration set up last wins (services in name order, then event stream consumers).
- **Durable names** must be unique on a stream.
- **Limit**: during an upgrade, instances older than the plan write only their own subjects until they are replaced.

### Stream Consumer Durable Naming

- **Name**: `<module>-<service>`, replacing any name the caller sets. `Name` and `Durable` are both sent, so the server keeps the consumer and its position.
- **Older versions** (up to v0.1.x) sent a `Name` only, which the server treats as non-durable. Such a consumer is converted in place and keeps its position. Two updates are needed, because the first still applies the inactivity threshold.
- **Settings NATS cannot change** on a consumer (deliver policy and start position, ack policy, replay policy, `MaxWaiting`, memory storage): the existing value is kept and a warning at every start names the `nats consumer rm` that applies the change. Decided against failing: the deployment could not start until someone deleted the consumer and its position. The cost is that only the log says a value is not in effect.

### Event Stream Consumer Durable Naming

- **Name**: `<consumer-module>-<event-module>-<event>-<version>`, with `-2`, `-3`, … for repeated registrations by one module. It depends only on the registration, never on start order.
- **Legacy durables** (up to v0.0.11) were named by start order. They are migrated once per stream, recorded in the stream metadata `mono.legacy-consumer-migration`:
  - **Work-queue stream**: the legacy durable is deleted before the new one is created. Nothing is lost, as unacknowledged messages stay in the stream.
  - **Other streams**: the new durable continues at the legacy position only when that position is unambiguous. Otherwise the retained messages are delivered again, with a warning: replay is preferred over loss.
  - **Not detectable**: one deploy that removes the only consumer module of an event and adds another; the new one continues at the old position. Split it across two deploys.
  - Leftover legacy durables are reported at every start.

### Immutable Stream Settings

- **Cannot be changed**: the storage type, and retention to or from work-queue.
- **Can only be switched on**: `DenyDelete`, `DenyPurge`, `Sealed`, `AllowMsgTTL`, `AllowMsgSchedules`.
- **Result**: `Start` fails with `ErrStreamConfigImmutable`, naming the setting and both values.
- **Sealing**: a stream can be sealed only after it was created, and not together with message schedules.
- **No automatic migration**: two streams cannot hold the same subject, so handing the subjects over leaves a moment in which plain publishes are lost silently.
- **Way out**: keep the value, or register a new service name or event version on a new stream, switch the publishers, and remove the old stream once it is drained.

### Rejected Stream and Consumer Writes (Existing State in the Way)

- **Second consumer on a work-queue stream** (`ErrWorkQueueConsumerConflict`): each message goes to one consumer, so overlapping filters are rejected. The usual cause is a renamed module or service. Way out: `nats consumer rm`; unacknowledged messages stay in the stream and go to the new consumer.
- **Subjects another stream holds** (`ErrStreamSubjectsOverlap`): caused by renaming a stream, or by turning a stream consumer service into a cron service of the same name. The error names the holders and where they come from.
- **Lowered `ConsumerLimits`**: the server checks new limits against the existing consumers.
  - `MaxAckPending` is lowered on the named consumers and the stream is written again, only when all of them belong to registrations of this stream.
  - `InactiveThreshold` is never lowered, since the server could then delete the consumer with its position. `Start` fails; deploy the consumers first, then the limit.
  - A consumer that inherits the stream's `InactiveThreshold` can be deleted when nothing pulls it for that long. This is logged at every start.
- **Not verified**: the limits check in a cluster.

### Leftover Streams and Consumers

Durable names and subjects derive from registration names, so a rename or removal leaves the old stream or consumer behind. The framework marks what it creates with the metadata `mono.registration` and warns at every start about marked objects without a registration. The report is best effort: at most 64 consumers, 64 streams and 10s. KV, object store, cron and dead-letter streams are skipped, and objects created before the marker existed are not recognised.

### Fetch Loops

- **Errors** are logged at most every 10s: Warn when they clear by themselves, Error otherwise.
- **Deleted consumer**: detected by a lookup, logged at Error and repeated every 5 minutes. The loop resumes when the consumer exists again but does not recreate it: consumers are deleted on purpose, and recreating one could replay the stream. Restart an instance to create it.

### Pinned Delivery

`StreamConsumerConfig.Delivery: DeliveryPinned` lets one instance at a time handle a consumer's messages, in order.

- **Takeover**: another instance takes over when the active one has not pulled for `PinnedTTL` (default 30s, or twice `Fetch.Timeout` if longer; at least 1s above `Fetch.Timeout`). While a handler runs, the instance keeps its pin with one-byte pulls, which fetch no message. At `Stop` it hands over at once, unless its handler is still running.
- **Order**: failures keep the order only with a batch size of 1.
- **Requires** explicit acknowledgement; `MaxAckPending` is set to the batch size.
- **Changing `Delivery`** keeps the position, but instances with the other setting consume nothing until they are replaced.

### Delayed Publish

`helper.WithDelay` and `helper.WithDeliverAt` publish to a stream consumer service through a one-shot message schedule; `CancelDelayed` removes a waiting message.

- **Opt-in** with `StreamConsumerConfig.DelayedPublish`, because message schedules cannot be switched off again on a stream. Without it: `ErrDelayedPublishNotEnabled`.
- **Subject**: `mono.delayed.<module>.<service>.<id>`, outside the service's subjects, so the handler does not receive the message early. Consumers without a filter on that stream get one.
- **Id**: random, or derived from `WithMsgID`, so that a retry replaces the message instead of adding one.
- **Limits**: not for event stream consumers or interest retention. The stream's limits also apply to waiting messages, which `MaxAge`, `MaxMsgs` or `MaxBytes` can remove. A message goes to the subject the service had when it was published.

### Atomic Batch

`helper.PublishBatch` stores up to 1,000 messages in one stream, or none.

- **Opt-in** with `StreamConfig.AllowAtomicPublish`; all subjects must belong to one stream.
- **Unknown outcome**: when the acknowledgement of the last message is lost, retry with the same message IDs. `ErrBatchDuplicate` then means that a message of the batch is already stored; whether that was the earlier attempt is for the caller to judge.
- The capability is the optional interface `types.BatchPublisher` on the event bus, so the module-scoped bus can check boundaries.

### Cron Service Design

Schedules live on the server (nats-server v2.14+, ADR-51), so one message fires per occurrence in a cluster, without tickers or leader election in the application. A server before 2.12 ignores the stream setting they need, so `Start` compares the written stream with the request and fails with `ErrMessageSchedulesNotSupported`, also for delayed messages. 2.12 rejects the schedule itself.

- **Subjects**: occurrences arrive on `services.<module>.<service>`. The sub-subjects `.schedule`, `.control` and `.one-shot` are reserved.
- **Stream**: `MONO_CRON_<module>_<service>`, one per service, keeping up to 256 occurrences. `CronServiceConfig.Replicas` sets its replicas: with one, the schedule stops while its server is down.
- **Formats**: five- or six-field (seconds first) cron expressions, aliases (`@daily`), intervals (`@every 5m`, at least 1s) and one-shot (`@at <RFC 3339>`). `TimeZone` applies to cron expressions only. `SourceSubject` delivers the last message of another subject instead of `Payload`.
- **Published only when changed**: a new schedule message restarts an interval, so publishing at every `Start` would keep long intervals from ever firing. When the lookup fails, nothing is published and the step is retried.
- **One-shot schedules** are removed by the server once fired, so the framework records them on `.one-shot` and does not schedule them again. A crash between the two publishes can run the job twice; the other order could lose it. Decided against looking for the stored occurrence instead: it may come from the source subject or any publisher, and it can expire.
- **Durable** `<module>-<service>-cron`: an occurrence that fired while the application was down is delivered afterwards. A newly created consumer skips the occurrences already stored, which would otherwise run the job once each.
- **Acknowledgement** is the framework's: Ack on nil, Nak on an error or panic, up to 3 deliveries. The handler must not acknowledge. While it runs, an in-progress signal every 10s keeps the occurrence from being redelivered, so there is no handler time limit; a handler that never returns holds its occurrence as long as the process lives.
- **Retiring**: set `Deprecated: true` and deploy, which removes the schedule on the server; remove the registration in a later release. Removing it directly leaves the schedule running, which is reported at start.
- **Middleware** does not wrap cron handlers.
- **Limits**: two instances starting at the same moment on a stream without a schedule both publish it, and a one-shot schedule that is already due can then fire twice. Instances of older versions, which publish at every `Start`, restart intervals until all are upgraded.

## Module Boundaries (Ports and Adapters)

The framework supports the hexagonal layout described in `docs/architect/hexagonal-architecture.md`. It enforces the boundary **between** modules; the layout inside a module is a convention.

### Contracts

- **Typed service contracts**: `helper.RequestReplyService`, `QueueGroupService` and `StreamConsumerService` declare a service once, and both sides use that value (`Register`; `Call`, `Send`, `Publish`). They are the counterpart of `EventDefinition[T]`. Constructors panic on a name that is not kebab-case, which surfaces at process start. Channel services have no contract type.
- **Contract packages**: a provider publishes its DTOs, service definitions and events in `<module>/contract`, which imports only the standard library, `pkg/types`, `pkg/helper` and other contract packages. Consumers import nothing else of the provider. `monotest.CheckImports` checks this, since no runtime check can.
- **`WithMsgID(id)`** on a publish makes a retry safe within the stream's duplicate window: a publish error does not prove that the message was not stored.
- **`ServiceLookup`** is the read side of `ServiceContainer`. Adapters store a dependency's container as this type, so registering on it does not compile.
- **`ConsumeServices()`** (opt-in) lists every contract a module calls. Each must come from a declared dependency or a plugin, exist, and have the registered type, or the module's start fails. Using a dependency's service that is not listed is then a violation. Channel and plugin services are not checked.

### Runtime Checks

Modules receive a **dependency view** instead of a provider's container, and a **scoped event bus** and event registry. These record how a module uses its dependencies and detect:

| Violation | Cause |
|---|---|
| `register-on-dependency` | Changing a dependency's container |
| `channel-consumer-mismatch` | Getting a channel service under another module's name |
| `undeclared-service-use` | Using a dependency's service that is missing from `ConsumeServices()` |
| `undeclared-service-subject` | Publishing or requesting to a service of a module that is not a dependency |
| `foreign-service-subscription` | Subscribing to another module's service or delayed subjects, also through a wildcard or a consumer filter |
| `runtime-context-replaced` | Calling `SetRuntimeContext` on the bus |

- **Non-strict by default**: a violation is counted, logged once and goes through, so existing applications keep working. With `WithStrictModuleBoundaries()` it fails with `ErrModuleBoundaryViolation`. Run non-strict, fix what is reported, then turn strict on.
- **Always in effect**: `Entries()` on a view returns descriptions without handlers and channels.
- **Report**: `ModuleBoundaries()` returns, per module, the services used, unused dependencies and contracts, and violations. Unused ones are information, since adapters look services up at call time. `Stop` logs a summary.
- **Not checked**: JetStream access through `EventStream()`, a module's own and plugin containers, the stream subjects and filters of stream consumer services, and modules that hold the application object. `MonoApplication.Services(name)` and `EventBus(name)` are for the host program only.

### monotest

`monotest` runs a module without NATS in the framework's lifecycle order, with the same views and checks. `CheckModule` reports boundary deviations and `CheckImports` checks the contract package rule. See `monotest/monotest.spec.md`.

## NATS

### Configuration

- **Functional options** (`WithXxx`): validated when applied, the last one wins, and cross-field checks run after all of them.
- **Client-only mode**: `WithNATSExternalServer` connects to an external server or cluster instead of embedding one. Module code is the same; options of the embedded server are rejected. The first connect is retried until the startup timeout, but authentication, TLS and file errors fail at once.
- **Config file** (`WithNATSConfigFile`): options override it, and `WithNATSClustering` is merged into its `cluster{}` block. A `jetstream{}` block enables JetStream like `WithJetStreamStorageDir`. Without a host in the file or an option, the server listens on every interface, which is logged at Warn.
- **No configuration reload**: the server refuses it, because a reload would apply the file alone and drop everything the options added (TLS, authentication, JetStream). Decided against applying the options again: nats-server has no hook for it.
- **Disk sync**: an acknowledged message survives a process crash, but on a single server a power loss can lose up to 2 minutes of messages. `WithJetStreamSyncInterval` shortens that; `WithJetStreamSyncAlways` closes it at about ten times the cost per publish.
- **Start errors**: a failed server start returns the reason nats-server logged instead of only a timeout.
- **Credentials** are redacted from logs and errors; URLs are named by index.

### NATS Client Connection

- **One connection** serves all modules. Disconnects, reconnects and client errors are logged; modules are not notified. Reconnecting follows nats.go's defaults with the embedded server and is unlimited in client-only mode. `WithNATSClientOptions` overrides both.
- **In-process write deadlines**: nats.go sets and clears a write deadline on every flush, which on a `net.Pipe` creates a timer each time. `internal/nats/inprocess.go` keeps one timer running instead; a write still fails at its deadline and never before.
- **During a disconnect**, NATS Core messages can be lost; use JetStream where that matters.
- **Pending limits** (`WithPendingLimits`) bound the client buffer of a subscription: 10,000 messages or 16 MB for request-reply, nats.go's defaults for queue groups and events. When it is full, messages are dropped and logged as a slow consumer; a request-reply caller then sees a timeout, not `ErrServiceOverloaded`.
- **`ChanSubscribe`** does not close the caller's channel.

### Stats

- **`SubscriptionStats()`**: client buffer, worker pool and rejected, expired and dropped counts per subscription. No requests. Look here first when calls are slow: growing `PendingMsgs` means the dispatcher is behind, growing `PoolQueued` means the handlers are.
- **`StreamConsumerStats(ctx)`** and **`StreamHealth(ctx)`**: consumer and stream state from JetStream, one request per item, at most 5s. Items that could not be read have `Error` set. A message given up after `MaxDeliver` shows only in the counters.
- **`WithSubscriptionStatsLogInterval`** logs them periodically at Debug.

### Service Discovery and Stats (NATS services protocol)

`WithServiceDiscovery` answers the `$SRV.PING`, `INFO` and `STATS` subjects of the NATS services protocol (ADR-32), so the `nats micro` CLI works.

- **Mapping**: one protocol service per module with request-reply services; each of those is an endpoint.
- **`micro.AddService` is not used**: it would bypass the worker pools and send its own error headers.
- **Stats** count handler runs. Queue wait, expired and rejected requests are in the `data` field.
- **Visibility**: any client that reaches the server can read them, including `last_error` and the metadata. Restrict `$SRV.>` when the port is exposed, and keep secrets out of error messages.

### Clustering Options

- **`WithNATSServerName`**: required with clustered JetStream. It must be unique in the cluster and stable across restarts, because stored state belongs to it. A StatefulSet pod name is both; a Deployment pod name is not stable.
- **`WithNATSClustering`**: with JetStream, at least one route is required. Every server may list the same routes, itself included. Credentials in route URLs must be percent-encoded.
  - **One name for several servers** is logged at Warn: nats-server picks a random address of the name for each connection, so with route pooling the connections of one route can reach different servers and stay incomplete. A Service with one virtual address in front of the servers has the same problem and is not detected. Decided against resolving the name to one route per server, since addresses change and route TLS verifies the host, and against turning pooling off, since every server must use the same pool size.
- **`WithNATSClusterAuth`**: sets route credentials and adds them to every route URL without its own.
- **`WithNATSClusterTLS`**: mutual TLS between servers. Servers with and without it cannot connect to each other.
- **`WithNATSClientTLS`**: TLS for clients from certificate files, with optional client certificates. The client CA must be separate from the route CA, or a client could join as a cluster peer. A client certificate authenticates but does not authorize.
- **Certificate renewal**: files are checked at most every 10s on a handshake (`pkg/certreload`), so a renewal needs no restart. A certificate that fails to load keeps the previous one. CAs are read once. Clients can use `helper.NATSClientTLS`.
- **`WithNATSSystemAccount`**: adds a `$SYS` user for operator tooling. Clients without credentials keep working; other credentials, accepted before, are then rejected. It cannot be combined with a config file that defines accounts or authorization.
- **`WithJetStreamDefaultReplicas`** (1–5): replicas of streams that set none. Use 3 in a cluster of at least 3 servers; 2 tolerate no loss.

### AutoTLS Design

`WithNATSAutoTLS` obtains and renews a Let's Encrypt certificate for the **client listener only**. Implementation rules are in `internal/nats/autotls.spec.md`.

- **Challenge**: http-01 only, on a listener (default `:80`) that stays up for renewals. tls-alpn-01 needs port 443, and `autocert` has no dns-01, so wildcard domains are rejected.
- **Certificates**: one per domain, selected by SNI. `Domains` is also the allowlist, and connecting by IP is refused.
- **`CacheDir`** is mandatory: losing it means reissuing at every start until the CA's rate limits are reached. It must not be shared between nodes, since it has no locking.
- **Startup**: certificates are fetched before `NewMonoApplication` returns, within `StartupIssueTimeout` (60s; negative disables), so a wrong domain or an unreachable port fails early.
- **Clients must use TLS**, so enabling it breaks plaintext clients. `allow_non_tls` is rejected. The framework's own client connects in-process.
- **Not combined with** `WithNATSDontListen`, `WithNATSClientTLS` or a config file with a `tls{}` block.
- **Routes are not covered**: they need client certificates and are dialled by private address, which a public ACME certificate does not serve. Use `WithNATSClusterTLS`.

## Built-in Middleware

- **Request ID** (`middleware/requestid`): accepts, creates and propagates the ID to handlers and nested calls. Incoming IDs are written by any client, so they are cut to 128 bytes and unsafe characters become `_`. The access log applies the same rule (`internal/reqid`).
- **Access log** (`middleware/accesslog`): its proxies on a module's channels stop at `module.stopping`, before the module closes them. Not covered: channel services of a middleware registered after it, and providers that close their channel when the runtime context ends.
- **Audit** (`middleware/audit`): log of framework events and module entries, with optional hash chaining.
  - The chain advances only after an entry was written. A failed write is returned to the caller, and the next entry starts on a new line.
  - `SaveAuditTrail` waits for confirmation, which works only while the channel routers run. From a module's `Start` or `Stop` it returns `ErrConfirmationUnavailable`; use `AsyncSaveAuditTrail` there. Decided against confirming without the router, which keeps the confirmations of different modules apart.
  - With chaining, an entry whose event type, module name or service name contains `|` is refused (`ErrAmbiguousEntry`), because the hash input is joined with it. Decided against an escaped format, so logs of every version stay verifiable.
- **Log writers** of the access log and audit are flushed and closed at `Stop`, except `os.Stdout` and `os.Stderr`.

## Built-in Plugins

- **kv-jetstream** (key-value buckets) and **fs-jetstream** (object storage) implement the interfaces of `pkg/storage` and require JetStream.
- **Storage type mismatch**: NATS cannot change a bucket's storage type, so `Start` fails with `ErrStorageMismatch`. `RecreateOnStorageMismatch` (opt-in) deletes and recreates the bucket after copying it to a backup bucket kept for 7 days. The new bucket is empty and restoring is manual.

## Performance Targets

- Message throughput: >40,000 msgs/sec on commodity hardware
- Base memory footprint: <20MB (framework core only)
- Framework startup: <10ms to initialize embedded NATS
- Service latency: ~1ms for Request-Reply, ~microseconds for Channel services

## Directory Structure

```
mono/
├── mono.go, options.go, exports.go   # Root package: constructor, options, aliases
├── pkg/                  # Public API (never imports internal/)
│   ├── types/            # Interfaces, configuration and definitions
│   ├── errors/           # Sentinel errors, wrappers, subject validation
│   ├── helper/           # Typed services, events and publish helpers
│   ├── storage/          # Storage interfaces implemented by the plugins
│   ├── certreload/       # TLS certificate reloader
│   └── mono/             # Tests of the root package's public API
├── internal/
│   ├── app/              # Application: options, Start/Stop guard, health
│   ├── lifecycle/        # Module lifecycle, handlers, JetStream setup, cron, dead letters
│   ├── container/        # ServiceContainer, service clients, dependency views
│   ├── eventbus/         # NATS and JetStream wrapper, module-scoped bus
│   ├── registry/         # Module, plugin and event registries, dependency order
│   ├── boundary/         # Module boundary recorder
│   ├── nats/             # Embedded server, client connection, TLS, clustering
│   ├── workerpool/       # Bounded worker pool
│   ├── middleware/       # Middleware chain
│   ├── jsprotect/        # Protection of non-durable consumers
│   ├── jsrecreate/       # Bucket backup and recreation for the plugins
│   ├── logger/, output/, reqid/      # Logging, log writers, request ID rule
│   └── covergate/        # Tests that keep the coverage configuration in sync
├── middleware/           # accesslog, audit, requestid
├── plugin/               # fs-jetstream, kv-jetstream
├── monotest/             # Module tests without NATS
├── examples/             # Runnable examples
├── test/integration/     # Integration tests
├── bench/                # Benchmarks
└── docs/                 # spec/ (this file), architect/, official/ (gomono.dev site)
```

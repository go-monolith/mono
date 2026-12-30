---
title: "Module Selection"
description: "Module selection runs only some modules of an application in a process, chosen at runtime by environment variables, so that a few modules can be scaled on their own with the same binary."
---

Module selection chooses, at runtime, which modules of your application a process runs. You build and ship one binary with one `main.go`; environment variables decide which part of it each deployment runs.

Use it when a few modules need more or different machines than the rest. For example, an application has ten modules, and `image` and `pdf` need fast CPUs and must scale with the load. The other eight keep running as they do now, and `image` and `pdf` run in a deployment of their own, on better machines, with autoscaling.

**What you'll learn:**
- How to turn module selection on, and the environment variables it reads
- What an idle module does and does not do
- Why modules that use each other's channel services stay together
- How a worker uses the NATS of the main applications: stateless, or as a client
- How to deploy the main application and a scaled group on Kubernetes

**Prerequisites:**
- [Services](../core-concepts/services/index.md) and [Event Consumers](../core-concepts/consumers/index.md)
- [Clustering and Kubernetes](clustering.md): the main application usually runs as a cluster of three

---

## Turn It On

Add one option to `main.go`, and keep registering **every** module:

```go
app, err := mono.NewMonoApplication(
    mono.WithNATSServerName(os.Getenv("POD_NAME")),
    mono.WithNATSClustering("shop", "0.0.0.0", 6222, routes), // routes to the main applications
    mono.WithJetStreamStorageDir("/data/jetstream"),
    mono.WithJetStreamDefaultReplicas(3),
    mono.WithDeploymentFromEnv(), // reads the variables below
)
if err != nil {
    log.Fatalf("configure: %v", err)
}

modules := []mono.Module{
    users.NewModule(), orders.NewModule(), /* ... */ image.NewModule(), pdf.NewModule(),
}
for _, m := range modules {
    if err := app.Register(m); err != nil {
        log.Fatalf("register: %v", err)
    }
}
```

Then start the same binary with different settings:

```bash
# The main applications, three of them: everything but the two modules
MONO_MODULES_EXCEPT=image,pdf ./app

# A worker, as many as you need: only the two modules
MONO_MODULES=image,pdf MONO_NATS_STATELESS=true ./app
```

The worker needs no address and no other `main.go`. It finds the main applications through the routes of `WithNATSClustering`, and stores nothing.

Without any of the variables the application runs all its modules, as it does without the option. On a laptop nothing changes.

:::note
**Only one main application?** It cannot form a cluster, so `MONO_NATS_STATELESS` does not work. Let the workers connect to it with `MONO_NATS_URL`: see [One main application](#one-main-application).
:::

## Settings

| Variable | Meaning |
|----------|---------|
| `MONO_MODULES` | The modules to run, separated by commas. All others are idle |
| `MONO_MODULES_EXCEPT` | The modules **not** to run. All others are active |
| `MONO_NATS_STATELESS` | `true`: the embedded NATS server joins the cluster of `WithNATSClustering` without storage and without a vote |
| `MONO_NATS_URL` | Connect to this NATS server instead of starting an embedded one. Several URLs are separated by commas |
| `MONO_NATS_CREDS` | Path of a NATS `.creds` file |
| `MONO_NATS_USER`, `MONO_NATS_PASSWORD` | User and password of the NATS server |
| `MONO_NATS_CA` | Path of the CA that the server certificate must chain to; enables TLS |
| `MONO_NATS_CERT`, `MONO_NATS_KEY` | Paths of a client certificate and its key; enables TLS |

- Set `MONO_MODULES` or `MONO_MODULES_EXCEPT`, not both.
- Names are the modules' `Name()`. A name that is not registered fails the start, so a typing error never leaves a module running nowhere unnoticed.
- `MONO_NATS_STATELESS` works as [`WithNATSStateless`](../api/framework.md#withnatsstateless). `WithJetStreamStorageDir` is ignored, and nothing is written to disk.
- `MONO_NATS_URL` makes the process a client, as [`WithNATSExternalServer`](../api/framework.md#withnatsexternalserver) does. The options of the embedded server, such as `WithNATSPort`, `WithNATSClustering` and `WithJetStreamStorageDir`, are then ignored, so `main.go` needs no `if`. The credentials and TLS variables without it are an error, and so is `MONO_NATS_STATELESS=true` together with it.
- A process with `MONO_MODULES` and neither NATS setting logs a warning that says what it does instead. For a main application that lists its modules this is fine.
- The settings are read once, when the application is created. A running process does not change its selection; start it again with other values.

To set the selection in code instead, use [`WithModuleSelection`](../api/framework.md#withmoduleselection).

## Active and Idle Modules

Every process knows every module. The selected ones are **active**, the others **idle**:

| | Active | Idle |
|---|---|---|
| Constructed, dependencies and event bus set | Yes | Yes |
| `RegisterServices`, `RegisterEventConsumers` | Called | Called |
| `Start`, `Stop` | Called | **Never called** |
| Handles requests, events, stream messages and cron occurrences | Yes | No |
| Its services can be called from this process | Yes | Yes, the call goes over NATS |
| Its events can be consumed in this process | Yes | Yes |
| [`Health`](../api/framework.md#health) | Its own check counts | `Idle` is true, and it does not count |

This is why the split needs no change in your modules. `orders` looks up the `image` container and calls `resize` as before; the request travels over NATS to a worker that runs `image`, and the answer comes back the same way. Events, queue groups, stream consumer and cron services work across the processes in the same way as between the [instances of a cluster](clustering.md#what-a-cluster-changes).

Middleware modules and plugins run in every process. They cannot be left out.

:::tip
Open connections and start goroutines in `Start`, not in the constructor or in `RegisterServices`. Those two also run for an idle module, so work started there runs in processes that don't need it.
:::

## Channel Services Stay Together

A [channel service](../core-concepts/services/channel.md) is a pair of Go channels, so it works only inside one process. Modules that are connected by one must therefore be selected together. If `image` uses a channel service of `thumbs`, then `MONO_MODULES=image` fails the start before any module runs:

```
module selection: modules connected by a channel service must run in the same process:
image selected without thumbs (image uses the channel service thumbs/render); select all of them or none
```

The rule in detail:

- Two modules are connected when one lists the other in `Dependencies()` and the other registers a channel service.
- It holds in both directions: selecting `thumbs` without `image` fails too.
- It holds across a chain: if `pdf` also depends on `thumbs`, then `image`, `pdf` and `thumbs` go together.
- It is strict. A module that depends on `thumbs` only for another of its services counts as connected, since the framework cannot know before `Start` which services a module will look up. The message then says "depends on" instead of "uses".
- A channel service of a middleware module connects nobody, since middleware runs everywhere.

The error wraps `ErrChannelServiceSplit`. To separate such modules, replace the channel service with a [request-reply](../core-concepts/services/request-reply.md) or [queue group](../core-concepts/services/queue-group.md) service.

## One NATS for All Processes

All processes of the application must use the same NATS. A worker does so in one of two ways:

| | Stateless worker | Client worker |
|---|---|---|
| Setting | `MONO_NATS_STATELESS=true` | `MONO_NATS_URL=...` |
| NATS server | Embedded, joins the cluster | None |
| Stores data, votes | No | No |
| Needs | The cluster port, password and certificate | The client port, and a client certificate if required |
| When a main application stops | Connected to the others already; requests it was handling fail | Reconnects to another one; requests in flight fail |
| Connections | To every other server | One |
| Use it for | Workers next to a cluster of main applications | A single main application, a NATS server you run yourself, or very many workers |

### Stateless workers

Think of the cluster as a committee that keeps an archive. The main applications are members: they vote, and they hold the files. A stateless worker is staff in the same building. It talks to everyone directly, but has no vote and no files, so it can come and go.

- **Scaling is safe.** JetStream needs a majority of its voting servers, and stateless ones do not count.
- **Start waits for the cluster**, at most [`WithJetStreamReadyTimeout`](../api/framework.md#withjetstreamreadytimeout). If no server of the cluster stores data, for example because every process is stateless, `Start` fails and says so. It also fails when only one server stores data: use [`MONO_NATS_URL`](#one-main-application) then.
- **Start waits for the routes too.** Until a server is connected to all others, a request can get lost. This takes about a third of a second, and a few seconds while a server named in the routes is down.
- **Every server connects to every other one.** The number of connections grows with the square of the number of servers: in a test, 3 main applications with 16 stateless workers held 684 connections, and with 16 clients 28. We suggest clients above about 20 workers. This is a judgment from these counts, not a measured limit.
- **The first start on an empty cluster is slow.** When a cluster of three starts for the first time and several processes create the same streams at once, most of them can wait 15 to 30 seconds for an answer that NATS never sends, and then go on. Main applications and client workers are affected too, also without a selection. Allow for it in startup probes. Later starts take about a third of a second.
- **A worker that loses its network still gets work for about a minute.** NATS notices a silent connection only after some unanswered pings. Until then it gives a cut-off worker its share of the calls, which time out, and of the plain events, which are lost. Stream messages are kept and delivered again. In a test with three workers a third of the calls failed for 60 seconds. With `cluster { ping_interval: "5s" }` on every server, in the file of [`WithNATSConfigFile`](../api/framework.md#withnatsconfigfile), it was 15 seconds. With client workers it was about 35 seconds.
- **The cluster port must be open between all servers**, workers included, since NATS passes a message on over one route only. Pods that come and go need no configuration: the servers tell each other about new ones.
- **A stateless worker is a full peer.** It needs the credentials of [`WithNATSClusterAuth`](clustering.md#route-authentication) and the certificate of [`WithNATSClusterTLS`](clustering.md#route-tls). Give them only to machines you trust like the main applications.

:::caution
**Do not autoscale full members.** Without `MONO_NATS_STATELESS`, a worker with `WithNATSClustering` and `WithJetStreamStorageDir` joins as a voting member, and still counts after it has stopped. With 3 main applications and 4 such workers, 4 of 7 servers are needed; when the workers stop, 3 are left. Streams whose replicas are on the main applications go on for a while, but no process can start any more, a restarted main application included. Replacing a single such worker a few times has the same effect.

One main application with one such worker is no way around the [single main application](#one-main-application) either. The two run as a cluster of two, but both are needed for a majority: while the worker is down, the main application cannot restart.
:::

:::caution
**Do not use one DNS name as the only route.** With a name that resolves to several servers, such as a bare headless Service (`nats://mono-cluster:6222`), some servers end up without a full connection to each other. A worker then fails to start, or starts and looks healthy while some requests fail: about 5% in our tests. A cluster of main applications has the same problem, also without a selection.

- List every main application by its own name: `nats://mono-0.mono-cluster:6222,nats://mono-1.mono-cluster:6222,...`, with the full names of the [clustering guide](clustering.md#headless-service-and-routes) on Kubernetes.
- If you must use one name, turn off route pooling on every server, with `cluster { pool_size: -1 }` in the file of [`WithNATSConfigFile`](../api/framework.md#withnatsconfigfile). `WithNATSClustering` is merged into that block.
:::

### Client workers

With `MONO_NATS_URL` a process has no NATS server and connects to the one you name:

```bash
MONO_MODULES=image,pdf MONO_NATS_URL=nats://main-host:4222 ./app
```

- **The embedded server of the main application** must listen on the network: `WithNATSHost("0.0.0.0")`. For a cluster, list the client URLs of all main applications.
- **A NATS server you operate:** set `MONO_NATS_URL` for every process, the main application included.

By default the embedded server accepts any client that reaches its port, with access to every service and stream. When you bind it to a network:

- Require client certificates with [`WithNATSClientTLS`](clustering.md#client-tls) and a client CA, and give the workers `MONO_NATS_CA`, `MONO_NATS_CERT` and `MONO_NATS_KEY`.
- Allow only the workers to reach the port, for example with a Kubernetes NetworkPolicy.

### One main application

With a single main application, run the workers as clients. A stateless worker cannot be used: JetStream needs at least two storing servers to form a cluster, so with one of them neither the main application nor the worker starts. Both wait for [`WithJetStreamReadyTimeout`](../api/framework.md#withjetstreamreadytimeout) (2 minutes by default) and fail. The error of the worker names the cause:

```
JetStream is not available: the servers of the cluster that store the data have no leader.
Either there is only one of them, and a single main application cannot form a JetStream cluster: ...
```

The main application reports `JetStream system temporarily unavailable`.

**1. Leave out the cluster options** of the main application, `WithNATSClustering` and `WithJetStreamDefaultReplicas`, and let its server listen on the network. If the same `main.go` also runs as a cluster elsewhere, add them only when there are routes:

```go
opts := []mono.MonoFrameworkOption{
    mono.WithNATSHost("0.0.0.0"), // the workers connect to this server
    mono.WithNATSPort(4222),
    mono.WithJetStreamStorageDir("/data/jetstream"),
    mono.WithDeploymentFromEnv(),
}
if len(routes) > 0 { // several main applications
    opts = append(opts,
        mono.WithNATSServerName(os.Getenv("POD_NAME")),
        mono.WithNATSClustering("shop", "0.0.0.0", 6222, routes),
        mono.WithJetStreamDefaultReplicas(3),
    )
}
app, err := mono.NewMonoApplication(opts...)
```

**2. Start the workers with `MONO_NATS_URL`**, and without `MONO_NATS_STATELESS`:

```bash
# The main application
MONO_MODULES_EXCEPT=image,pdf ./app

# A worker, as many as you need
MONO_MODULES=image,pdf MONO_NATS_URL=nats://main-host:4222 ./app
```

Protect the port as described under [Client workers](#client-workers). While the main application is down, the workers have no NATS; they reconnect when it is back.

A selection together with [`WithNATSDontListen`](../api/framework.md#withnatsdontlisten) is rejected, since no other process could then run the idle modules.

## Deploy on Kubernetes

The main application stays the StatefulSet of the [clustering guide](clustering.md#kubernetes), with one more variable:

```yaml
env:
  - name: MONO_MODULES_EXCEPT
    value: image,pdf
```

The workers are a plain Deployment of the same image. They need no volume and no stable name:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: shop-media
spec:
  selector:
    matchLabels: { app: shop-media }
  template:
    metadata:
      labels: { app: shop-media }
    spec:
      nodeSelector:
        node-type: compute-optimized
      terminationGracePeriodSeconds: 45     # above WithShutdownTimeout
      containers:
        - name: app
          image: registry.example.com/shop:1.8.0   # the same image as the StatefulSet
          env:
            - name: MONO_MODULES
              value: image,pdf
            - name: MONO_NATS_STATELESS
              value: "true"
            - name: POD_NAME               # the NATS server name
              valueFrom: { fieldRef: { fieldPath: metadata.name } }
            - name: NATS_ROUTE_PASSWORD    # as in the StatefulSet
              valueFrom: { secretKeyRef: { name: mono-cluster-routes, key: password } }
          ports:
            - { name: cluster, containerPort: 6222 }
          resources:
            requests: { cpu: "2", memory: 2Gi }
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: shop-media
spec:
  scaleTargetRef: { apiVersion: apps/v1, kind: Deployment, name: shop-media }
  minReplicas: 2
  maxReplicas: 20
  metrics:
    - type: Resource
      resource:
        name: cpu
        target: { type: Utilization, averageUtilization: 70 }
```

Give the workers every other variable and Secret that `main.go` reads for the NATS server, such as the route certificate. If a NetworkPolicy limits port 6222, allow it in both directions between the main applications and the workers, and among the workers.

To run client workers instead, set `MONO_NATS_URL` to the Service of the client port, such as `tls://mono-cluster-client.mono-demo.svc.cluster.local:4222`, in place of `MONO_NATS_STATELESS`, with the client certificate mounted for `MONO_NATS_CA`, `MONO_NATS_CERT` and `MONO_NATS_KEY`.

A new worker shares the work as soon as it has started, and a worker that is scaled down finishes its handlers during `Stop`. Stream messages it had fetched but not started are delivered again to another worker after `AckWait` (30 seconds by default), so a few messages can be late by that time.

### Roll out a split

A module must be active somewhere at every moment, or its requests fail with no responders. Stored messages wait in their stream.

1. **Split:** start the workers first, while the main application still runs every module. Both handle the work together. Then set `MONO_MODULES_EXCEPT` on the main application.
2. **Undo it:** remove `MONO_MODULES_EXCEPT` first, then remove the workers.
3. **New release:** update both deployments to the same image. The rules for a [rolling update](../extra/kubernetes-deployment.md#rolling-update-recommended) apply: while two versions run, each must understand the other's messages. Update the workers first when the release adds an event or a stream consumer service that they handle. The process that runs a consumer adds its subject to the stream, so until a new worker has started, publishing it from an updated main application fails with `no response from stream`.

:::note
**A process of the old version that starts during the release**, such as a worker the autoscaler adds, writes the shared streams without the new subjects. Publishing to them fails until the next process of the new version starts, a main application included. If the old process was the last one to start, restart one process of the new version. A changed stream setting, such as `MaxMsgs`, comes back only when a process that runs a consumer of the stream starts.
:::

## Streams Shared by Several Modules

Always use a selection, and do not leave modules out by registering them in some processes only. The [registrations that share a stream](../api/container.md#sharing-a-stream-between-registrations) are planned from the registrations a process knows. A process that misses one writes the stream without that module's subjects, and its messages are then no longer stored, without an error at the publisher. With a selection every process knows all registrations, so it writes the same subjects and settings whichever one starts last.

## Limits

- **Nothing checks that every module runs somewhere.** Each process knows only its own selection. Keep the two lists the same, and watch for `no responders` errors.
- **A worker with neither NATS setting starts and looks healthy.** It either runs alone and gets no work, or joins the cluster as a voting member. The warning in its start log says which.
- **Tested on one machine.** Scaling, crashes, cold starts and [the rollout](#roll-out-a-split) were tested with processes and containers on one machine, with embedded and external NATS servers, network failures between them, and two versions at once. Separate machines and the manifests above were not.
- **A middleware module that changes stream settings** during registration sees only the active modules' registrations. If a stream is shared by modules of different groups, set its settings in the modules instead.
- **`Health` covers this process only.** Check every deployment.

## Checklist

- [ ] Every module is registered in every process; only the environment differs
- [ ] `MONO_MODULES` of the workers and `MONO_MODULES_EXCEPT` of the main application name the same modules
- [ ] Modules connected by a channel service are in one group
- [ ] Connections and goroutines are started in `Start`
- [ ] Every worker sets `MONO_NATS_STATELESS=true` or `MONO_NATS_URL`; with a single main application, `MONO_NATS_URL`
- [ ] Stateless workers: the routes list every main application by its own name, the cluster port is open between all servers, and the route credentials are set
- [ ] Client workers: the client port requires a client certificate or is reachable by the workers only
- [ ] Every deployment runs the same image

## Related Documentation

- [Framework API](../api/framework.md#withdeploymentfromenv) - `WithDeploymentFromEnv`, `WithModuleSelection`, `WithNATSStateless`
- [Clustering and Kubernetes](clustering.md) - the cluster of the main application
- [Channel Services](../core-concepts/services/channel.md)

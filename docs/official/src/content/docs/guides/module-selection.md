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
- Which of the four setups fits you: embedded or external NATS, one main application or several
- How a worker uses the NATS of the main applications: as a client (recommended), or stateless
- How to check that the setup works, and what the common errors mean
- How to deploy the main application and a scaled group on Kubernetes

**Prerequisites:**
- [Services](../core-concepts/services/index.md) and [Event Consumers](../core-concepts/consumers/index.md)
- [Clustering and Kubernetes](clustering.md): the main application usually runs as a cluster of three

---

## Choose a Setup

**We recommend `MONO_NATS_URL` for the workers, in every setup.** A worker is then a plain client of NATS: it needs one address, works next to one main application or several, and never becomes part of the cluster. The setups differ only in who runs the NATS server:

| NATS server | Main applications | `MONO_NATS_URL` of a worker | The main applications set | Follow |
|---|---|---|---|---|
| Embedded | A cluster of 3 or 5 | The client URLs of all main applications | The routes | [Turn It On](#turn-it-on) |
| Embedded | One | The client URL of the main application | Nothing more | [One main application](#one-main-application) |
| External, one server or a cluster | Any number | The URLs of the NATS servers | The same `MONO_NATS_URL` | [External NATS server](#external-nats-server) |

Two embedded main applications are possible but tolerate no loss: use one, or three. Next to an embedded cluster there is an alternative, [stateless workers](#stateless-workers-alternative), for networks where the workers cannot use the client port. Whichever you choose, [check that it works](#check-that-it-works) before you rely on it.

## Turn It On

Add `WithDeploymentFromEnv` to `main.go`, and keep registering **every** module. This `main.go` serves a cluster of main applications with their workers, and a single process on a laptop:

```go
opts := []mono.MonoFrameworkOption{
    mono.WithJetStreamStorageDir("/data/jetstream"),
    mono.WithDeploymentFromEnv(), // reads the variables below
}
if v := os.Getenv("NATS_ROUTES"); v != "" { // your own variable: the routes to the main applications
    opts = append(opts,
        mono.WithNATSServerName(os.Getenv("POD_NAME")), // unique, and required in a cluster
        mono.WithNATSClustering("shop", "0.0.0.0", 6222, strings.Split(v, ",")),
        mono.WithNATSClusterAuth("route", os.Getenv("NATS_ROUTE_PASSWORD")),
        mono.WithNATSHost("0.0.0.0"), // the workers connect to the client port, 4222
    )
}
if os.Getenv("NATS_REPLICAS") == "3" { // your own variable: set it in the workers too
    opts = append(opts, mono.WithJetStreamDefaultReplicas(3))
}
app, err := mono.NewMonoApplication(opts...)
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
# The main applications, three of them (main-0, main-1, main-2): everything but the two modules.
# The password comes from a secret
NATS_ROUTES=nats://main-0:6222,nats://main-1:6222,nats://main-2:6222 NATS_ROUTE_PASSWORD=... \
NATS_REPLICAS=3 POD_NAME=main-0 MONO_MODULES_EXCEPT=image,pdf ./app

# A worker, as many as you need: only the two modules
MONO_NATS_URL=nats://main-0:4222,nats://main-1:4222,nats://main-2:4222 \
NATS_REPLICAS=3 MONO_MODULES=image,pdf ./app
```

Start the three main applications together, since one alone waits for a second one, and then the workers. A worker needs no other `main.go`: with `MONO_NATS_URL` it starts no NATS server, ignores the options of the embedded one, and stores nothing. Name all main applications in the URL, so that a worker can start while one of them is down.

:::caution
**Give the workers the same number of replicas.** A stream is created by a process that runs one of its consumers, so the streams of `image` and `pdf` are created by the workers. A worker without `WithJetStreamDefaultReplicas(3)` creates them with one copy, on one main application. When that one stops, the stream and its cron jobs stop too, although the cluster still works.
:::

:::caution
**Protect the client port.** The commands above are for a trusted network. By default any client that reaches port 4222 can use every service and stream: see [Client workers](#client-workers).
:::

Without any of the variables the application runs all its modules, as it does without the option. On a laptop nothing changes.

## Settings

| Variable | Meaning |
|----------|---------|
| `MONO_MODULES` | The modules to run, separated by commas. All others are idle |
| `MONO_MODULES_EXCEPT` | The modules **not** to run. All others are active |
| `MONO_NATS_STATELESS` | `true`: the embedded NATS server joins the cluster of `WithNATSClustering` without storage and without a vote |
| `MONO_NATS_URL` | Connect to this NATS server instead of starting an embedded one. Several URLs are separated by commas |
| `MONO_NATS_CREDS` | Path of a NATS `.creds` file |
| `MONO_NATS_USER`, `MONO_NATS_PASSWORD` | User and password of the NATS server |
| `MONO_NATS_CA` | Path of the CA file that the server certificate must chain to; enables TLS |
| `MONO_NATS_CERT`, `MONO_NATS_KEY` | Paths of a client certificate and its key; enables TLS |

- Set `MONO_MODULES` or `MONO_MODULES_EXCEPT`, not both.
- Names are the modules' `Name()`. A name that is not registered fails the start, so a typing error never leaves a module running nowhere unnoticed.
- `MONO_NATS_STATELESS` works as [`WithNATSStateless`](../api/framework.md#withnatsstateless). `WithJetStreamStorageDir` is ignored, and nothing is written to disk.
- `MONO_NATS_URL` makes the process a client, as [`WithNATSExternalServer`](../api/framework.md#withnatsexternalserver) does. The options of the embedded server, such as `WithNATSPort`, `WithNATSClustering` and `WithJetStreamStorageDir`, are then ignored, so `main.go` needs no `if`. The credentials and TLS variables without it are an error, and so is `MONO_NATS_STATELESS=true` together with it.
- **`WithJetStreamDefaultReplicas` still applies** with `MONO_NATS_URL`. Set the same value in every process, workers included. Leave it out when the server is a single one: it rejects a stream with more than one replica.
- To refuse a server without TLS, write the URL as `tls://...`. A CA or client certificate requires TLS too.
- A process with `MONO_MODULES` and neither NATS setting logs a warning that says what it does instead. For a main application that lists its modules this is fine.
- A selection together with [`WithNATSDontListen`](../api/framework.md#withnatsdontlisten) is rejected, since no other process could then run the idle modules.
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

| | Client worker (recommended) | Stateless worker |
|---|---|---|
| Setting | `MONO_NATS_URL=...` | `MONO_NATS_STATELESS=true` |
| NATS server in the process | None | Embedded, joins the cluster |
| Stores data, votes | No | No |
| **Setup** | | |
| Works with | One main application, a cluster of them, or an external NATS server | A cluster of main applications only |
| Port it needs | The client port (4222) of the main applications | The cluster port (6222), open between **all** processes, workers included |
| Secrets it holds | A client certificate or a NATS user | The route password and certificate: it is trusted like a main application |
| Name | None | A unique one |
| **Messages** | | |
| Calls between modules of the same worker | Go to a main application's server and back | Stay in the process |
| Messages between two workers | Pass through the main applications | Go directly |
| Streams, cron jobs, KV and object storage | On the main applications | The same |
| **Scale and failures** | | |
| Connections with 3 main applications and 16 workers | 28 in total | 684 in total, growing with the square of the number of processes |
| The network of a worker fails | A third of the calls fail for about 35 seconds | The same for about 60 seconds, or 15 with a shorter [ping interval](#stateless-workers-alternative) |
| A main application stops | Reconnects to another one; plain events in that gap can be lost | Connected to the others already |

The connection counts and times are from tests on one machine; the times with three workers, one of them cut off. How the messages travel follows from the design of NATS, and we did not measure the difference in speed. With both, requests that the stopped main application was handling fail.

**What you trade:**

- **A client worker** is simpler, works in every setup and scales further. In return, you open the client port and have to protect it, and every message takes a hop through a main application.
- **A stateless worker** keeps the client port closed and has the shortest way to every other process. In return, it needs the secrets of the cluster and a full mesh of connections, and a network failure is noticed later.

**Which one to choose:** use a client worker, unless the workers cannot use the client port, or their modules call each other so often that the extra hop matters. If the workers mostly get their work from the main applications, a request crosses the network in both setups, and the stateless worker gains little. You can switch later: only the environment of the workers changes, not the code or the stored data.

### Client workers

With `MONO_NATS_URL` a process has no NATS server and connects to the one you name:

```bash
MONO_MODULES=image,pdf MONO_NATS_URL=nats://main-0:4222,nats://main-1:4222,nats://main-2:4222 ./app
```

It can come and go freely: it stores nothing, has no vote, and needs no name.

- **The embedded server of the main application** must listen on the network: `WithNATSHost("0.0.0.0")`. For a cluster, list the client URLs of all main applications, or use one name that reaches them all, such as a Kubernetes Service.
- **A NATS server you operate:** set `MONO_NATS_URL` for every process, the main application included. See [External NATS server](#external-nats-server).

By default the embedded server accepts any client that reaches its port, with access to every service and stream. When you bind it to a network:

- Require client certificates with [`WithNATSClientTLS`](clustering.md#client-tls) and a client CA, and give the workers `tls://` URLs, `MONO_NATS_CA`, `MONO_NATS_CERT` and `MONO_NATS_KEY`. The host in the URL must be a name in the server certificate.
- Allow only the workers to reach the port, for example with a Kubernetes NetworkPolicy.

### One main application

With a single main application the workers must be clients. A stateless worker cannot be used: JetStream needs at least two storing servers to form a cluster, so with one of them neither the main application nor the worker starts. Both wait for [`WithJetStreamReadyTimeout`](../api/framework.md#withjetstreamreadytimeout) (2 minutes by default) and fail. The error of the worker names the cause:

```
JetStream is not available: the servers of the cluster that store the data have no leader.
Either there is only one of them, and a single main application cannot form a JetStream cluster: ...
```

The main application reports `JetStream system temporarily unavailable`.

**1. Leave out the cluster options** of the main application, `WithNATSClustering` and `WithJetStreamDefaultReplicas`, and let its server listen on the network. In the `main.go` of [Turn It On](#turn-it-on) that means: do not set `NATS_ROUTES` and `NATS_REPLICAS`, and add the host:

```go
opts := []mono.MonoFrameworkOption{
    mono.WithNATSHost("0.0.0.0"), // the workers connect to this server
    mono.WithNATSPort(4222),
    mono.WithJetStreamStorageDir("/data/jetstream"),
    mono.WithDeploymentFromEnv(),
}
```

**2. Start the workers with `MONO_NATS_URL`**, and without `MONO_NATS_STATELESS`:

```bash
# The main application
MONO_MODULES_EXCEPT=image,pdf ./app

# A worker, as many as you need
MONO_MODULES=image,pdf MONO_NATS_URL=nats://main-host:4222 ./app
```

Protect the port as described under [Client workers](#client-workers). While the main application is down, the workers have no NATS; they reconnect when it is back.

### External NATS server

When you run NATS yourself, every process is a client of it. The main applications and the workers set the same `MONO_NATS_URL`; only the modules differ. No process has a NATS server or stores data, so the main applications need no volume, no stable name and no cluster options, and you can scale both groups freely.

**1. Prepare the NATS server:**

- **Version 2.14 or later** if you use [cron services](../core-concepts/services/cron.md), and 2.12 or later for [delayed messages](../api/container.md#delayed-messages). With an older server, `Start` fails. We recommend the version that mono embeds, 2.15.
- **JetStream enabled**, with a directory on a persistent disk, if you use streams, cron services, or the `kv-jetstream` or `fs-jetstream` plugin.
- **Authentication and TLS**, since any client that reaches an open server can use every service and stream.

A configuration for a single server:

```text
# nats-server -c nats.conf
port: 4222
jetstream { store_dir: "/data" }
authorization { user: "shop", password: $NATS_PASSWORD }
tls { cert_file: "/etc/nats/tls.crt", key_file: "/etc/nats/tls.key" }
```

For a cluster of three, each server also needs a `server_name` of its own and a `cluster` block: see the [NATS documentation](https://docs.nats.io/running-a-nats-service/configuration/clustering/jetstream_clustering).

**2. Write `main.go`.** The options of the embedded server are not needed. If they are there for another setup, they are ignored:

```go
app, err := mono.NewMonoApplication(
    // mono.WithJetStreamDefaultReplicas(3), // only with a NATS cluster of 3 or more servers
    mono.WithDeploymentFromEnv(),
)
```

Then register every module, as in [Turn It On](#turn-it-on).

**3. Start the processes.** Only the first variable differs:

```bash
# In every process. The password comes from a secret
export MONO_NATS_URL=tls://nats.example.com:4222   # a cluster: tls://nats-0...:4222,tls://nats-1...:4222,...
export MONO_NATS_USER=shop MONO_NATS_PASSWORD=...
export MONO_NATS_CA=/etc/nats/ca.crt               # when the server certificate is from a private CA

# A main application, as many as you need
MONO_MODULES_EXCEPT=image,pdf ./app

# A worker, as many as you need
MONO_MODULES=image,pdf ./app
```

- **The host in the URL** must be a name in the server certificate.
- **Set `MONO_NATS_URL` on the main applications too.** One without it starts a server of its own and looks healthy, but no worker hears it.
- **A user with limited permissions** must reach the subjects of the services and events, `_INBOX.>` and the JetStream API. See the notes of [`WithNATSExternalServer`](../api/framework.md#withnatsexternalserver).
- **At start** a process waits 10 seconds for a server ([`WithStartupReadyTimeout`](../api/framework.md#withstartupreadytimeout)) and then fails. Later it reconnects without limit.

### Stateless workers (alternative)

Next to a cluster of main applications, a worker can also run an embedded NATS server that joins the cluster without storage and without a vote. We recommend [client workers](#client-workers); the [comparison](#one-nats-for-all-processes) says when this one fits better. Give each worker what the main applications have, and its own name:

```bash
NATS_ROUTES=nats://main-0:6222,nats://main-1:6222,nats://main-2:6222 NATS_ROUTE_PASSWORD=... \
NATS_REPLICAS=3 POD_NAME=worker-0 MONO_MODULES=image,pdf MONO_NATS_STATELESS=true ./app
```

Think of the cluster as a committee that keeps an archive. The main applications are members: they vote, and they hold the files. A stateless worker is staff in the same building. It talks to everyone directly, but has no vote and no files, so it can come and go.

- **Scaling is safe.** JetStream needs a majority of its voting servers, and stateless ones do not count.
- **Start waits for the cluster**, at most [`WithJetStreamReadyTimeout`](../api/framework.md#withjetstreamreadytimeout). If no server of the cluster stores data, for example because every process is stateless, `Start` fails and says so. It also fails when only one server stores data: use [`MONO_NATS_URL`](#one-main-application) then.
- **Start waits for the routes too.** Until a server is connected to all others, a request can get lost. This takes about a third of a second, and a few seconds while a server named in the routes is down.
- **Every server connects to every other one.** The number of connections grows with the square of the number of servers: in a test, 3 main applications with 16 stateless workers held 684 connections, and with 16 clients 28.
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

## Check That It Works

A process with a wrong NATS setting can start and look healthy, so check each group once:

1. **The start log** of every process names its modules. The lists of the main application and the workers must complement each other:

   ```text
   level=INFO msg="Module selection" active=users,orders idle=image,pdf
   ```

   A client also logs `NATS client connected to external server` with its `url`. It must be the same NATS in every process. A worker must **not** log `This process runs only the listed modules, and its NATS server is set up like a main application's`.
2. **[`Health`](../api/framework.md#health)** of every process is `Healthy`, has `Idle` on the modules of the other group, and has `JetStream.Available`, if you use JetStream.
3. **A call across the groups:** use a function of a main application that calls a request-reply service of an idle module, such as `image.resize`. An answer proves that both are on the same NATS. `no responders` means that no worker is reachable.
4. **A stored message,** if you use streams: publish one with `EventStreamPublish` or to a stream consumer service, and see a worker handle it.

If a step fails, see [Troubleshooting](#troubleshooting).

## Deploy on Kubernetes

### Embedded cluster with client workers

The main application stays the StatefulSet of the [clustering guide](clustering.md#kubernetes), with one more variable, and `WithJetStreamDefaultReplicas(3)` in `main.go` for every process (or `NATS_REPLICAS`, as in [Turn It On](#turn-it-on)). Its client port must be open to the workers, with TLS and client certificates, through a Service: follow [Client TLS](clustering.md#client-tls).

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
            - name: NATS_REPLICAS          # as in the StatefulSet, read by main.go
              value: "3"
            - name: MONO_NATS_URL          # the Service of the client port, a name in its certificate
              value: tls://mono-cluster-client.mono-demo.svc.cluster.local:4222
            - name: MONO_NATS_CA
              value: /etc/nats-client-tls/ca.crt
            - name: MONO_NATS_CERT
              value: /etc/nats-client-tls/tls.crt
            - name: MONO_NATS_KEY
              value: /etc/nats-client-tls/tls.key
          volumeMounts:
            - { name: nats-client-tls, mountPath: /etc/nats-client-tls, readOnly: true }
          resources:
            requests: { cpu: "2", memory: 2Gi }
      volumes:
        - name: nats-client-tls            # a certificate from the client CA
          secret: { secretName: shop-media-client-tls }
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

If a NetworkPolicy limits port 4222, allow it from the worker pods to the main applications. Ports between the workers are not needed.

### External NATS

With an [external NATS server](#external-nats-server) both groups are plain Deployments like the one above. Both have this block, and only the first variable differs:

```yaml
env:
  - name: MONO_MODULES_EXCEPT      # the workers: MONO_MODULES
    value: image,pdf
  - name: MONO_NATS_URL
    value: tls://nats-0.nats-headless.nats.svc.cluster.local:4222,tls://nats-1.nats-headless.nats.svc.cluster.local:4222,tls://nats-2.nats-headless.nats.svc.cluster.local:4222
  - name: MONO_NATS_USER
    value: shop
  - name: MONO_NATS_PASSWORD
    valueFrom: { secretKeyRef: { name: shop-nats, key: password } }
  - name: MONO_NATS_CA             # mounted from a Secret or ConfigMap
    value: /etc/nats/ca.crt
```

### Embedded cluster with stateless workers

For [stateless workers](#stateless-workers-alternative), replace `MONO_NATS_URL`, the certificate variables and the volume of the Deployment with what the StatefulSet has for its cluster:

```yaml
env:
  - name: MONO_NATS_STATELESS
    value: "true"
  - name: POD_NAME               # the NATS server name
    valueFrom: { fieldRef: { fieldPath: metadata.name } }
  - name: NATS_ROUTES            # as in the StatefulSet: its pods, each by its own name
    value: "nats://mono-cluster-0.mono-cluster-nats.mono-demo.svc.cluster.local:6222,\
      nats://mono-cluster-1.mono-cluster-nats.mono-demo.svc.cluster.local:6222,\
      nats://mono-cluster-2.mono-cluster-nats.mono-demo.svc.cluster.local:6222"
  - name: NATS_ROUTE_PASSWORD    # as in the StatefulSet
    valueFrom: { secretKeyRef: { name: mono-cluster-routes, key: password } }
```

Add every other variable and Secret that `main.go` reads for the NATS server, such as the route certificate. If a NetworkPolicy limits port 6222, allow it in both directions between the main applications and the workers, and among the workers.

### Scaling

A new worker shares the work as soon as it has started, and a worker that is scaled down finishes its handlers during `Stop`. Stream messages it had fetched but not started are delivered again to another worker after `AckWait` (30 seconds by default), so a few messages can be late by that time.

### Roll out a split

A module must be active somewhere at every moment, or its requests fail with no responders. Stored messages wait in their stream.

- **First installation:** a stream is created by the first process that runs one of its consumers. With an external NATS server start the workers first. With an embedded one the workers need the main applications, so start them directly after, before anything is published. Until then nothing is stored (see the note below).

1. **Split:** start the workers first, while the main application still runs every module. Both handle the work together. Then set `MONO_MODULES_EXCEPT` on the main application.
2. **Undo it:** remove `MONO_MODULES_EXCEPT` first, then remove the workers.
3. **New release:** update both deployments to the same image. The rules for a [rolling update](../extra/kubernetes-deployment.md#rolling-update-recommended) apply: while two versions run, each must understand the other's messages. Update the workers first when the release adds an event or a stream consumer service that they handle. The process that runs a consumer adds its subject to the stream, so until a new worker has started, what an updated main application publishes is not stored.

:::caution
**Only some publishes report that nothing was stored.** `EventStreamPublish` and a publish to a stream consumer service fail with `no response from stream`. An event's `Publish` returns no error, since it does not wait for a stream, and the event is lost. Use `EventStreamPublish` for events that must be stored.
:::

:::note
**A process of the old version that starts during the release**, such as a worker the autoscaler adds, writes the shared streams without the new subjects. Messages to them are not stored until the next process of the new version starts, a main application included. If the old process was the last one to start, restart one process of the new version. A changed stream setting, such as `MaxMsgs`, comes back only when a process that runs a consumer of the stream starts.
:::

## Streams Shared by Several Modules

Always use a selection, and do not leave modules out by registering them in some processes only. The [registrations that share a stream](../api/container.md#sharing-a-stream-between-registrations) are planned from the registrations a process knows. A process that misses one writes the stream without that module's subjects, and its messages are then no longer stored, without an error at the publisher. With a selection every process knows all registrations, so it writes the same subjects and settings whichever one starts last.

## Troubleshooting

| What you see | Cause | What to do |
|---|---|---|
| `the module selection names modules that are not registered` | A typing error, or the module is registered in some processes only | Use the module's `Name()`, and register every module in every process |
| `Only and Except cannot be combined` | `MONO_MODULES` and `MONO_MODULES_EXCEPT` are both set | Keep one of them |
| `modules connected by a channel service must run in the same process` | The selection splits them | [Select them together](#channel-services-stay-together) |
| `server name cannot be empty` | The variable for `WithNATSServerName` is not set | Set it, to another name in each process |
| `a stateless server (MONO_NATS_STATELESS) ... needs WithNATSClustering` | The worker has no routes | Use `MONO_NATS_URL`, or give it the routes |
| `it cannot be combined with MONO_NATS_URL` | `MONO_NATS_STATELESS=true` on a client | Remove `MONO_NATS_STATELESS` |
| `it needs MONO_NATS_URL, which is not set` | Credentials or TLS files without a URL | Set `MONO_NATS_URL` |
| `the servers of the cluster that store the data have no leader` | A stateless worker next to one main application, or most main applications are down | [One main application](#one-main-application), or start the others |
| `no server of the cluster answers for it` | The routes are wrong or blocked, or every process is stateless | Check the routes, the route password and certificate, and port 6222 |
| `no server reachable within 10s` | The URL is wrong, or the port is blocked or bound to localhost | Check the URL; with an embedded server set `WithNATSHost("0.0.0.0")` |
| `Authorization Violation` | Wrong or missing credentials | Set `MONO_NATS_USER` and `MONO_NATS_PASSWORD`, or `MONO_NATS_CREDS` |
| `replicas > 1 not supported in non-clustered mode` | `WithJetStreamDefaultReplicas` with a single NATS server | Leave the option out |
| `requires JetStream` with an external server | JetStream is off on that server | Enable it there: `jetstream { store_dir: ... }`. The options named in the message are for the embedded server |
| Warning `This process runs only the listed modules, and its NATS server is set up like a main application's` | A worker without a NATS setting | Set `MONO_NATS_URL` |
| `no responders available for request` | No process runs the module, or it is on another NATS | Compare `Module selection` and `url` in the start logs |
| `no response from stream`, or an event that no one handles | No process that runs the consumer has started yet, or an old version removed the subject | Start a worker of this version: see [Roll out a split](#roll-out-a-split) |
| Warning `A stream does not store all subjects of this version yet` | The main application was updated before the workers | Update the workers |
| Warning `Restored subjects of a stream that a process of another version had removed` | An old process started during the release | Nothing, it is repaired. Events before it were not stored |
| A stream or cron job of a worker's module stops when one main application stops | The worker created the stream with one replica | Set `WithJetStreamDefaultReplicas(3)` in the workers too, and start them again |
| Some requests fail while every process is healthy; warning `The name of a cluster route resolves to several addresses` | One DNS name as the only route, or port 6222 is blocked between some servers | List every main application by name: see [Stateless workers](#stateless-workers-alternative) |
| `the NATS server does not support message schedules`, or `message schedules pattern is invalid` | The external NATS server is too old for cron services or delayed messages | Upgrade it to 2.14 or later |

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
- [ ] Every worker sets `MONO_NATS_URL` (recommended), or `MONO_NATS_STATELESS=true` next to a cluster
- [ ] Stateless workers: the routes list every main application by its own name, the cluster port is open between all servers, and the route credentials are set
- [ ] External NATS: `MONO_NATS_URL` is set in every process, JetStream is enabled, the server is 2.14 or later for cron services, and `WithJetStreamDefaultReplicas` fits the number of servers
- [ ] With a cluster: `WithJetStreamDefaultReplicas(3)` applies in every process, workers included
- [ ] Client workers: the URL names every main application or a Service, and the client port requires a client certificate or is reachable by the workers only
- [ ] Every deployment runs the same image, and a release updates the workers first
- [ ] Every step of [Check that it works](#check-that-it-works) passes

## Related Documentation

- [Framework API](../api/framework.md#withdeploymentfromenv) - `WithDeploymentFromEnv`, `WithModuleSelection`, `WithNATSStateless`
- [Clustering and Kubernetes](clustering.md) - the cluster of the main application
- [Channel Services](../core-concepts/services/channel.md)

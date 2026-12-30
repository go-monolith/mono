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
- How to deploy the main application and a scaled group on Kubernetes

**Prerequisites:**
- [Services](../core-concepts/services/index.md) and [Event Consumers](../core-concepts/consumers/index.md)
- [Clustering and Kubernetes](clustering.md), when the main application runs as a cluster

---

## Turn It On

Add one option to `main.go`, and keep registering **every** module:

```go
app, err := mono.NewMonoApplication(
    mono.WithNATSHost("0.0.0.0"),                 // other processes connect to this server
    mono.WithNATSPort(4222),
    mono.WithJetStreamStorageDir("/data/jetstream"),
    mono.WithDeploymentFromEnv(),                 // reads the variables below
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

Then start the same binary twice, with different settings:

```bash
# The main application: everything but the two modules
MONO_MODULES_EXCEPT=image,pdf ./app

# A worker: only the two modules, on the NATS server of the main application
MONO_MODULES=image,pdf MONO_NATS_URL=nats://main-host:4222 ./app
```

Without any of the variables the application runs all its modules, as it does without the option. On a laptop nothing changes.

:::caution
A NATS server that other machines can reach must be protected. See [Protect the client port](#protect-the-client-port).
:::

## Settings

| Variable | Meaning |
|----------|---------|
| `MONO_MODULES` | The modules to run, separated by commas. All others are idle |
| `MONO_MODULES_EXCEPT` | The modules **not** to run. All others are active |
| `MONO_NATS_URL` | Connect to this NATS server instead of starting an embedded one. Several URLs are separated by commas |
| `MONO_NATS_CREDS` | Path of a NATS `.creds` file |
| `MONO_NATS_USER`, `MONO_NATS_PASSWORD` | User and password of the NATS server |
| `MONO_NATS_CA` | Path of the CA that the server certificate must chain to; enables TLS |
| `MONO_NATS_CERT`, `MONO_NATS_KEY` | Paths of a client certificate and its key; enables TLS |

- Set `MONO_MODULES` or `MONO_MODULES_EXCEPT`, not both.
- Names are the modules' `Name()`. A name that is not registered fails the start, so a typing error never leaves a module running nowhere unnoticed.
- `MONO_NATS_URL` makes the process a client, as [`WithNATSExternalServer`](../api/framework.md#withnatsexternalserver) does. The options of the embedded server, such as `WithNATSPort`, `WithNATSClustering` and `WithJetStreamStorageDir`, are then ignored, so `main.go` needs no `if`. The credentials and TLS variables without it are an error.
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

All processes of the application must use the same NATS:

- **The embedded server of the main application** (the setup above). The main application keeps its embedded NATS servers, one or a cluster, and the workers connect to them as clients. A worker stores nothing on its disk and is not part of the JetStream quorum, so it can come and go with the load.
- **A NATS server you operate.** Set `MONO_NATS_URL` for every process, the main application included.

Do not give workers an embedded server that joins the cluster: every scaling step would then change the members of the JetStream cluster.

### Protect the client port

By default the embedded server accepts any client that reaches its port, with access to every service and stream. When you bind it to a network with `WithNATSHost("0.0.0.0")`:

- Require client certificates with [`WithNATSClientTLS`](clustering.md#client-tls) and a client CA, and give the workers `MONO_NATS_CA`, `MONO_NATS_CERT` and `MONO_NATS_KEY`.
- Allow only the workers to reach the port, for example with a Kubernetes NetworkPolicy.

A selection together with [`WithNATSDontListen`](../api/framework.md#withnatsdontlisten) is rejected, since no other process could then run the idle modules.

## Deploy on Kubernetes

The main application stays the StatefulSet of the [clustering guide](clustering.md#kubernetes), with one more variable:

```yaml
env:
  - name: MONO_MODULES_EXCEPT
    value: image,pdf
```

The workers are a plain Deployment of the same image. They need no volume, no stable name and no route port:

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
            - name: MONO_NATS_URL
              value: tls://mono-cluster-client.mono-demo.svc.cluster.local:4222
            - name: MONO_NATS_CA
              value: /etc/nats-client-tls/ca.crt
            - name: MONO_NATS_CERT
              value: /etc/nats-client-tls/tls.crt
            - name: MONO_NATS_KEY
              value: /etc/nats-client-tls/tls.key
          resources:
            requests: { cpu: "2", memory: 2Gi }
          volumeMounts:
            - { name: client-tls, mountPath: /etc/nats-client-tls, readOnly: true }
      volumes:
        - name: client-tls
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

A new worker shares the work as soon as it has started, and a worker that is scaled down finishes its handlers during `Stop`. Stream messages it had fetched but not started are delivered again to another worker after `AckWait` (30 seconds by default), so a few messages can be late by that time.

### Roll out a split

A module must be active somewhere at every moment, or its requests fail with no responders. Stored messages wait in their stream.

1. **Split:** start the workers first, while the main application still runs every module. Both handle the work together. Then set `MONO_MODULES_EXCEPT` on the main application.
2. **Undo it:** remove `MONO_MODULES_EXCEPT` first, then remove the workers.
3. **New release:** update both deployments to the same image. The rules for a [rolling update](../extra/kubernetes-deployment.md#rolling-update-recommended) apply: while two versions run, each must understand the other's messages.

## Streams Shared by Several Modules

Always use a selection, and do not leave modules out by registering them in some processes only. The [registrations that share a stream](../api/container.md#sharing-a-stream-between-registrations) are planned from the registrations a process knows. A process that misses one writes the stream without that module's subjects, and its messages are then no longer stored, without an error at the publisher. With a selection every process knows all registrations, so it writes the same subjects and settings whichever one starts last.

## Limits

- **Nothing checks that every module runs somewhere.** Each process knows only its own selection. Keep the two lists the same, and watch for `no responders` errors.
- **A worker without `MONO_NATS_URL` looks healthy but gets no work.** It starts an embedded NATS server of its own. The start log shows which server it uses.
- **A middleware module that changes stream settings** during registration sees only the active modules' registrations. If a stream is shared by modules of different groups, set its settings in the modules instead.
- **`Health` covers this process only.** Check every deployment.

## Checklist

- [ ] Every module is registered in every process; only the environment differs
- [ ] `MONO_MODULES` of the workers and `MONO_MODULES_EXCEPT` of the main application name the same modules
- [ ] Modules connected by a channel service are in one group
- [ ] Connections and goroutines are started in `Start`
- [ ] The client port requires a client certificate or is reachable by the workers only
- [ ] Every deployment runs the same image

## Related Documentation

- [Framework API](../api/framework.md#withdeploymentfromenv) - `WithDeploymentFromEnv`, `WithModuleSelection`
- [Clustering and Kubernetes](clustering.md) - the cluster of the main application
- [Channel Services](../core-concepts/services/channel.md)

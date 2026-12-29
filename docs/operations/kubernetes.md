# Kubernetes operations runbook

RustQueue v7 is share-nothing. Every Broker ordinal has one retained RWO PVC
and that PVC is the only copy of its messages. These controls make operations
predictable; they do not turn a Broker into a replicated shard.

## Installation preflight

- Use Kubernetes 1.28 or newer.
- Label only SSD-capable nodes with `rustqueue.io/eligible=true`.
- Treat that label as persistent membership intent. Cordon and Node NotReady
  leave the Broker target unchanged. Remove the label only for an intentional,
  drain-aware scale-down.
- Set `queue.brokerScheduling.topologyKey` to a nonempty label present on
  every eligible node. The default is `kubernetes.io/hostname`. Required
  anti-affinity allows one Broker per distinct value. For six eligible nodes
  spread across three zones, a zone key gives three placement domains.
  Growth follows this count, subject to `minBrokers` and `maxBrokers`. A
  transient loss of domain labels alone preserves existing ordinals. If
  domains fall below the target the Operator reports `InsufficientNodes`.
  Restore labels or intentionally reduce the target via `maxBrokers`.
  Kodo keeps its three-Broker requirement.
- Use an RWO StorageClass with `allowVolumeExpansion: true` and working
  `fsGroup` ownership.
- Keep at least two eligible nodes if image rolling is required. A one-Broker
  deployment intentionally refuses replacement.
- Supply client certificates through `queue.clientTlsSecretName`. The Operator
  does not issue certificates. The Kodo Gateway cannot negotiate TLS or send
  NSQ AUTH to the Broker. Helm and the Operator reject Kodo with
  `queue.clientTls.required=true` or nonempty `queue.authHttpAddresses`.
  Optional Broker TLS remains available to ordinary clients.

The chart starts two Operator replicas. They coordinate through the
`rustqueue-operator-leader` Lease. Both remain ready, but only the Lease holder
reconciles RustQueue resources. The Broker and discovery PDBs are owned by the
RustQueue resource; the Operator PDB is owned by Helm.

The Proxy DaemonSet keeps the existing Ready Pod until its replacement is
Ready, using `maxUnavailable: 0` and `maxSurge: 1`. Reserve capacity for one
additional Proxy Pod during an update. This also preserves a publish endpoint
when `proxyNodeSelector` selects only one node.

Kubernetes can signal a terminating Pod before all clients see the routing
change. Broker and Proxy containers run `/bin/sleep 5` in `preStop` within the
45-second termination grace period. During this window an outgoing Proxy
can still serve traffic, and a Broker drained by the Operator can respond
to stale HTTP publishes with `503 E_DRAINING`. Custom runtime images should
include `/bin/sleep`. The hook takes effect on newly created Pods. Forced
termination and slow route propagation can still interrupt connections.

## Broker and Discovery tuning

Apply the updated CRDs before setting new fields on an existing installation.
Helm leaves installed CRDs in place. Use `kubectl apply -f deploy/helm/rustqueue/crds`
and wait for `rustqueues.rustqueue.io` to become Established. Upgrade the
runtime images before relying on new environment settings. Older images can
ignore variables they do not recognize.

The Operator sets the ordinary HTTP Proxy body limit to the larger of 64 MiB
and `queue.maxMessageBytes`. The Kodo profile uses a 128 MiB batch limit.
The ordinary TCP Proxy passes the connection through to the Broker, which
enforces individual message sizes for both ordinary TCP and HTTP publishes.
For a standalone Proxy, `RUSTQUEUE_PROXY_MAX_BODY_BYTES` controls the HTTP
request limit. `RUSTQUEUE_PROXY_MAX_MESSAGE_BYTES` and
`RUSTQUEUE_PROXY_TCP_COMMAND_TIMEOUT_MS` apply to the Kodo TCP Gateway.

Helm forwards only explicit `queue.brokerTuning` overrides and
`queue.deadLetterNaming` to Broker Pods. A change enters the normal
drain-aware Broker rollout. Omitted fields retain the image defaults.
`deadLetterNaming` accepts `auto` (the current default) or `legacy`.
Automatic naming preserves existing dead-letter queues and disambiguates
new names when necessary.

| `queue.brokerTuning` keys | Inclusive range |
| --- | --- |
| `maxChannelsPerTopic`, `publishGroupMaxRequests`, `channelGroupMaxRequests`, `gcTopicsPerTick`, `ttlTopicsPerTick` | 1–65,536 |
| `publishGroupMaxBytes` | 1–134,217,728 bytes |
| `publishGroupDelayMicros`, `channelGroupDelayMicros` | 0–1,000,000 μs |
| `payloadReadWorkers` | 0–256 (0 selects automatically) |
| `maxFetchMessages` | 1–65,535 |
| `messageRetentionSeconds` | Nonnegative whole seconds, 0 disables the delivery age check |
| `fetchWaitMs`, `diskPollIntervalMs`, `gcIntervalMs`, `ttlScanIntervalMs` | 1–3,600,000 ms |

The age check moves old reliable messages to a DLQ when a consumer fetches
them. It does not trim a backlog without consumers. For expiration independent
of consumption, use the per-Topic `TTL_DISCARD` policy. Before raising
`maxChannelsPerTopic` above 1,024, finish the Broker upgrade. Older versions
cannot reopen a Topic with more than 1,024 persisted Channels.

For example, this values file changes the publish batching delay and allows
a slower registry refresh cycle.

```yaml
queue:
  brokerTuning:
    publishGroupDelayMicros: 500
  discovery:
    pollIntervalMs: 3000
    staleAfterMs: 9000
    registryTimeoutMs: 1000
```

Discovery advertises the generated `<queue.name>-discovery` Service and
the listening HTTP port in `/info`. Standalone deployments can configure
`RUSTQUEUE_DISCOVERY_BROADCAST_ADDRESS` or `--broadcast-address`. The
default name is `rustqueue-discovery`.

Discovery tuning updates the Discovery Deployment independently of the
Broker revision. All values must be positive. Allow enough freshness time
to complete a normal cycle, including registry requests in multiple waves.
The stale window must exceed the poll interval, and the registry connection
timeout must be no longer than the total timeout of each registry request.

| `queue.discovery` key | Default | Discovery process environment variable |
| --- | ---: | --- |
| `pollIntervalMs` | 2000 | `RUSTQUEUE_DISCOVERY_POLL_INTERVAL_MS` |
| `staleAfterMs` | 5000 | `RUSTQUEUE_DISCOVERY_STALE_AFTER_MS` |
| `endpointSliceTimeoutMs` | 1500 | `RUSTQUEUE_ENDPOINT_SLICE_TIMEOUT_MS` |
| `registryConnectTimeoutMs` | 300 | `RUSTQUEUE_DISCOVERY_REGISTRY_CONNECT_TIMEOUT_MS` |
| `registryTimeoutMs` | 750 | `RUSTQUEUE_DISCOVERY_REGISTRY_TIMEOUT_MS` |
| `maxParallelPolls` | 128 | `RUSTQUEUE_DISCOVERY_MAX_PARALLEL_POLLS` |

## Reading cluster state

```sh
rustqueuectl --namespace rustqueue --name rustqueue status
rustqueuectl --namespace rustqueue --name rustqueue brokers
rustqueuectl --namespace rustqueue --name rustqueue doctor
```

For incident response, PVC loss, storage isolation, and `v0.11.x -> v0.12.0`
upgrade procedures, see the [Disaster recovery runbook](disaster-recovery.md).
For Prometheus/Grafana dashboards, import
[`deploy/monitoring/grafana-dashboard.json`](../../deploy/monitoring/grafana-dashboard.json).

Important status fields:

- `conditions`: readiness and the reason for any storage, Pod, upgrade or
  maintenance block;
- `currentOperation`: stable ID, target, revision, current Broker and phase;
- `operationHistory`: the last 20 replaced operations;
- `orphanedPvcs`: retained claims whose ordinal is above the desired replica
  count;
- `activeStorageFeatureLevel`: highest durable writer fence observed from the
  Broker fleet.

An Operator restart never treats status alone as proof that a mutation
finished. Every reconcile checks the current Pod, revision, readiness, drain
state, PVC request/capacity and compatibility report before taking the next
step.

When rotating the admin token, Kubernetes can update the mounted Secret on
different Brokers at different times. During that interval a drain request
can return HTTP 401 and the Operator can report `ReconcileError`. It retries
reconciliation. Verify that the queue returns to `Ready`, the observed
generation matches the current generation, and every Broker is Ready at the
new StatefulSet revision. If errors persist, check Secret propagation on each
affected Broker.

### When queue statistics are slow

The Operator probes `GET /ping` for Broker liveness and `GET /v1/health` for
readiness. The Broker keeps the `OK` liveness body and reports readiness in
`x-rustqueue-readiness`. Kodo Gateway JSON Stats preserve a reachable
Broker's non-ready `health` reason. If several Brokers share a Stats shard
during a transition, distinct reasons appear in sorted order separated by
commas. Healthy shards report `OK`. A Broker can still answer both while a publish waits for disk
sync. The NSQ `/stats` endpoint and native `/v1/stats` settle expired
deliveries and read queue state. A snapshot can wait for a Topic commit.

1. Check `/v1/health` on the affected Broker. For HTTP 503, inspect the
   returned `reason`, such as `draining`, `disk_pressure` or `storage_fault`.
2. For a ready Broker, compare `/v1/stats` with a narrower request such as
   `/v1/stats?topic=events&channel=workers`. Substitute a Topic and Channel
   on that Broker. The filter narrows the snapshot. Expiration checks can
   still touch other Topics.
3. Check the **Durable fsync & ACK Latency (p99)** panel in the
   [Grafana dashboard](../../deploy/monitoring/grafana-dashboard.json).
   Compare publish segment and Channel WAL sync times with ACK latency and
   the affected volume's I/O latency. A slow disk can also delay `/metrics`,
   so check scrape gaps and storage events for the same period.

Treat a timed-out snapshot as missing data. Before declaring a Channel
drained, confirm that `depth`, `in_flight_count` and `deferred_count` are all
zero in a successful `/v1/stats` response on every Broker that owns the Topic.

## Topic delivery policy

`RustQueueTopic.spec` persists the desired delivery boundary:

```yaml
spec:
  deliveryMode: TTL_DISCARD
  messageTtlSeconds: 3600
```

`RELIABLE` requires `messageTtlSeconds` to be absent; `TTL_DISCARD` requires a
positive value. Existing and automatically created Topics remain `RELIABLE`.
Use the Console management flow for online changes so impact preview,
single-owner fencing, operation replay, and typed confirmation are enforced.
Do not edit the policy during a visible owner migration.

Helm does not upgrade an already installed CRD. Before enabling this policy on
an upgraded cluster, apply the checked-in CRDs and wait for them to become
Established:

```sh
kubectl apply -f deploy/helm/rustqueue/crds
kubectl wait --for=condition=Established crd/rustqueuetopics.rustqueue.io --timeout=60s
```

`rustqueue-operator crd` prints just the `RustQueue` definition from the
bundled chart. It serves both `v1` and `v1alpha1` and stores new writes as
`v1`. Keep `v1alpha1` in the definition while it appears in
`status.storedVersions`. Use the complete directory above to update the
Topic and Channel definitions as well.

## WebSocket TTL live subscriptions

The optional WebSocket feed is disabled by default and is available only for
Topics whose persisted `deliveryMode` is `TTL_DISCARD`. It is served by each
Broker's existing HTTP listener at:

```text
GET /v1/ws/topics/{topic}
Sec-WebSocket-Protocol: rustqueue.live.v1
```

The endpoint does not create Topics. A missing Topic or a `RELIABLE` Topic is
rejected during the handshake with a stable error code. One connection covers
one Topic and starts at the current tail; there is no replay, reconnect resume,
WebSocket ACK or WebSocket-layer retry. A complete frame write only means that
RustQueue finished the socket write—it does not mean that the client processed
the message.

Discover owners first, then connect directly to every Broker HTTP address in
the Discovery `/lookup` response. Do not send WebSocket traffic through the
producer proxy or assume that one Broker is a global Topic owner. During a
visible migration, union the owner streams and deduplicate with the message ID
in each binary frame. Owner shutdown, migration, Topic deletion, or a change
to `RELIABLE` closes affected connections; repeat `/lookup` before reconnecting.

Configure the same values in the runtime `[websocket]` block, the Helm
`queue.websocket` values, and the RustQueue Operator/CRD `websocket` spec:

```toml
[websocket]
enabled = false
max_connections = 1024
max_connections_per_topic = 256
frame_inflight_bytes = 134217728
allowed_origins = []
```

For example, a deployment can opt in with equivalent Helm fields:

```sh
helm upgrade rustqueue deploy/helm/rustqueue \
  --namespace rustqueue --reuse-values \
  --set queue.websocket.enabled=true \
  --set queue.websocket.maxConnections=1024 \
  --set queue.websocket.maxConnectionsPerTopic=256 \
  --set queue.websocket.frameInflightBytes=134217728
```

`allowed_origins` is an exact browser Origin allowlist. Browser upgrades with
an Origin not in the list are rejected; a missing Origin is allowed for a
service client but still requires normal authentication. Discovery's
read-only `/lookup` endpoint uses the same allowlist. Service clients can use
an `Authorization: Bearer` header during upgrade. Browser clients use the
`auth_required` / `auth` text-control exchange, and credentials must not be
placed in a query parameter. Authorization reuses the existing subscription
permission and the virtual Channel `websocket#ephemeral`.

The binary data frame begins with 24 bytes of big-endian metadata followed by
the raw message body: `RQW1` at `0..4`, header length `24` at `4..6`, attempts
at `6..8`, signed Broker nanosecond timestamp at `8..16`, and unsigned
broker-scoped message ID at `16..24`. Text frames carry `auth_required`,
`ready`, and stable error controls. A client should ignore unknown control
fields so the protocol can evolve.

Each connection has at most one outstanding reservation. The Broker releases
the reservation and closes the connection if the frame cannot be completely
written before the smaller of the socket timeout and remaining message TTL.
Pause stops new WebSocket deliveries without creating reliable backlog. The
global frame budget, per-topic and total connection caps are fail-closed; watch
connection count, frame messages/bytes, authentication failures, capacity
rejections, non-TTL rejections and slow-consumer closes before raising limits.

The feature reuses the existing Broker HTTP Service and NetworkPolicy. It does
not add a port or create a default Ingress. If external browser access is
needed, put the existing HTTP endpoint behind the deployment's TLS and
authentication boundary and keep the Origin allowlist narrow.

## Targeted Broker maintenance

```sh
rustqueuectl -n rustqueue maintenance rustqueue-4 enable
rustqueuectl -n rustqueue maintenance rustqueue-4 disable
```

`enable` removes the Broker from publish readiness but keeps it visible to
consumers until stored messages, channel depth and in-flight leases reach zero.
It never discards backlog. The operation stays `Draining` indefinitely when a
durable channel is abandoned. `disable` restores service. Only one declarative
maintenance request exists per RustQueue, which prevents conflicting drains.

## Rolling an image

When a completed rollout re-enters readiness recovery after a Pod restart,
its timeout clock starts again. Repeated checks during that recovery keep the
same start time, so a stalled recovery still reaches the configured timeout.

Set the image through Helm or patch the RustQueue. The Operator performs target
image capability preflight, validates every current Broker, quiesces publishing
and freezes new delivery, waits for already-issued leases and delivery buffers
to reach a stable zero boundary, then replaces one highest outdated ordinal at
a time. The durable backlog stays on that ordinal's PVC and does not block
rollout. The Operator will not touch the next Pod until the replacement is
Ready. A Broker that predates the delivery-freeze response contract is handled
fail-safe: its first upgrade waits for the legacy full-empty drain instead of
assuming that a momentary zero in-flight count is a stable barrier.

Canary approval is optional:

```sh
helm upgrade rustqueue deploy/helm/rustqueue \
  --namespace rustqueue --reset-then-reuse-values \
  --set queue.image=ghcr.io/samuelsupe/rustqueue:0.12.2 \
  --set queue.rollout.requireCanaryApproval=true

rustqueuectl -n rustqueue rollout approve
```

Useful controls:

```sh
rustqueuectl -n rustqueue rollout pause
rustqueuectl -n rustqueue rollout resume
rustqueuectl -n rustqueue rollout retry
rustqueuectl -n rustqueue rollout rollback registry.example/rustqueue:0.10.1
rustqueuectl -n rustqueue rollout forward
```

Pause and canary-wait time do not trigger the rollout timeout. Other stalled
stages fail closed after `rollout.timeoutSeconds`; `retry` writes a new nonce
and begins a new durable operation. `rollback` remains selected until
`forward` clears it. The rollback target must still satisfy every PVC reader
fence.

For a new storage record feature, roll the reader-capable image completely,
then increase `storageFeatureLevel`. Never combine those two changes. Once a
PVC advances its minimum-reader fence, an old binary is intentionally blocked.

## PVC growth and retained claims

```sh
rustqueuectl -n rustqueue storage 500Gi
```

The Operator checks all active Broker PVC requests before issuing growth
patches. A target smaller than any active request, a class mismatch or
unsupported expansion enters `StorageBlocked` without resizing any claim.
Retained ordinals above the replica target are skipped. Each patch checks the
observed PVC resource version. If an API call fails, earlier accepted patches
remain in effect and the next reconciliation checks the claims again.
`StorageReady=False` persists until reported capacities catch up. New claims
created from the StatefulSet's immutable template are reconciled to the
requested size on the next pass.

Scale-down always drains the highest ordinal and retains its PVC. Retained
claims appear in `status.orphanedPvcs`; RustQueue never deletes them
automatically. Deleting one is an explicit irreversible acknowledgement that
its remaining messages are no longer required. Unlike rolling replacement,
scale-down requires the Broker to be fully empty.

## Alerts and failure response

Enable the chart's ServiceMonitor and PrometheusRule only when Prometheus
Operator CRDs are installed. Treat these default alerts as follows:

- `RustQueueBrokerDiskPressure`: reduce producers or grow the PVC immediately;
- `RustQueueStorageErrors`: isolate the node/PVC and inspect Broker recovery
  logs before resuming traffic;
- `RustQueueProtectiveEviction`: critical data-loss notification; the Broker
  removed old messages to keep the disk operable;
- `RustQueueOperatorHasNoLeader`: deployment changes are frozen, but existing
  Broker traffic remains independent;
- `RustQueueBrokerMetricsMissing`, `RustQueueDiscoverySourceUnavailable`, or
  `RustQueueProxyHasNoPublishBackend`: treat missing telemetry as a runtime
  outage until the corresponding Service endpoints are verified;
- `RustQueueKodoGatewayMetricsMissing` or
  `RustQueueKodoStatsInventoryIncomplete`: restore all three Gateway and Broker
  Stats shards before trusting Kodo depth or channel-idleness observations;
- sustained throttling or high fsync p99: investigate PVC latency/capacity and
  producer arrival rate.

### Optional io_uring storage I/O

Set Helm `queue.ioUringEnabled=true` or the RustQueue resource's
`spec.ioUringEnabled: true` to enable io_uring on Broker pods. The default is
false. The Operator renders this into `[storage].io_uring_enabled`; this is a
restart-required configuration change. Apply the updated CRD before using the
new field on an existing installation.

Nodes need Linux 5.10+ and the Broker's container security policy must allow
io_uring setup, enter, and register operations. The chart does not weaken the
pod security policy automatically. If RuntimeDefault blocks these calls,
install a profile allowing them on every eligible node and set Helm
`queue.brokerSeccompProfilePath=rustqueue/io-uring.json` (or
`spec.brokerSeccompProfilePath`). This is a relative path under the kubelet's
seccomp directory, rendered as a `Localhost` profile for Broker pods only.
Omitting it keeps `RuntimeDefault`. A denied or unavailable io_uring runtime fails Broker
startup with an explicit error; disable the setting to use portable I/O.
Verify `rustqueue_io_uring_enabled 1` on each Broker's `/metrics` after rollout.
See [implementation, durability, and validation](../architecture/io-uring.md).

The bundled rules select the current Helm namespace and queue Services, so a
healthy RustQueue release cannot mask a failed release in the same Prometheus.

PDBs affect voluntary Eviction API calls only. Node loss, `kubectl delete pod`,
and the Operator's already-drained replacement are not prevented by a PDB.
Permanent PVC loss permanently loses that Broker's unconsumed messages.

## Release verification

```sh
./scripts/release-gate.sh
K8S_ACCEPTANCE=1 ./scripts/release-gate.sh
```

The acceptance scripts apply the checked-in CRDs before installing the chart
and use Helm's `--skip-crds` option. This keeps CRD field ownership with the
explicit bootstrap step and avoids a conflicting second apply from Helm 4.
Single-Broker acceptance also submits the running Operator's `crd` output
as a server-side dry run and checks both served versions.
Read-only probes allow up to 60 seconds for Service routing to converge
after Pod readiness. Each new client Pod also runs a health probe in its own
network namespace with a 30-second retry budget. Neither probe retries
publishing or management requests. The default Go lookup test allows 300
seconds for Pod startup and both client waits. The client still has 90 seconds
to connect and 95 seconds to receive from the new owner, with its default
60-second polling interval and jitter.

In the single-Broker lookup check the readiness probe and the Go consumer
can reach different Discovery replicas. The consumer gets the same 90-second
connection window. The separate 15-second Channel visibility check starts
only after it connects.

The multi-Broker rollout check allows 180 seconds for preflight, shutdown
and startup of the canary. It starts a phase watch before approval and
requires a Ready observation for that exact approval generation. The Go
client publishes for 300 seconds by default. The test counts from before
client Pod creation and fails if it cannot confirm coverage through the
last Broker replacement. Increase `LEDGER_SECONDS` for slower test clusters.
The HTTP request timeout and publish retry window remain 3 and 5 seconds.

The second command recreates dedicated test namespaces on OrbStack and
applies cluster-wide CRDs. It can temporarily label the real node
`rustqueue.io/eligible=true`, create two capacity-only Node objects and
create an expandable test StorageClass. Use a disposable test cluster.

Three real Broker Pods run on one physical node with separate RWO PVCs.
The test checks different A/B binaries, canary pause, Lease failover, PVC
expansion requests, rollback fencing and a Go-client `missing=0` ledger.
It first raises one claim above an intermediate target, verifies that
`StorageBlocked` leaves all three requests unchanged, then checks that the
Operator requests 2 GiB on each claim.
The ledger also requires zero failed publishes. It reads the small HTTP
replies to reuse connections, logs failed attempts with elapsed time, and
reports duplicates separately because a retry can follow a lost response.
OrbStack's local-path provisioner has no CSI resizer. On that provisioner
the test simulates the capacity acknowledgement only after all three PVCs
request the new size and the Operator reports `StorageResizing`. This leaves
physical volume resizing, multi-node behavior and 500-Broker scale untested.

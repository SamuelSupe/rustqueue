# RustQueue

**Durable, NSQ-compatible messaging for Kubernetes — built in Rust.**

[![CI](https://github.com/SamuelSupe/rustqueue/actions/workflows/ci.yml/badge.svg)](https://github.com/SamuelSupe/rustqueue/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/SamuelSupe/rustqueue)](https://github.com/SamuelSupe/rustqueue/releases/latest)
[![Rust](https://img.shields.io/badge/rust-1.100.1-orange.svg)](rust-toolchain.toml)
[![Kubernetes](https://img.shields.io/badge/kubernetes-1.28%2B-326CE5.svg)](https://kubernetes.io/)

[Website](https://samuelsupe.github.io/rustqueue/) ·
[Architecture](docs/architecture/share-nothing-v7.md) ·
[1.0 compatibility contract](docs/architecture/compatibility-v1.md) ·
[NSQ performance boundaries](docs/architecture/nsq-performance.md) ·
[Kubernetes operations](docs/operations/kubernetes.md) ·
[Disaster recovery](docs/operations/disaster-recovery.md) ·
[Console operations](docs/operations/console.md) ·
[v0.12.2 release](https://github.com/SamuelSupe/rustqueue/releases/tag/v0.12.2)

RustQueue 0.12.2 is a Kubernetes-native, NSQ V2-compatible message queue for
trusted internal networks. It is written in Rust and uses a deliberately
simple share-nothing model: each Broker owns one durable RWO PVC, while
Kubernetes provides scheduling, rollout and discovery.

> Current release: [v0.12.2](https://github.com/SamuelSupe/rustqueue/releases/tag/v0.12.2).
> RustQueue is a production candidate for workloads that accept single-PVC
> durability and at-least-once delivery. It does not replicate messages between
> Brokers and is not an HA replacement for a replicated log.

The complete architecture and reliability contract is documented in
[`docs/architecture/share-nothing-v7.md`](docs/architecture/share-nothing-v7.md).

## At a glance

| Area | Contract |
| --- | --- |
| Durability | Default `PUB`/`MPUB`/`DPUB` return after local segment `fsync`; opt-in `write_ack` and `nsq_relaxed` return after append with explicit crash-loss windows; `FIN`/`REQ` use a durable channel WAL |
| Delivery | At least once; a restart may redeliver a message without a durable `FIN` |
| Live subscriptions | Optional WebSocket `rustqueue.live.v1` stream for existing `TTL_DISCARD` Topics; best effort, no replay or ACK |
| Compatibility | NSQ V2 core commands, lookup, standard Stats fields, TLS/mTLS, AUTH, Snappy, Deflate, fan-out and ephemeral channels |
| Kodo | Default-off compatibility profile: stable publish Gateways from `/nodes`, real Broker owners from `/lookup`, and no upstream Kodo change |
| Message size | Conservative 20 MiB default; stable 100 MiB protocol/storage ceiling; Kodo profile validates exactly 104,857,500 bytes |
| Deployment | Kubernetes 1.28+, SSD-backed RWO PVCs, StatefulSet Broker ordinals, retained claims |
| Scaling | Add Brokers without a central queue coordinator; consumers connect to every owner of a Topic |
| Data model | Local Topic/Channel state; no cross-Broker ordering or global channel catalog |

The single-copy model is intentional. If a PVC is permanently lost, the
messages stored on that Broker are lost. Configure disk pressure protection,
monitor the exported metrics, and choose PVC/storage failure policies that fit
your workload before deploying to production.

## What's new in 0.12.2

- **Safe management retries.** Brokers keep completed operation IDs on disk
  beyond the last 8,192 results. Retrying a completed `Empty` after a restart
  preserves messages published since the original operation.
- **Predictable retries and dead letters.** A limit of 1 now permits one
  delivery. The default of 16 permits 16. New routes that would share a
  dead-letter name get distinct destinations, while existing destinations
  keep their subscriptions.
- **Broker and Discovery tuning.** Configure Channel capacity, fetch and
  commit batches, reader threads, maintenance intervals, and Discovery
  polling. The managed HTTP Proxy follows the Broker body limit.
- **Operations and Kodo.** The Operator accounts for distinct scheduling
  domains. Console shows configured time windows and more accurate latency
  bounds. Kodo keeps its three-Gateway layout and 100 MiB message ceiling.

Before upgrading, review the [0.12.2 release notes](docs/releases/v0.12.2.md)
for CRD installation, DLQ naming and rollback limits. See the
[Helm settings](docs/operations/kubernetes.md#broker-and-discovery-tuning)
or the [standalone configuration](rustqueue.example.toml) for defaults.

## Download 0.12.2

RustQueue 0.12.2 ships multi-architecture container images (`linux/amd64`,
`linux/arm64`) on GHCR, an OCI Helm chart, native Linux binary archives,
source, and a checksum manifest.

| Asset | Contents |
| --- | --- |
| `ghcr.io/samuelsupe/rustqueue:0.12.2` | Multi-arch runtime image (Broker, Discovery, Proxy, Console, CLI) |
| `ghcr.io/samuelsupe/rustqueue-operator:0.12.2` | Multi-arch Kubernetes Operator image |
| `oci://ghcr.io/samuelsupe/charts/rustqueue` | OCI Helm Chart (`--version 0.12.2`) |
| `rustqueue-0.12.2-linux-x86_64.tar.gz` | Linux x86_64 binaries, Console UI, license and example configuration |
| `rustqueue-0.12.2-linux-aarch64.tar.gz` | Linux ARM64 binaries, Console UI, license and example configuration |
| `rustqueue-0.12.2-source.tar.gz` | Source archive for the tagged commit |
| `rustqueue-0.12.2.tgz` | Helm Chart archive |
| `SHA256SUMS-0.12.2` | SHA-256 checksums for every downloadable archive |

```sh
arch="$(uname -m)"
curl -LO "https://github.com/SamuelSupe/rustqueue/releases/download/v0.12.2/rustqueue-0.12.2-linux-${arch}.tar.gz"
curl -LO "https://github.com/SamuelSupe/rustqueue/releases/download/v0.12.2/SHA256SUMS-0.12.2"
sha256sum --check --ignore-missing SHA256SUMS-0.12.2
tar -xzf "rustqueue-0.12.2-linux-${arch}.tar.gz"
```

## Architecture

```text
standard producer -> proxy Service ----------------------------+
                                                               |
Kodo producer -> discovery /nodes -> Gateway Service ----------+
                                      (3 advertised identities) |
                                                               v
                                            one publish-ready Broker -> its PVC

consumer -> discovery /lookup -> every broker that owns the topic
                              -> direct NSQ TCP connections

operator -> eligible nodes -> StatefulSet ordinal + retained RWO PVC
```

- In the default `durable` mode, a successful `PUB`, `MPUB`, or `DPUB` has
  passed local segment `fsync`. `write_ack` returns after append but delays
  consumption until background fsync; `nsq_relaxed` returns and exposes the
  append immediately. Both relaxed modes can lose their unsynced tail.
- The default publish group collects up to 64 requests or 8 MiB with up to
  1 ms coalescing delay. A larger valid request runs alone. In durable mode
  the group waits for the same sync before receiving `OK`.
- Per-topic publish and channel-commit workers retire after 60 idle seconds.
  The defaults cap durable topics at 10,000 and each worker class at 1,024;
  exhausted capacity returns retryable HTTP `429` instead of growing tasks and
  memory without bound.
- IDs are durably reserved in blocks, so restarts may create harmless gaps but
  never reuse a broker-scoped message ID.
- Concurrent `FIN` and `REQ` for one topic share a bounded group commit (by
  default 1,024 requests with at most 1 ms coalescing delay). The Topic state lock is
  released during the WAL `fsync`, while an independent gate serializes durable
  Channel mutations. A successful response has passed every affected local
  channel WAL `fsync`.
- Delivery is at least once. A restart redelivers messages without durable FIN.
- For reliable TCP delivery, `max_delivery_attempts = 16` allows all 16
  attempts before the next retry moves to a dead-letter queue. Previous
  releases allowed 15. The default `auto` naming keeps simple destinations and
  isolates ambiguous new names. See [DLQ migration and legacy naming](docs/architecture/share-nothing-v7.md#44-dlq)
  before upgrading consumers that subscribe to dotted DLQ names.
- The broker PVC is the only copy; permanent PVC loss loses its messages.
- Topics and channels are broker-local. Lookup consumers union all owners.
- Normal GC retains every message accepted while no durable Channel exists,
  across restart and without a bootstrap timeout. The first durable Channel
  starts at that persisted unrouted boundary. Deleting the last durable Channel
  starts a new boundary at the current Topic tail; ephemeral Channels do not
  clear it.
- Topics default to `RELIABLE`. Managed Topics may opt into `TTL_DISCARD` with
  a positive whole-second TTL measured from the Broker write timestamp. TTL is
  an absolute lifetime across unrouted, deferred, requeued, and in-flight
  states: expiry evicts the message from every Channel without writing a DLQ.
  Logical expiry is deadline-bound; immutable Segment reclamation remains
  asynchronous and reader-safe.
- Once a durable Channel exists, a later Channel can still bootstrap from the
  last 90 seconds. This covers one official Go client default 60-second lookup
  poll plus its 30% jitter. The Kodo profile forces 180 seconds so one failed
  lookup request still gets a second discovery opportunity.
- The stable v7 single-message limit is 100 MiB. The conservative defaults
  remain 20 MiB per message and 64 MiB per MPUB body; the opt-in Kodo profile
  raises them to 100 MiB and 128 MiB respectively.
- Publish bodies are written to the segment with vectored header/metadata/body
  I/O. The durable path does not build a second batch body or a full record
  buffer, and admission charges the input plus bounded encoding metadata.
- Backlog has no message-count ceiling. Sealed segments keep only constant-size
  summaries in RAM; fixed-size message metadata is paged through one bounded
  Broker cache. Sealing a segment releases unused message-metadata and record-
  location buffer capacity before returning its cache budget, so cold Topics
  do not retain buffers from their former active tails. Consumer scans retain
  one rewind position and wakeup time per Channel for future DPUB messages,
  instead of copying every skipped deadline into Channel requeue state.
  Recovery compacts legacy DPUB scan entries against bounded metadata pages,
  preserving explicit REQ targets and lost-position fences. Explicit client
  REQ deadlines remain durable. Each Channel indexes them by deadline so
  consumers can fetch ready messages while earlier messages await retry.
  Publish admission follows the configured PVC watermarks.
- GC uses monotonic indexes to locate retention boundaries. By default a
  pass runs every five seconds and rotates across at most 128
  Topics, and it seals an active segment only when that whole tail is already
  reclaimable. Scrub snapshots immutable files under the Topic lock, then
  verifies them lock-free with a default 64 MiB/s I/O limit.
- Slow consumers share a 512 MiB node-wide delivery working-set budget. The
  per-connection batch target defaults to 32 MiB and applies across segment
  and index-page boundaries. A larger single message can travel alone within
  the node budget. When reducing publish limits, keep the node delivery budget
  at least twice the largest retained body. On startup the Broker checks
  retained messages and pending dead-letter transfers and reports the required
  capacity if the configured budget is too small.
  The payload cache charges body bytes and per-entry metadata
  against `storage.entry_cache_bytes`, including for tiny bodies. A separate node-wide
  in-flight message budget defaults to 262,144 slots
  (`limits.node_delivery_inflight_messages`) and can be overridden with
  `RUSTQUEUE_NODE_DELIVERY_INFLIGHT_MESSAGES`. Each reserved message consumes
  one slot, including an empty message. A slot returns only after both the
  queue reservation and consumer-session unacknowledged metadata are released;
  FIN/REQ completion, timeout, cancellation, disconnect, and TTL cleanup
  release their respective holds. At the limit, later reservations
  pause until a slot is released. Cache misses charge both the file-read buffer
  and delivered body before I/O, and cancelled reads return their memory
  permits and in-flight reservations.

## Components

- `rustqueued`: local durable NSQ broker, standard NSQ Stats compatibility and
  authenticated HTTP management API.
- `rustqueue-discovery`: stateless EndpointSlice-derived lookup service with
  incremental topic/channel indexes and revision-head registry polling.
- `rustqueue-proxy`: bounded producer TCP/HTTP proxy; new TCP connections choose
  a least-active ready Broker and are rotated after a jittered five-minute
  default lifetime so a small long-lived producer pool follows fleet changes.
  In Kodo mode the same binary runs as three publish Gateway Pods behind one
  highly available Service. Each Gateway terminates the NSQ producer protocol,
  enforces the 100 MiB single-message limit, and may retry another Broker only
  after an explicit pre-commit rejection. A failure after the full body was
  sent is returned as ambiguous and is never retried automatically.
- `rustqueue-operator`: creates the StatefulSet, retained PVCs, discovery,
  proxy, RBAC, disruption budgets, PVC expansion and drain-aware one-at-a-time
  rolling updates. The Kodo compatibility profile adds atomic Discovery cutover,
  producer-restart fencing and fail-closed decommissioning.
- `rustqueue-console`: Kubernetes and broker observability backend serving the
  bilingual Carbon UI, with default-off native Topic/Channel management.
- `rustqueuectl`: Kubernetes-aware cluster status, targeted maintenance,
  rollout, storage expansion, fan-out stats and scrub commands.

The broker implements `IDENTIFY`, `AUTH`, `SUB`, `PUB`, `MPUB`, `DPUB`, `RDY`,
`FIN`, `REQ`, `TOUCH`, `NOP`, and `CLS`, including TLS/mTLS, Snappy, Deflate,
output buffering, sampling, fan-out and ephemeral channels.

## WebSocket TTL live subscriptions

RustQueue can expose a best-effort live feed for short-lived data without
changing the NSQ TCP contract. WebSocket support is disabled by default. When
enabled, each Broker's HTTP listener accepts:

```text
GET /v1/ws/topics/{topic}
```

The request must negotiate the `rustqueue.live.v1` subprotocol. The Topic must
already exist on that Broker and have `deliveryMode=TTL_DISCARD`; the endpoint
never creates a Topic. A missing Topic and a `RELIABLE` Topic are rejected during
the handshake with the stable WebSocket error response. One connection covers
one Topic and starts at the current tail, so messages published before the
connection—or while it is disconnected—are not replayed.

Because RustQueue is share-nothing, clients first call Discovery `/lookup`,
then open one WebSocket to the Broker HTTP address for each healthy owner. A
client can union those streams and use the broker-scoped message ID in the
binary frame for migration-time deduplication. The producer proxy is not a
WebSocket fan-out layer.

### Authentication and browser policy

WebSocket authentication reuses the existing subscription permission and
checks the virtual Channel `websocket#ephemeral`. Service clients may send
`Authorization: Bearer <token>` in the HTTP upgrade request. Browser clients
may complete the `auth_required` / `auth` text-control exchange; credentials
must never be placed in a query parameter. Browser requests with an `Origin`
header must exactly match `websocket.allowed_origins`; a request without an
Origin is treated as a non-browser client and still goes through normal
authentication. Discovery's read-only `/lookup` endpoint applies the same
allowed-origin list.

### Binary data frame

Every delivered message is one complete binary WebSocket frame. The first 24
bytes are big-endian metadata, followed by the raw message body:

| Offset | Size | Field |
| --- | ---: | --- |
| `0..4` | 4 | ASCII magic `RQW1` |
| `4..6` | 2 | Header length, fixed at `24` |
| `6..8` | 2 | Delivery attempts |
| `8..16` | 8 | Broker timestamp, signed `i64` nanoseconds |
| `16..24` | 8 | Broker-scoped message ID, unsigned `u64` |
| `24..` | — | Original message body |

Text frames are control messages. Clients should handle `auth_required`,
`ready`, and stable error codes and ignore unknown fields for forward
compatibility. There is no WebSocket ACK: a message is considered delivered by
RustQueue only after the complete frame is written, which does not mean the
client has processed it.

The HTTP `101 Switching Protocols` response establishes only the transport. A
live subscription begins at the server's `{"type":"ready",...}` control
frame. No message capture is promised before `ready`, including while the
server is waiting for the `auth` control frame; clients must not interpret the
upgrade or `auth_required` frame as the start boundary.

### Stable v1 error codes

Handshake failures reuse the HTTP `ApiError` shape: the stable code is in the
JSON `message` field and the human-readable explanation is in `detail`. After
upgrade, terminal errors are sent as a text control such as
`{"type":"error","code":"E_TOPIC_CLOSED","detail":"..."}` and then the
connection is closed. Clients should reconnect or repeat `/lookup` according
to the code:

| Code | Meaning |
| --- | --- |
| `E_WS_QUERY_FORBIDDEN` | Query parameters are not accepted; use the path and headers only. |
| `E_WS_ORIGIN` | The browser `Origin` is not an exact configured allowlist entry. |
| `E_WS_SUBPROTOCOL` | The upgrade must include `rustqueue.live.v1`. |
| `E_BAD_TOPIC` | The Topic does not exist on this Broker. |
| `E_WS_TTL_REQUIRED` | The existing Topic is not `TTL_DISCARD` or changed away from it. |
| `E_WS_CAPACITY` | Connection, per-Topic, Channel or frame-memory capacity is exhausted; back off. |
| `E_WS_CONTROL` | An unsupported client text/binary data frame was received. |
| `E_WS_HEARTBEAT` | The peer missed the heartbeat liveness window; reconnect. |
| `E_AUTH_TIMEOUT` | The required `auth` control was not received before the AUTH deadline. |
| `E_BAD_AUTH` | The AUTH control was non-text, malformed, or missing a valid `auth`/`secret` payload. |
| `E_AUTH_OVERLOADED` | The AUTH service or its capacity gate is exhausted; retry later. |
| `E_AUTH_FAILED` | The authentication service or credential validation failed. |
| `E_UNAUTHORIZED` | AUTH succeeded but does not permit this Topic subscription. |
| `E_TOPIC_CLOSED` | The Topic was deleted, tombstoned, or otherwise closed. |
| `E_OWNER_CHANGED` | The Topic owner/fence changed; repeat Discovery `/lookup`. |
| `E_DRAINING` | The Broker is draining and will not keep the live subscription. |
| `E_SHUTDOWN` | The Broker is shutting down; reconnect after a healthy owner is discovered. |

The stream deliberately has no reliable backlog. At most one message is
reserved per connection. A failed or timed-out write cancels that reservation
and closes the connection; RustQueue does not retry the frame over WebSocket.
The write deadline is the smaller of the socket timeout and the message's
remaining TTL. Paused Topics stop taking messages. Topic deletion, migration,
owner shutdown, or a change to `RELIABLE` closes affected connections so the
client can perform `/lookup` again.

The node-wide frame budget and connection limits are bounded by this default
runtime configuration:

```toml
[websocket]
enabled = false
max_connections = 1024
max_connections_per_topic = 256
frame_inflight_bytes = 134217728
allowed_origins = []
```

The same fields can be overridden for a Broker with
`RUSTQUEUE_WEBSOCKET_ENABLED`, `RUSTQUEUE_WEBSOCKET_MAX_CONNECTIONS`,
`RUSTQUEUE_WEBSOCKET_MAX_CONNECTIONS_PER_TOPIC`,
`RUSTQUEUE_WEBSOCKET_FRAME_INFLIGHT_BYTES`, and
`RUSTQUEUE_WEBSOCKET_ALLOWED_ORIGINS` (a comma-separated list of exact HTTP
origins). Wildcards and origins containing a path are rejected.

Helm values, the RustQueue Operator spec, and the CRD expose the same settings
through their Kubernetes naming conventions. Enabling the feature reuses the
existing Broker HTTP Service and NetworkPolicy; it does not add a port or an
Ingress. Monitor connection count, completed frame messages/bytes,
authentication failures, capacity rejections, non-TTL rejections and slow
consumer closes before increasing the limits.

## Local development

Release builds and Docker-based tests use Rust 1.100.1. The Makefile and
performance comparison script read the version from [`rust-toolchain.toml`](rust-toolchain.toml).
Native builds with rustup select the same toolchain by default. The minimum
supported Rust version is 1.89 for the Kubernetes client.

```sh
make check
make test
make clippy
make image
docker compose up -d
```

Then publish through the compatible HTTP API:

```sh
curl -X POST --data-binary 'hello' \
  'http://127.0.0.1:4151/pub?topic=events'
curl 'http://127.0.0.1:4151/stats?format=json'
```

Run the official client behavior matrix:

```sh
make compat
```

This covers official Go and Python clients across direct publishing and
consumption, lookup, MPUB, DPUB, REQ, TOUCH, RDY, fan-out, sampling,
ephemeral channels, Snappy, Deflate, TLS, mTLS and external AUTH.

TCP command processing and response writes have a bounded progress timeout.
Their elapsed time does not consume the client's heartbeat idle window, which
restarts when the command completes. Idle clients and blocked writes still time out.

## Kubernetes

### Standard deployment

Prerequisites:

- Kubernetes 1.28 or later;
- an SSD-backed `ReadWriteOnce` StorageClass that supports Pod `fsGroup`
  ownership and `allowVolumeExpansion: true` for online growth;
- eligible nodes labelled for brokers;
- the broker runtime and operator images in the cluster registry. Custom
  runtime images should include `/bin/sleep` for the five-second Pod
  [shutdown hook](docs/operations/kubernetes.md).

```sh
kubectl label node worker-1 rustqueue.io/eligible=true

helm install rustqueue oci://ghcr.io/samuelsupe/charts/rustqueue \
  --version 0.12.2 \
  --namespace rustqueue --create-namespace \
  --set queue.storageClassName=ssd-rwo
```

For existing clusters, [apply the 0.12.2 CRDs](docs/releases/v0.12.2.md#upgrading)
before upgrading Helm. Clusters on 0.11.x also need the
[0.12.0 API migration steps](docs/operations/disaster-recovery.md#upgrade-to-0120).
The producer endpoints are exposed by the proxy Service. Consumers should use
both discovery replicas as lookupd endpoints. The generated runtime Secret is
internal; set `queue.registrySecretName` to use a pre-created Secret containing
`admin-token`, `registry-token` and `console-token`. The console token can read
broker observations and, only when Console management is explicitly enabled,
call the narrow native Topic/Channel management API. It cannot authorize drain,
scrub, upgrade or the NSQ-compatible admin API. Client TLS is optional and
always supplied through an existing Kubernetes Secret; the operator does not
run a CA.

### Kodo compatibility

Kodo compatibility is implemented entirely by RustQueue as a separate,
default-off deployment profile. Kodo continues to use RustQueue Discovery:
`/nodes` returns publish Gateways and `/lookup` returns consumer-facing Broker
owners.

The Gateway publishes over plain NSQ TCP. Helm and the Operator reject
this profile with required Broker TLS or external NSQ AUTH. Optional TLS
for other clients remains supported.

```sh
helm upgrade --install rustqueue deploy/helm/rustqueue \
  --namespace rustqueue \
  --set 'queue.image=registry.example/rustqueue@sha256:<64-lowercase-hex-digest>' \
  --set queue.kodoCompatibility.enabled=true
```

The chart pins this profile to three Brokers, storage feature level 2, a
180-second bootstrap-retention window, a 100 MiB RustQueue single-message
ceiling, a one-CPU/2 GiB Broker request, and three stable Gateway Pods with
required hostname anti-affinity. The profile therefore needs three schedulable
nodes. Each Gateway requests one CPU and 768 MiB, is not CPU-limited, and is
limited to 1 GiB memory so its fixed 512 MiB in-flight body budget is
scheduler-backed.
Custom Kodo Gateway configurations must reserve at least 136 MiB of ingress
budget: a 128 MiB MPUB body plus 8 MiB of bounded per-message parsing metadata.
The standard profile's 512 MiB budget already includes this working set.
The reviewed Kodo source enforces an application maximum of 104857500 bytes
(100 MiB minus 100 bytes) and sets the go-nsq producer write deadline to three
seconds. A maximum-size publish therefore needs more than roughly 34 MiB/s of
application goodput from Kodo to the Gateway, with additional headroom for
scheduling and network variance. Validate that exact 104857500-byte path with
the included acceptance before rollout. The profile also requires an immutable
lowercase `@sha256` image; `imagePullPolicy=Never` is accepted only for a
preloaded local test image.

For an existing deployment whose running binary still advertises the legacy
32 MiB capability, first roll the new immutable image with Kodo compatibility
disabled and wait for `Ready`; enable the Kodo profile in a second change. The
operator will not cross the 100 MiB/feature-level-2 fence while an old Broker is
still running.

Activation is fail-closed and ordered. The operator first waits for at least
two Ready Brokers, then starts all three Gateways before disrupting an old
Broker. This allows a migration to recover while one of the three target
Brokers is unavailable; the Broker target remains three. It rolls Discovery
Pods to a distinct `kodo` mode label while the Discovery Service still selects
the existing `direct` mode. Only after the complete Kodo-mode set is Ready does
it atomically switch the Service selector. Broker rollout and maintenance
remain blocked until
`KodoCutoverReady=True` and `KodoProducerRestartConfirmed=True`.

`queue.kodoCompatibility.cutoverGraceSeconds` defaults to 630 seconds because
Kodo's default `nsq.refresh_at` is 300 seconds. Set it to at least two deployed
Kodo `refresh_at` intervals plus 30 seconds. This preserves a second refresh
opportunity if the first request overlaps the Discovery Service cutover. New
installations may point Kodo at the Discovery Service after
`KodoGatewaysAdvertised=True`.

The reviewed Kodo `refreshNodes()` implementation replaces cached producers
when an advertised address changes. RustQueue still requires an explicit
publisher restart as a cutover fence, so rollout safety does not depend on that
private cache behavior remaining unchanged in a later Kodo build. After
`KodoGatewaysAdvertised=True`, restart every Kodo publisher process and wait
for it to become Ready, then change
`queue.kodoCompatibility.producerRestartNonce` to a new value:

```sh
helm upgrade rustqueue deploy/helm/rustqueue \
  --namespace rustqueue \
  --reuse-values \
  --set-string queue.kodoCompatibility.producerRestartNonce="$(date +%s)"
```

The Operator captures the nonce only after Gateway advertisement and will not
drain, replace, or place a Broker into maintenance until the value changes.
Losing Gateway advertisement resets the fence and requires another restart
confirmation. An existing Kodo deployment is fully migrated only after both
`KodoCutoverReady=True` and `KodoProducerRestartConfirmed=True`.
During an existing-cluster migration, do not publish messages above the
previous Broker limit until the RustQueue resource itself reports `Ready=True`;
Gateway advertisement and explicit producer restart intentionally precede the
Broker configuration rollout.

`/nodes` then advertises three producer identities on ports `4150`, `4152`, and
`4153` of one ClusterIP Gateway Service. Every port targets every Ready Gateway,
and every Gateway can publish to every publish-ready Broker. A single Gateway
restart therefore does not turn an advertised identity into a dead Pod address.
`/lookup` continues to expose the real Broker owners for consumption. During a
Broker restart it returns the healthy topic shards instead of blocking every
consumer; the separate complete-inventory signal remains false until all three
Stats shards are back.
When ServiceMonitor support is enabled, the dedicated Gateway monitor scrapes
the metrics-only port `4160`; Gateway Stats ports do not accept HTTP publish
requests. Any increase in unknown publish outcomes raises the critical
`RustQueueAmbiguousPublish` alert.

Gateway ingress accepts only Pods matching
`queue.kodoCompatibility.allowedPodSelector` (by default
`app.kubernetes.io/name=kodo`) in the RustQueue namespace. Label the Kodo
workload accordingly. For a separate namespace, set
`allowedNamespaceSelector` to labels present on that namespace; the chart's
general same-namespace policy explicitly excludes Gateway and Broker Pods.
In Kodo mode, Broker TCP ingress is restricted to RustQueue Pods and that same
Kodo peer selector. Broker HTTP remains reachable for stats and monitoring, but
its publish endpoints require the internal admin token. Kodo consumers and
publishers share the NSQ TCP protocol and port, so a permitted Kodo Pod remains
technically able to publish directly; keep the selector limited to the trusted
Kodo workload and use the advertised Gateway addresses for every producer.
Discovery `/nodes` advertises those Gateways for publishing while `/lookup`
continues to advertise the currently healthy real Broker owners for
consumption. Automatic Kodo channel cleanup is hard-disabled: the CRD accepts only
`cleanupEnabled: false`, every RustQueue binary rejects an attempt to enable
the compatibility cleanup path, and `/channel/delete` returns a 404 whose body
does not contain `CHANNEL_NOT_FOUND`, so unchanged Kodo stops before contacting
Brokers.
Cleanup must remain disabled until RustQueue has a cluster-wide atomic,
authenticated deletion transaction.

Enabling this profile activates the storage feature-level-2 rollback fence;
records above the legacy 72 MiB boundary require that feature level. Disabling
the profile is an explicit decommission, not a migration back to unsafe direct
publishing. First stop every Kodo workload using this Discovery Service, then
set `queue.kodoCompatibility.enabled=false` and
`queue.kodoCompatibility.decommissionConfirmed=true`. Without that
confirmation the Operator fails closed before changing any Broker, Discovery,
or Gateway resource. After confirmation it completes the target Broker rollout
while the Gateways remain available, switches Discovery to direct mode, and
removes the Gateway resources; no Kodo workload may be restarted against that
direct mode. The profile retains feature level 2 as the monotonic storage floor
and preserves enough delivery memory to consume previously stored 100 MiB
messages. Channel `message_count` remains monotonic across empty and eviction,
while `requeue_count` and `timeout_count` are persisted with the Channel WAL
and checkpoint. Kodo can therefore calculate rate thresholds across Broker
restarts without a counter rollback. Run the real Kodo
`nsqadmin.go` parser and admin-flow replay before releasing this profile. The
replay is fully offline and copies that upstream
file unchanged into an isolated test module; it also rejects an unreviewed
hash for the Kodo producer discovery, producer client, or admin source. Only
unrelated Kodo globals are stubbed:

```sh
KODO_SOURCE_DIR=/path/to/kodo make kodo-replay
# Or include it in the complete gate:
KODO_ACCEPTANCE=1 KODO_SOURCE_DIR=/path/to/kodo ./scripts/release-gate.sh
```

### Console and operations

The chart enables RustQueue Console by default as a ClusterIP-only Service. It
does not create an Ingress and has no built-in login. Put the Service behind
your existing VPN, SSO or authenticated Ingress when broader access is needed:

```sh
kubectl -n rustqueue port-forward svc/rustqueue-console 4180:4180
```

Open `http://127.0.0.1:4180`. Console never reads message bodies, Secrets or
container logs. It keeps a bounded 15-minute live trend in memory and resets
that trend when its Pod restarts. Topic/Channel management is disabled by
default; enable it with `--set console.management.enabled=true`. See the [Console security and deployment
guide](docs/operations/console.md).

Console polls a small observation head every two seconds. It fetches the full
Topic/Channel catalog only on Broker, registry-revision or management-fence
changes, with a 30-second fallback refresh. This keeps observation traffic
bounded by small per-Broker heads instead of transferring every catalog on
every poll.

Runtime Pods run as UID/GID 65532 with a read-only root filesystem. Broker Pods
set `fsGroup=65532` and `fsGroupChangePolicy=OnRootMismatch` so dynamically
provisioned PVCs are writable without an init container.

The chart runs two Operator replicas. A Kubernetes Lease permits only one to
mutate resources, while the standby takes over after lease expiry. PDBs protect
the Operator, discovery and Broker availability from concurrent voluntary
disruption. PDBs cannot make a single-copy Broker PVC redundant.

Operational state is persisted in the RustQueue status. Standard-style
Conditions report readiness, progress, degradation, storage, upgrade,
maintenance, Broker availability and retained PVCs. `currentOperation` records
the exact target and stage; the last 20 replaced operations remain in
`operationHistory`. See the [Kubernetes operations runbook](docs/operations/kubernetes.md).

Examples using a locally built `rustqueuectl`:

Kubernetes connection failures return an error and a nonzero exit status.
`stats` and `scrub` also contact Broker Pod IPs directly, so run them where the
Pod network is reachable.

```sh
rustqueuectl --namespace rustqueue status
rustqueuectl --namespace rustqueue brokers
rustqueuectl --namespace rustqueue doctor
rustqueuectl --namespace rustqueue doctor --json
rustqueuectl --namespace rustqueue maintenance rustqueue-4 enable
rustqueuectl --namespace rustqueue maintenance rustqueue-4 disable
rustqueuectl --namespace rustqueue storage 500Gi
rustqueuectl --namespace rustqueue stats
rustqueuectl --namespace rustqueue scrub
```

Prometheus Operator resources are optional:

```sh
helm upgrade --install rustqueue deploy/helm/rustqueue \
  --namespace rustqueue \
  --set monitoring.serviceMonitor.enabled=true \
  --set monitoring.prometheusRule.enabled=true
```

The default rules cover loss of Operator leadership, disk pressure, storage
errors, protective message eviction, sustained throttling and high fsync p99.

For a functional validation on local OrbStack Kubernetes:

```sh
make k8s-acceptance
make k8s-multi-acceptance
```

Each new test client Pod checks Broker reachability in its own network
namespace before starting. The startup check retries a read-only health
request, so transient network delays never cause it to replay a publish.
The default lookup test allows separate polling cycles for the initial
connection and the new Topic owner, keeping the official client's 60-second
poll interval and jitter. The single-Broker check waits for the consumer to
connect before timing Channel visibility across Discovery replicas.

The first acceptance validates the HA operator, StatefulSet/PVC attachment,
discovery, proxy, official Go client behavior, Pod restart with the same PVC,
durable backlog recovery, and the safety gate that refuses to roll the only
broker. The second runs three real broker Pods with three independent RWO PVCs
and two genuinely different A/B broker binaries. It validates PDBs, PVC
expansion requests, targeted maintenance, canary approval, Operator leader failover,
durable operation history, two-step feature activation and rollback fencing
while publishing through the Proxy and consuming through Discovery. The
ledger requires `missing=0` and `publish_errors=0`. It reports duplicate
deliveries separately. OrbStack has one
physical node, so this test uses capacity-only Kubernetes Node objects and
test-only direct Pod placement. Production anti-affinity is unchanged.
With the local-path provisioner, the test simulates the storage provider's
[capacity acknowledgement](docs/operations/kubernetes.md#release-verification).
A unit fixture covers discovery indexing for 500 brokers. No 500-broker
deployment or load test is part of the functional gate.

For a long-running message ledger, run the Go client in `tests/soak` with the
Discovery HTTP endpoint and direct Broker TCP endpoints. It creates the new
Topic's subscriptions directly before waiting for Discovery to index them, so
startup does not depend on a producer publishing first. For example, with
three locally exposed Brokers:

```sh
cd tests/soak
go run . -lookup localhost:4161 \
  -tcp localhost:4150,localhost:5150,localhost:6150 -duration 24h -rate 10
```

The client releases each matched delivery immediately, even when an earlier
message is late. `verified_floor` tracks contiguous progress. `peak_pending`
counts the maximum outstanding entries, including early deliveries and failed
publishes retained for `-failed-window` sequences (default 100,000). Deliveries
after that window count as duplicates. Check the final Broker backlog and all
report counters. The client exits nonzero if no publish was acknowledged,
an acknowledged delivery is missing, or an unexpected message arrives.

The release workflow checks dependencies, runs the non-Kubernetes gate and
builds both Linux architectures before publishing multi-architecture images.
It checks the images, pushes the OCI chart, and verifies the uploaded archives
against their checksums before making the GitHub Release public.

The v0.8.0 Kodo compatibility baseline additionally passed the
unmodified Kodo source replay, an exact 104,857,500-byte `PUB`/`DPUB` with one
Gateway failover, and a three-Broker operational ledger with 3,239 expected and
unique messages, zero missing, zero duplicates and zero publish errors.

## Disk pressure

The broker checks its data filesystem once per second. At either the configured
high watermark or minimum-free threshold it stops accepting publishes. HTTP
returns `429` with `Retry-After`; TCP returns `E_THROTTLED`. Consumption and FIN
remain available.

Normal segment GC runs first. If pressure lasts beyond the configured grace
period and protective eviction is enabled, the oldest complete local segment
may be removed. RustQueue persists every affected channel gap and a structured
audit intent before deleting the segment. Protective eviction is a last-resort
availability policy and intentionally loses the evicted messages.

A runtime storage write, fsync, or checksum failure is fail-closed: the storage
handle is isolated, readiness is withdrawn, and the broker exits so Kubernetes
can restart it through normal tail recovery. Payload reader leases also prevent
GC, protective eviction, or topic deletion from racing an active disk read.

The standalone producer proxy defaults to 10,000 simultaneous TCP connections, a 64 MiB
request-body limit, a 512 MiB node-wide in-flight HTTP body budget, and a
jittered 300-second TCP tunnel lifetime. A zero lifetime disables rotation.
Override them with `RUSTQUEUE_PROXY_MAX_CONNECTIONS`,
`RUSTQUEUE_PROXY_MAX_MESSAGE_BYTES`, `RUSTQUEUE_PROXY_MAX_BODY_BYTES`,
`RUSTQUEUE_PROXY_MAX_INFLIGHT_BYTES`,
`RUSTQUEUE_PROXY_TCP_COMMAND_TIMEOUT_MS`, and
`RUSTQUEUE_PROXY_TCP_MAX_CONNECTION_AGE_SECONDS`.

The Operator aligns the HTTP Proxy body limit with the Broker. Discovery
defaults to a two-second poll, a 1.5-second EndpointSlice deadline and a
five-second expiry. See [Broker and Discovery tuning](docs/operations/kubernetes.md#broker-and-discovery-tuning)
for Helm overrides and [rustqueue.example.toml](rustqueue.example.toml)
for standalone Broker settings.

## Local HTTP endpoints

Compatible endpoints:

- `/pub`, `/mpub`, `/stats`, `/ping`, `/info`
- `/topic/create|delete|empty|pause|unpause`
- `/channel/create|delete|empty|pause|unpause`

`/ping` remains a liveness probe returning `200 OK` during drain. Its
`X-RustQueue-Readiness` header and the JSON stats `health` field report
readiness failures. Use `/v1/health` for a readiness status code. NSQ Topic
depth stays zero because there is no intermediate Topic queue. Read Channel
depth for consumer backlog.

In the Kodo compatibility profile, automatic `/channel/delete` cleanup is
intentionally fail-closed. Use RustQueue's authenticated native management
flow for administrative changes.

Native broker endpoints:

- `GET /v1/health` (Broker readiness, including storage and drain state)
- `GET /v1/registry`
- `GET /v1/registry/head`
- `GET /v1/capabilities`
- `GET /v1/ws/topics/{topic}` (WebSocket, only when enabled and only for
  `TTL_DISCARD` Topics; negotiate `rustqueue.live.v1`)
- `GET|POST /v1/drain`
- `GET /v1/stats` (queue statistics, optionally filtered by `topic` and `channel`)
- `GET /v1/observe` (console token, no message bodies)
- `GET /v1/observe/head` (console token, lightweight runtime/revision head)
- `POST /v1/manage/topics/{action}` (console token, only when enabled)
- `POST /v1/manage/channels/{action}` (console token, only when enabled)
- `POST /v1/manage/fences/sync` (console token, only when enabled)
- `POST /v1/storage/scrub`
- `GET /metrics`

Native management retries use a durable operation ID. Back up the entire
Broker data directory, including `management-operations.json` and the
[archived receipts](docs/architecture/share-nothing-v7.md#4-format-v7-storage).

Queue statistics can wait for an in-progress disk sync while the Broker
continues to answer readiness probes. See
[When queue statistics are slow](docs/operations/kubernetes.md#when-queue-statistics-are-slow).

Discovery serves `/lookup`, `/topics`, `/channels`, `/nodes`, `/ping`, `/info`,
`/v1/publishers`, `/v1/publishers/head`, `/v1/health`, and `/metrics`. The
producer proxy also exposes `/metrics` on its HTTP listener.

Horizontal scaling is deliberately bounded by client concurrency rather than a
central coordinator. Least-active placement prevents random TCP connection
collisions, but 16 persistent producer connections can use at most 16 Brokers
at once. Lookup queries no longer scan every registry and steady-state polling
transfers only small revision/readiness heads; nevertheless a consumer still
needs one connection per actual Topic owner. This is a share-nothing cost, not
an unbounded or zero-cost scaling claim.

Latency histograms cover publish and channel-WAL fsync, Topic-lock wait/hold
for publish and delivery reservation, publish and FIN/REQ group-commit
queueing, publish and channel ACK, payload reads, scrub/GC, proxy backend
calls, and discovery registry polling. Queue aggregates have fixed cardinality
by default; `[metrics].detailed_queue_metrics` enables bounded
per-topic/channel series up to `max_detailed_series`.
Delivery-budget bytes, in-flight message slots, waiters and cumulative waits are
exported as bounded aggregate gauges/counters. Native observation includes
`delivery_budget.in_flight_messages`, and Prometheus exports the slot count as
`rustqueue_delivery_inflight_messages`.
`rustqueue_ttl_discarded_messages_total` is label-free. When detailed queue
metrics are enabled, `rustqueue_topic_ttl_discarded_messages_total` uses the
same global series budget as the other per-Topic metrics.

Linux deployments can opt into `[storage].io_uring_enabled = true` (or
`RUSTQUEUE_IO_URING_ENABLED=true`) for concurrent payload reads and multi-Channel
WAL data syncs. Single contiguous reads and single-file syncs keep their cheaper
portable path. The default is `false`. Enabling it requires
Linux 5.10+ and a container policy permitting io_uring; unavailable support
fails startup explicitly. `rustqueue_io_uring_enabled` reports the active mode.
The ACK contract and disk format are unchanged; restarting with `false` returns
to the portable backend. See [io_uring configuration and validation](docs/architecture/io-uring.md).

`[queue].publish_ack_mode` defaults to `"durable"`: successful publish commands
follow local segment `fsync`. `"write_ack"` returns after append while consumers
remain bounded by `last_durable_position`; `"nsq_relaxed"` also exposes the
appended tail immediately. Background sync runs at the first of
`relaxed_sync_messages`, `relaxed_sync_bytes`, or `relaxed_sync_interval_ms`.
`rustqueue_publish_unsynced_messages`, `rustqueue_publish_unsynced_bytes`, and
`rustqueue_publish_sync_lag_seconds` expose the crash-loss window, with bounded
per-Topic variants when detailed metrics are enabled. A sync failure stops new
writes. Keep both relaxed profiles separate from durable-PUB results.

## Storage and upgrades

RustQueue 0.10 keeps disk format v7. Format v7 is a clean break: a v6 or older
directory is refused and there is no in-place migration. Within v7, record tags
and existing fields are append-only.
Every binary declares its reader/writer feature range and protocol message/body
limits, and every PVC persists its active writer and minimum reader levels in
`/data/COMPATIBILITY`. The operator probes the target image and every running
broker before replacement; an incompatible target is blocked before a PVC is
touched.

Rollouts are durable status-driven operations. A replacement must be Ready
before another Broker is drained. They may be paused, optionally stop after one
canary for explicit revision approval, fail closed after a configured timeout,
and be retried with a new nonce. `rollbackToImage` uses the same preflight and
is rejected after the PVC reader fence makes that image unsafe. TLS Secret
resource-version changes are included in the Pod revision and use this same
rolling path.

Adding a record kind is a two-step rollout: first roll the capable binary to all
brokers, then explicitly increase `storageFeatureLevel`. The storage layer
rejects writes above the active feature level. Once activated, the PVC rollback
fence rejects a binary that cannot read the enabled level, so recovery is a
forward upgrade instead of an unsafe rollback. The operator still drains and
replaces one broker at a time while preserving retained PVC identity.

The on-disk layout is:

```text
/data/FORMAT
/data/COMPATIBILITY
/data/broker.meta
/data/management-operations.json
/data/management-receipts/       # completed management operations outside the hot set
/data/topics/<hex-topic>/manifest
/data/topics/<hex-topic>/segments/*.rqlog
/data/topics/<hex-topic>/segments/*.rqidx  # sealed-segment recovery metadata
/data/topics/<hex-topic>/channels/<hex-channel>.checkpoint
/data/topics/<hex-topic>/channels/<hex-channel>.wal
/data/dlq-outbox/                # compact CRC-protected binary transfer intents
/data/audit/
```

Tail short writes are truncated during startup. Sealed segments reopen from an
atomic recovery index. Storage record locations use a CRC-protected fixed header;
queue metadata is validated in bounded pages to recover message ranges and the
minimum/maximum delivery deadline for each segment. This scans sealed queue
metadata at startup, but does not retain per-message delayed indexes or read
sealed payloads. Individual metadata entries carry their own CRC and delivery
loads pages on demand. Full sidecar checksums run in background scrub. Missing or
invalid indexes fall back to a full segment scan.
Delayed backlog statistics use these segment deadline summaries and read bounded
metadata pages for mixed deadlines. They do not copy a backlog-sized position
set. The Rust `Broker::stats`, `filtered_stats`, and `metrics_stats` APIs return
`Result`; metadata read or integrity failures return an error and isolate storage
rather than report partial counters. HTTP statistics and metrics return an error
response on such failures; successful response schemas are unchanged.
Cold payload corruption is isolated by payload-read CRC or background scrub.
Automatic scrub and normal GC start after a configurable 30-second quiet period
so a large PVC can become Ready without immediately competing with maintenance
I/O; active-tail corruption, invalid channel WAL and identity
mismatch fail startup closed.

Crash-boundary integration tests stop worker processes with actual `SIGKILL`
after append, fsync-before-ACK, checkpoint file fsync-before-rename, and GC
delete boundaries. Reopened stores are checked against an acknowledged-message
ledger; ambiguous pre-ACK writes may duplicate, but acknowledged entries may
not be missing. Injection code is available only under the compile-time
`crash-injection` test feature and is absent from normal release behavior.

The Channel state-machine test replays saved regression seeds before generating
new operations. It checks the number of in-flight messages and the delivery
token for each one after every step, including requeue and checkpoint recovery.

The fuzz smoke matrix covers protocol, compression, storage records, channel
WAL/checkpoint replay, topic manifests, proxy HTTP metadata, and discovery
registry responses.

`./scripts/release-gate.sh` is the repeatable production gate. It runs format,
build, unit, clippy, Helm, fuzz and official-client compatibility checks;
`KODO_ACCEPTANCE=1 KODO_SOURCE_DIR=/path/to/kodo` additionally runs the pinned,
unmodified Kodo parser/admin replay and the 100 MiB Gateway acceptance;
`K8S_ACCEPTANCE=1` additionally requires the OrbStack context and runs base,
Console-management and multi-broker Kubernetes acceptances, including forced
Console restart after one owner of a multi-owner operation completes. The same
non-Kubernetes gate runs in GitHub Actions.

## Non-goals

RustQueue 0.12 does not provide message replication, backups, exactly-once
delivery, a global channel catalog, online data migration, cross-region
replication, reliable WebSocket replay/resume/ACK semantics, or Broker/PVC
lifecycle controls in Console.

# Changelog

All notable changes to RustQueue are documented in this file. Detailed per-release
notes live under [`docs/releases/`](docs/releases/).

## [Unreleased]

## [0.12.2] - 2026-12-29

### Fixed

- Archive completed Broker management operations before they leave the
  in-memory catalog. Retrying either ID of an adopted operation returns the
  same result, including after restart.
- Allow the configured number of reliable delivery attempts before moving
  a message to a DLQ. Isolate ambiguous new destinations and record their
  source so ordinary Topics ending in `.DLQ` keep their retry policy.
- Wake long polls when deferred messages become due. Respect explicit reader
  counts and keep small metadata caches from sealing a segment on every write.
- Match the managed HTTP Proxy body limit to the Broker and count distinct
  scheduling domains during scale-up. Preserve Broker readiness reasons in
  NSQ and Kodo stats while keeping `/ping` available during drain.
- Read all Kubernetes event pages and match resources by identity. Display
  configured Console intervals, unlock durations and histogram overflow.

### Configuration and upgrades

- Add optional Broker and Discovery tuning, a legacy DLQ naming mode and
  configurable Console and CLI response limits. Reject Kodo deployments
  that require unsupported Broker TLS negotiation or external NSQ AUTH.
- See the [0.12.2 release notes](docs/releases/v0.12.2.md) for CRD updates,
  archive storage and rollback limits.

## [0.12.1] - 2026-12-26

### Security
- **Broker HTTP/WebSocket TLS & auth enforcement.** Broker `:4151` now runs a
  dual-mode plaintext + TLS/mTLS listener when `security.tls` is configured,
  enforcing `security.tls.required` (`403 E_TLS_REQUIRED`) on client data-plane
  routes (`/pub`, `/mpub`, `/v1/ws/topics/{topic}`), authenticating HTTP
  publishes via `publish_token_file` or `auth_http_addresses`, failing closed
  on admin routes when external AUTH is enabled without `admin_token_file`,
  and gating `/stats` and `/v1/stats` behind `registry`/`console`/`admin`
  tokens when configured (while preserving open NSQ `/lookup`, `/topics`,
  `/channels`, and `/nodes` compatibility).
- **NSQ TCP session & compression hardening.** Revalidates `AUTH` TTL and
  revocation across `RDY`, pre-fetch, pre-delivery, and expiry timers; bounds
  unauthenticated pre-auth TCP sessions with `auth_timeout_ms`; rate-limits
  `NOP` floods (`256/s`); checks `E_AUTH_FIRST` and `IdentifyRequest::validate`
  before reading bodies or reserving publish budgets; and guards Deflate and
  Snappy streams against compression bombs (64:1 expansion ratio after 64 KiB
  grace window, 128 KiB Snappy framing chunk cap).
- **Discovery, Proxy & WebSocket hardening.** Enforces strict Broker broadcast
  validation and anti-hijack checks in Discovery, restricts producer HTTP proxy
  routes to an explicit allowlist (`POST /pub`, `/mpub`, `/topic/create`,
  `/channel/create`, `/channel/delete`) with origin-form path checks and
  bidirectional hop-by-hop header stripping, runs WebSocket authentication
  before topic/policy checks (eliminating topic existence oracles) with an
  isolated pre-auth browser pool, and adds `BoundedHttpListener` connection,
  header, and keep-alive idle timeouts across Broker, Proxy, and Discovery.
- **Console authentication & session security.** Adds fail-closed caller
  authentication (`console.auth.*` / `RUSTQUEUE_CONSOLE_AUTH_TOKEN_FILE`,
  optional read auth via `console.auth.requireForReads`), defaults Helm
  management deployments to requiring the cluster `console-token` unless a
  dedicated Secret or `console.auth.trustExternalProxy=true` is configured,
  rate-limits `/api/v1/management/unlock` (10/60s -> `429`), rejects session
  table overflow (`503`) instead of evicting active sessions, enforces
  `https://` `Origin` matching when `secureCookie=true`, handles HTTP/2 split
  `Cookie` headers, and sets `Cache-Control: no-store` on `/api/v1/*`.
- **Operator & deployment least privilege.** Reserves the `{name}-runtime`
  ServiceAccount strictly for Discovery (`automountServiceAccountToken: false`
  on Broker, Proxy, Kodo Gateway, and preflight Pods), composes
  `restrictIngress`, `metricsNamespaceSelector`, and Kodo allowed peers across
  NetworkPolicies without wildcard ingress rules, mounts only projected
  `registry-token` (keeping admin/console/cleanup tokens unmounted) on Kodo
  Gateways, excludes `deploy/dev-certs` in `.dockerignore`, binds local
  `docker-compose.yml` ports to `127.0.0.1`, and disables Console UI production
  sourcemaps.

### Fixed
- **Storage, Protocol & Telemetry.** Added CRC-verified `.rqidx` loading with
  automatic segment-scan fallback on corrupt sidecars (while keeping `scrub`
  fail-closed), unlinked `.rqidx` before truncation and swept orphaned sidecar
  and temp files on open, raised `MAX_INDEX_BYTES` to 4 GiB with non-isolating
  bounds validation, fixed `flock` `EINTR`/full-disk lock writes and `statvfs`
  `f_frsize == 0` fallback, eliminated Prometheus histogram bucket/count drift,
  hardened `allowed_origins` authority validation, constant-time token
  comparison, strict `Command::parse`, and checked frame encoders.
- **Queue & Broker correctness.** Rewound `next_position` on `Empty`/`Evict`
  when clearing `deferred_scan`, validated level-1 `LEGACY_MAX_RECORD_BYTES`
  pre-write and aligned `durable_message_read_limit()` with level-2
  `max_message_bytes`, pre-checked topic validity/capacity before spawning
  workers, preserved `WriteAck` messages during idle-channel deletion,
  validated dead-letter moves before writing `.outbox`, stopped burning
  volatile in-flight retry attempts across checkpoints, replaced unchecked
  deadline additions with checked arithmetic, pruned expired management fences,
  enforced post-lock deleted-topic guards, and preserved existing topic policy
  on idempotent `Create`.
- **Network, Proxy & Discovery resilience.** Added incremental 64 KiB publish
  body reads and Kodo gateway/stats memory bounds, graceful shutdown and
  transient `accept()` recovery across listeners, `RDY 0` delivery race fixes,
  concurrent Discovery polling with `quorum_or_common_sources` fallback, dynamic
  token file hot-reloading, separate TCP/HTTP TLS configs with optional client
  cert CN verification, explicit EndpointSlice `http` port matching, and IPv6
  address bracketing.
- **Operator, Console, CLI & UI.** Enforced strict Broker Pod identity and
  completed-maintenance drain fencing, classified only `Bound` PVCs as
  `Resizing`, introduced `preflight::Outcome::Partial` so pending Brokers do
  not block non-feature-upgrade repairs, eliminated redundant status patches
  and deletion reconcile loops, fixed recreating tombstoned topics after owner
  scale-down, validated non-empty `ca.crt` for mTLS, added `nullable: true` for
  `brokerSeccompProfilePath` in the CRD, parallelized drain resume and
  propagated preflight tolerations, kept draining scale-down PVCs out of
  `orphanedPvcs`, bounded `rustqueuectl` JSON responses at 16 MiB and expanded
  `doctor` ingress/Kodo checks, reduced Console snapshot payload duplication
  via `Arc<Snapshot>` and `stored_messages`, and added Console UI `TopicsPage`
  pagination, `ErrorBoundary`, NaN/safe-integer guards, object-array
  flattening, and 401/lock state synchronization.

### Changed
- **Dependency & supply-chain hardening.** Replaced deprecated `serde_yaml` /
  `unsafe-libyaml` (`RUSTSEC-2024-0449`) with `serde-saphyr`, upgraded
  `rustix`, `event-listener`, `quinn-proto`, and `quinn-udp` in `Cargo.lock`
  and `fuzz/Cargo.lock` (0 RustSec advisories, 0 `cargo-deny` license
  violations, 0 Trivy vulnerabilities), upgraded Console UI dependencies
  (`vite` 8.4.6, `vitest` 4.1.12, `dompurify` 3.5.2, `es-toolkit` 1.54.0,
  `nanoid` 3.3.20, `parse5` 8.1.1, `postcss` 8.5.35, `source-map-js` 1.3.0,
  `undici` 7.30.5; 0 Trivy prod+dev vulnerabilities), and pinned
  multi-architecture OCI base-image digests in `Dockerfile`,
  `Dockerfile.runtime`, and `Dockerfile.operator`.
- **Operations documentation.** Clarified the distinction between Broker
  readiness probes and an exact queue snapshot in `README.md` and
  `docs/operations/kubernetes.md`.

## [0.12.0] - 2026-12-12

### Added
- Root `LICENSE` (Apache-2.0), `SECURITY.md`, `CHANGELOG.md`, and the
  [1.0 compatibility and stability contract](docs/architecture/compatibility-v1.md).
- Graduated Kubernetes CRDs (`RustQueue`, `RustQueueTopic`, `RustQueueChannel`)
  to `rustqueue.io/v1` (storage version) while preserving `v1alpha1` as a served
  transitional compatibility version, plus automated CRD schema synchronization
  tests.
- Operator/CRD/Helm configuration for mandatory TCP TLS and mTLS
  (`clientTls.required`, `clientTls.requireClientCertificate`), external NSQ
  `AUTH` (`authHttpAddresses`), optional ingress `NetworkPolicy` peer
  restrictions, and core Broker tuning limits (`nodeDeliveryInflightMessages`,
  `entryCacheBytes`, `scrubBytesPerSecond`, `maxDeliveryAttempts`,
  `deadLetterSuffix`, `messageTimeoutMs`, `maxConnections`).
- Console security headers (`Content-Security-Policy`, `X-Frame-Options`,
  `X-Content-Type-Options`, `Referrer-Policy`) and opt-in `Secure` management
  session cookies (`console.secureCookie` / `RUSTQUEUE_CONSOLE_SECURE_COOKIE`)
  for HTTPS Ingress deployments, plus Console UI management flow unit tests.
- `rustqueuectl doctor` cluster diagnostic command (with `--json` output),
  bounded-memory rewrite of `tests/soak` for multi-day runs, prebuilt Grafana
  dashboard (`deploy/monitoring/grafana-dashboard.json`), expanded Prometheus
  alerting rules, and [disaster recovery runbook](docs/operations/disaster-recovery.md).
- Official multi-architecture (`linux/amd64`, `linux/arm64`) GHCR container
  image and OCI Helm chart publishing in CI, plus `cargo-deny`,
  scheduled deep fuzzing, and updated performance qualification workflows.

### Changed
- Removed unused `axum-server` workspace dependency and updated format-v7
  initialization error wording.
- Release builds, tests and benchmark comparisons use Rust 1.100.1.
  Source builds require at least Rust 1.89 for the updated Kubernetes client.
  The Operator uses the Kubernetes library's timestamp type and the Broker
  reads PEM files with Rustls' built-in parser.

### Fixed
- `rustqueue-bench` consumers complete the NSQ 1.3.0 shutdown handshake and
  report incomplete responses during shutdown.
- Fixed-rate `rustqueue-bench` publishers answer heartbeats while waiting for
  a batch and stop waiting at the end of the measurement or warmup window.
- `rustqueue-operator crd` emits the chart's dual-version RustQueue CRD,
  preserving upgrades from clusters with `v1alpha1` in `status.storedVersions`.
- The Operator validates all active Broker PVC requests before resizing any
  of them. An invalid shrink on a later ordinal no longer grows earlier PVCs.
- Multi-Broker acceptance now requires publishing to cover the approval
  generation's entire rollout and allows for the canary Pod's startup time.
- Helm upgrades that reuse 0.11.x values now let the v1 CRD supply missing
  settings instead of rendering invalid limits or failing on missing TLS fields.
- `rustqueuectl doctor` checks the observed generation, live Broker ordinals
  and matching Bound PVCs before reporting a healthy cluster.
- The soak ledger releases matched messages even if an earlier delivery is
  missing.
- Broker and Proxy Pods now allow five seconds for routing updates before
  shutdown to reduce refused connections and ambiguous HTTP publish outcomes
  during rolling replacements.
- OrbStack acceptance clients now wait for connectivity from their own Pod
  before starting, without retrying message publication. The default lookup
  tests allow for the client's polling cycle when Discovery replicas catch up
  at different times. The rollout ledger reuses HTTP connections and reports
  failed publish attempts.
- The Channel state-machine test now tracks revoked deliveries and restores
  gaps in the same order as Topic recovery. Both failing seeds are replayed
  on subsequent runs.
- Repaired workflow syntax and PR checks. Publication still requires a commit
  on `main`. See the [upgrade instructions](docs/releases/v0.12.0.md).

## [0.11.2]

- Queue recovery compaction, streamed Channel WAL recovery, checksum reuse on
  append, and in-process DLQ protection during compaction.
- Separate publish/consume readiness tracking during Broker drain, bounded
  upstream HTTP responses, and persisted management rollback error surfacing.
- See [`docs/releases/v0.11.2.md`](docs/releases/v0.11.2.md).

## [0.11.1]

- Fixed delivery under index/payload cache pressure, parent-directory sync for
  new Topics, TTL sweep cancellation preservation, and startup delivery-budget
  checks.
- Indexed delayed REQ deadlines so ready deliveries avoid scanning future REQs.
- See [`docs/releases/v0.11.1.md`](docs/releases/v0.11.1.md).

## [0.11.0]

- Added opt-in Linux `io_uring` storage backend (`storage.io_uring_enabled`) for
  concurrent payload reads and multi-Channel WAL data syncs, plus zero-copy
  buffer reuse for large isolated bodies.
- See [`docs/releases/v0.11.0.md`](docs/releases/v0.11.0.md).

## [0.10.1]

- Fixed queue memory and recovery edge cases, NSQ heartbeat timing, completed
  recovery status, TLS CLI startup, and producer-proxy rollout continuity.
- See [`docs/releases/v0.10.1.md`](docs/releases/v0.10.1.md).

## [0.10.0]

- Added opt-in best-effort WebSocket live subscriptions (`rustqueue.live.v1`,
  24-byte `RQW1` binary frame) for existing `TTL_DISCARD` Topics.
- See [`docs/releases/v0.10.0.md`](docs/releases/v0.10.0.md).

## [0.9.0]

- Added Topic-scoped `TTL_DISCARD` expiration policy alongside default
  `RELIABLE` delivery semantics.
- See [`docs/releases/v0.9.0.md`](docs/releases/v0.9.0.md).

## [0.8.4]

- Improved durable Channel acknowledgement performance by releasing the Topic
  state lock across WAL fsync and eliminating per-message allocations.
- See [`docs/releases/v0.8.4.md`](docs/releases/v0.8.4.md).

## [0.8.3]

- Replaced linear in-flight timeout scans with ordered deadline indexes and
  added node-wide in-flight message slot budgeting.
- See [`docs/releases/v0.8.3.md`](docs/releases/v0.8.3.md).

## [0.8.2]

- Aligned unrouted no-Channel retention with NSQ, hardened direct Broker paths,
  and fixed premature Channel group commits.
- See [`docs/releases/v0.8.2.md`](docs/releases/v0.8.2.md).

## [0.8.1]

- Fixed benchmark delivery accounting and hardened queue, storage, auth, proxy,
  and control-plane edge cases.
- See [`docs/releases/v0.8.1.md`](docs/releases/v0.8.1.md).

## [0.8.0]

- Added default-off Kodo compatibility profile (publish Gateways, 100 MiB
  single-message ceiling, atomic Discovery cutover, producer-restart fence).

## [0.7.0] - [0.7.2]

- Replaced v6 Raft federation with the format-v7 Kubernetes-native
  share-nothing architecture (`rustqueued`, `rustqueue-discovery`,
  `rustqueue-proxy`, `rustqueue-operator`, `rustqueue-console`, `rustqueuectl`).

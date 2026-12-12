# Changelog

All notable changes to RustQueue are documented in this file. Detailed per-release
notes live under [`docs/releases/`](docs/releases/).

## [Unreleased]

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

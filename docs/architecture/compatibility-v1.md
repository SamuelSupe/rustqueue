# RustQueue 1.0 Compatibility and Stability Contract

- RustQueue 0.12.0 establishes the compatibility baseline for 1.0.
- Data format `v7` supports append-only feature levels.
- The Kubernetes API serves `rustqueue.io/v1` and transitional `v1alpha1` resources.

This document defines what RustQueue guarantees across `1.x` releases and what
remains explicitly opt-in or experimental.

## 1. Semantic Versioning Scope

RustQueue follows [Semantic Versioning 2.0.0](https://semver.org/) for external
operational and protocol contracts starting at `1.0.0`:

- **Patch releases (`1.x.Y`)**: bug fixes, security fixes, and performance
  improvements with zero breaking changes to storage, wire protocols, CRDs,
  configuration, metrics, or CLI flags.
- **Minor releases (`1.X.0`)**: backward-compatible additions (new optional CRD
  fields, new optional config keys, new metrics, new HTTP fields, or new
  append-only v7 storage feature levels).
- **Major releases (`2.0.0`)**: required for any removal of deprecated `1.x`
  APIs, incompatible storage format bumps, or breaking behavioral changes.

## 2. Stability Matrix

| Surface | Stability in 1.x | Compatibility Guarantee |
| --- | --- | --- |
| **NSQ V2 TCP & HTTP compat** | Stable | Core NSQ V2 commands (`IDENTIFY`, `AUTH`, `SUB`, `PUB`, `MPUB`, `DPUB`, `RDY`, `FIN`, `REQ`, `TOUCH`, `NOP`, `CLS`), lookup endpoints, standard stats fields, TLS/mTLS, Snappy, Deflate. |
| **Storage format v7** | Stable | On-disk format `v7` is preserved across all `1.x`. New record kinds require an explicit two-step rollout (`storageFeatureLevel`) protected by `/data/COMPATIBILITY` rollback fences. |
| **Kubernetes CRDs (`rustqueue.io/v1`)** | Stable | `RustQueue`, `RustQueueTopic`, and `RustQueueChannel` use `v1` as the storage version. Existing fields are never removed or given incompatible meanings within `v1`. `v1alpha1` remains served during the `0.12.x`–`1.0.x` transition window using the identical structural schema and is scheduled for removal no earlier than `1.2.0`. |
| **Native Broker HTTP (`/v1/*`)** | Stable | Additive JSON evolution only; clients must ignore unknown fields. Error codes in `ApiError.message` remain stable. |
| **WebSocket TTL Live (`rustqueue.live.v1`)** | Stable (opt-in) | 24-byte `RQW1` binary frame layout, text control envelope (`auth_required`, `auth`, `ready`, `error`), and documented `E_*` codes are stable across `1.x`. |
| **Configuration (`rustqueue.toml` & `RUSTQUEUE_*`)** | Stable | Existing keys and environment variables keep their meaning and defaults. New keys always default to preserving previous behavior. |
| **Prometheus metrics** | Stable | Existing metric names, types, and label names are stable. Cardinality remains aggregate-only by default. |
| **`rustqueuectl` CLI** | Stable | Existing subcommands, flags, and non-zero exit behavior are preserved. Human-readable table formatting may add columns; automation should consume JSON output (`status`, `doctor --json`, `stats`). |
| **Helm Chart (`deploy/helm/rustqueue`)** | Stable | Existing values keys remain compatible within `1.x` minor updates. Deprecated keys are documented at least one minor release before removal in `2.0`. |
| **Kodo compatibility profile** | Stable (opt-in) | Default-off profile preserved under `spec.kodoCompatibility`. Automatic Kodo cleanup remains hard-disabled unless a cluster-wide atomic deletion transaction is introduced in a future minor release. |
| **Linux `io_uring` storage backend** | Experimental / Opt-in | Disabled by default (`io_uring_enabled = false`). Does not alter disk format or durability contracts, so toggling it off and restarting always returns to portable I/O. Performance characteristics depend on kernel, storage, and workload; not recommended as a blanket default without local A/B validation. |
| **Internal Rust crates (`rustqueue-*`)** | Unstable / Internal | Workspace crates are internal implementation modules of the RustQueue binaries, not a SemVer-governed Rust library API. |

## 3. Supported Upgrade Paths and Version Skew

- **Online rolling upgrades**: Supported across adjacent minor releases (`N -> N+1`,
  e.g., `0.11.2 -> 0.12.0 -> 1.0.0`, and `1.x -> 1.(x+1)`). Jumping multiple
  minor versions should step through intermediate minor releases when storage
  feature levels or CRD schemas change.
- **CRD upgrade ordering**: Always apply the release CRDs (`kubectl apply -f
  deploy/helm/rustqueue/crds`) and wait for `Established` before running
  `helm upgrade` or rolling the Operator.
- **Component skew during rollout**: Operator, Broker, Discovery, Proxy, and
  Console are designed to interoperate across one minor version during a rolling
  upgrade. Operator capability preflight blocks incompatible Broker replacements
  before a PVC is touched.
- **Rollback**: Rolling back to an earlier image is supported as long as every
  PVC's `/data/COMPATIBILITY` `minimum_reader_feature_level` is satisfied by the
  target binary. Once `storageFeatureLevel` is raised, rollback below that fence
  is intentionally blocked.

## 4. Transport Security Boundary

- **NSQ TCP client plane**: Supports optional or mandatory TLS and mTLS
  (`clientTlsSecretName`, `clientTls.required`,
  `clientTls.requireClientCertificate`) plus optional external NSQ `AUTH`
  (`authHttpAddresses`).
- **HTTP, WebSocket, and internal control plane**: Served over plain HTTP inside
  the Kubernetes cluster and protected by scoped bearer tokens, RBAC, and
  `NetworkPolicy`. When exposing HTTP, WebSocket (`wss://`), or Console beyond
  the cluster network, terminate TLS at an Ingress, Gateway, VPN, or service
  mesh. RustQueue does not embed an internal CA or automated PKI.

## 5. Deprecation Policy

- Deprecated CRD fields, Helm values, config keys, or metrics are announced in
  release notes and `CHANGELOG.md`, emit startup or reconciliation warnings where
  practical, and remain functional for at least **two minor releases** (or until
  the next major release for `1.x` stable surfaces).
- Removal of `v1alpha1` CRD serving will occur only after `v1` has been the
  storage version for at least two minor releases and after verifying no stored
  objects remain on `v1alpha1`.

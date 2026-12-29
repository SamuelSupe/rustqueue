# RustQueue Console

RustQueue Console is an observation surface for one `RustQueue` object in one
Kubernetes namespace. The Helm chart enables one Console Deployment and one
ClusterIP Service by default. Topic and Channel management is a separate,
default-off capability.

## Data and security boundary

The browser only talks to `rustqueue-console`. It never receives Kubernetes
credentials or broker tokens. The backend uses a namespace-scoped ServiceAccount
to read:

- the selected RustQueue CR;
- broker Pods and PVCs;
- related Kubernetes Events.

The backend mounts `console-token` and calls each broker's `GET /v1/observe`
endpoint. The endpoint contains health, counters, latency histograms, topic and
channel metadata, disk state and compatibility metadata. It does not contain a
message body or an API capable of reading one. The console token is distinct
from `admin-token` and cannot authorize drain, scrub, upgrade or the
NSQ-compatible management endpoints. The browser never receives this token.

Console does not read container logs or Kubernetes Secrets. It also has no
built-in user login. The Service remains `ClusterIP`; apply authentication at
your existing VPN, SSO or Ingress boundary if users access it outside the
cluster network.

## Pages

- Overview: readiness, live rates, backlog, disk, anomalies and current work.
- Brokers: Pod, PVC, image, version, capability, connections and disk state.
- Topics: owners, channels, depth, in-flight, deferred and ACK gap state, plus
  optional native Topic/Channel management.
- Storage: capacity, watermarks, segments, critical latency, scrub and GC.
- Operations: Conditions, current operation, history and Kubernetes Events.
- Configuration: the effective RustQueue CR spec, excluding all Secrets.

Operations reads all pages of namespace Events and keeps the 100 most recent
matches for the selected RustQueue, its current Pods, their direct owners and
the broker PVCs. It matches kind and name, checking the UID when available.
Events for a replaced Pod with a different UID are excluded. A repeated Event
uses the series' last observation time and count when supplied.

The interface follows the browser language and operating-system theme on first
use. Both can be overridden from the header and are stored locally in the
browser. Chinese and English are supported.

Below the 1056px desktop breakpoint, navigation starts closed and the header
menu button opens it. Selecting a page, clicking the overlay or pressing Escape
inside navigation closes it so the page can use the full viewport width.

## Live trends

By default the backend polls a lightweight runtime/revision head every two
seconds and retains 15 minutes of samples in a bounded in-memory buffer. The full
Topic/Channel catalog is cached and refreshed on revision, Pod or management
fence changes, plus a 30-second fallback. There is no Prometheus dependency.
The buffer resets on Console Pod restart and rate calculation resets whenever
the observed broker membership changes.

```yaml
console:
  enabled: true
  pollIntervalSeconds: 2
  catalogRefreshIntervalSeconds: 30
  historyMinutes: 15
```

The poll interval must be 1 to 5 seconds. Catalog refresh must be between the
poll interval and 300 seconds. The history window must be 1 to 60 minutes.
The browser uses the poll interval and history window reported by the backend.
Storage P95 uses the broker histogram's finite bucket bounds. An overflow bucket
is shown as greater than the last bound (for example, `> 10.00 s`).

## Broker connections and large catalogs

Console and `rustqueuectl stats` read the full topic and channel catalog from
each broker. The per-broker JSON limit defaults to 32 MiB (33,554,432 bytes)
and accepts 1–256 MiB in bytes. It also applies to `rustqueuectl scrub`
responses. Set the client values to match your deployment.

| Helm Console value | Environment variable | CLI option | Default |
| --- | --- | --- | --- |
| `console.maxBrokerResponseBytes` | `RUSTQUEUE_MAX_BROKER_RESPONSE_BYTES` | `--max-broker-response-bytes` | `33554432` |
| `console.brokerHttpPort` | `RUSTQUEUE_BROKER_HTTP_PORT` | `--broker-http-port` | `4151` |
| `console.discoveryHttpPort` | `RUSTQUEUE_DISCOVERY_HTTP_PORT` | Console only | `4161` |

Changing the client ports does not change the ports on the broker or Discovery
Service. CLI flags precede the command, for example
`rustqueuectl --namespace rustqueue --max-broker-response-bytes 67108864 stats`.

An oversized response fails the affected broker request. Console marks the
snapshot incomplete and defers management operations until all brokers are
observable. The CLI prints successful responses and exits with an error if
any broker failed. Larger limits reduce the number of simultaneous catalog
reads to bound response buffering. Size the Console memory limit for the
response bodies, decoded catalogs, cached observations and snapshot together.

## Topic and Channel management

Management is Kubernetes-only and remains disabled unless explicitly enabled:

```sh
helm upgrade rustqueue deploy/helm/rustqueue \
  --namespace rustqueue \
  --set console.management.enabled=true
```

Enabling it activates the Console write routes, the broker's narrow native
management routes and namespace-scoped RBAC for `RustQueueTopic`,
`RustQueueChannel` and audit Events. Standalone Console deployments remain
read-only. On an existing cluster this changes broker configuration and follows
the normal drain-aware rollout. A one-broker cluster cannot perform that rollout
safely, so enable management on its initial install or add a second broker first.

The ClusterIP network boundary is the user authentication boundary. Management
starts locked in the browser. An operator must type the exact
`namespace/queue` value to unlock it. The duration defaults to 30 minutes and
can be set to 60–1800 seconds with `console.management.unlockSeconds`.
Refreshes do not extend the session. Every mutation also requires same-origin JSON, an HttpOnly session
cookie, a CSRF token and a one-time 60-second action token bound to the resource
UID, resource version, action and current owners. When Console is served behind
an HTTPS Ingress, Gateway, or VPN proxy, enable `--set console.secureCookie=true`
(`RUSTQUEUE_CONSOLE_SECURE_COOKIE=true`) so the management cookie carries the
`Secure` attribute. Console also emits `Content-Security-Policy`,
`X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff`, and
`Referrer-Policy: no-referrer` headers on all responses.

Durable Topics and Channels support create, pause, unpause, empty and delete.
Topic creation also selects `RELIABLE` (the default) or `TTL_DISCARD` with a
positive TTL in seconds. Existing Topics expose a **Configure TTL** action.
Enabling or shortening TTL previews the current stored/deferred/in-flight
impact and requires the exact Topic name because old backlog may expire
immediately. Extending or disabling TTL affects only content that has not
already expired. Policy changes are blocked while multiple owners are visible.
Ephemeral Channels are observation-only. Empty and delete show an impact
preview and require the exact resource name. Deletion first persists a
tombstone, then synchronizes the fence to all brokers before removing data.
The default tombstone lifetime is 10 minutes and can be changed with
`console.management.tombstoneSeconds`.
Explicitly recreating a deleted Topic applies the newly selected delivery mode
and TTL. Choosing `RELIABLE` clears the previous TTL.

The Console selects a healthy, non-maintenance, disk-eligible broker for new
Topics. A mutation first persists an operation ID and owner progress in the
control CRD, then the reconciler applies one owner at a time. A Console restart
continues at the first unfinished owner, and the broker durably deduplicates a
replayed operation ID. During a visible multi-owner migration, empty and delete
fail closed. Registry outages, stale CRDs and unhealthy owners are retried;
non-retryable state drift is shown as `FAILED` and can be resumed with the UI
Retry action without repeating owners already recorded as complete.

Successful and failed actions are written to structured Console logs and
Kubernetes Events. The audit record includes source IP, user agent, action and
result; it never includes a message body or broker token.

## Access

For local inspection:

```sh
kubectl -n rustqueue port-forward svc/rustqueue-console 4180:4180
```

Then open `http://127.0.0.1:4180`. To disable the component:

```sh
helm upgrade rustqueue deploy/helm/rustqueue \
  --namespace rustqueue \
  --set console.enabled=false
```

# RustQueue Disaster Recovery and Incident Runbook

This runbook covers step-by-step recovery procedures for high-severity incidents
in a Kubernetes-native RustQueue v7 share-nothing deployment.

> **Architectural reminder**: Each Broker owns one retained `ReadWriteOnce` PVC.
> There is no inter-Broker message replication. Never delete a Broker PVC unless
> you explicitly accept permanent loss of the unconsumed messages stored on that
> volume.

## 1. Quick Triage (`rustqueuectl doctor`)

Start every incident by collecting cluster health and active conditions:

```sh
rustqueuectl -n rustqueue --name rustqueue doctor
rustqueuectl -n rustqueue --name rustqueue status
rustqueuectl -n rustqueue --name rustqueue brokers
kubectl -n rustqueue get pvc -l app.kubernetes.io/instance=rustqueue
kubectl -n rustqueue get events --sort-by=.lastTimestamp | tail -n 30
```

For machine-readable snapshots (e.g., attaching to an incident ticket):

```sh
rustqueuectl -n rustqueue --name rustqueue doctor --json
```

`doctor` exits nonzero if a check fails. It checks that the Operator has
observed the current generation and that each desired ordinal has a Ready Pod
and a Bound `data-<queue>-<ordinal>` PVC. Terminating objects do not count.
An unused retained PVC cannot satisfy another ordinal's check. Warnings alone,
including a StorageClass without online expansion, do not fail the command.

---

## 2. Storage Error / Isolated Broker (`RustQueueStorageErrors` / `E_STORAGE`)

When a Broker encounters an I/O, `fsync`, or checksum error at runtime, it
isolates the storage handle fail-closed, withdraws readiness, and exits so
Kubernetes can restart it cleanly.

### Diagnosis

1. Inspect the previous container logs on the affected Broker ordinal (e.g.
   `rustqueue-2`):
   ```sh
   kubectl -n rustqueue logs rustqueue-2 --previous --tail=200
   kubectl -n rustqueue logs rustqueue-2 --tail=200
   ```
2. Distinguish between:
   - **Tail short write / crash recovery**: Broker automatically truncates the
     incomplete tail record on startup, recovers, and returns to `Ready`. Run a
     follow-up scrub once healthy:
     ```sh
     rustqueuectl -n rustqueue scrub
     ```
   - **Middle-segment checksum corruption or underlying block-device failure**:
     Startup fails closed with an integrity error naming the affected Topic and
     segment file (`CrashLoopBackOff`).

### Remediation for Persistent Disk / Middle-Segment Corruption

1. **Preserve evidence first**: Snapshot the underlying PVC volume via your
   CSI `VolumeSnapshot` or cloud storage snapshot mechanism before mutating
   anything.
2. **Isolate the node** if kernel/CSI I/O errors appear in node `dmesg`:
   ```sh
   kubectl cordon <node-name>
   ```
3. **If the PVC volume is healthy on another node** (network-attached block
   storage such as EBS/PD/Ceph), deleting the Pod reschedules it onto another
   eligible node with the same PVC intact.
4. **If the underlying PVC itself is permanently corrupted or lost**, proceed to
   Section 3.

---

## 3. Permanent Single-Broker PVC Loss / Unrecoverable Volume

Because RustQueue is share-nothing, losing one Broker's PVC permanently loses
only the unconsumed messages stored on that ordinal. Remaining Brokers continue
publishing and delivering uninterrupted.

### Recovery Procedure

1. **Confirm the PVC is unrecoverable** and record which ordinal is affected
   (e.g., `rustqueue-2` / `data-rustqueue-2`).
2. **Verify producers and consumers are unaffected on healthy Brokers**:
   - Proxy automatically excludes unready Brokers from new publishes.
   - Discovery removes unready Brokers from `/lookup` after the 5-second stale
     window.
3. **Recreate the ordinal with a fresh PVC** (explicitly accepting loss of the
   damaged PVC's remaining backlog):
   ```sh
   # Remove the broken Pod and PVC for ordinal N.
   # StatefulSet will immediately provision a fresh PVC and start a clean Broker.
   kubectl -n rustqueue delete pod rustqueue-2 --wait=false
   kubectl -n rustqueue delete pvc data-rustqueue-2
   ```
   > If the PVC is stuck in `Terminating` because of `kubernetes.io/pvc-protection`,
   > wait until the Pod terminates (or force-delete the stuck Pod if its node is
   > permanently dead: `kubectl -n rustqueue delete pod rustqueue-2 --grace-period=0 --force`).
4. **Verify replacement**:
   ```sh
   kubectl -n rustqueue rollout status statefulset/rustqueue --timeout=5m
   rustqueuectl -n rustqueue doctor
   ```
   Wait until the recreated ordinal passes `/v1/health`, re-registers with
   Discovery, and appears in Proxy publish backends.

---

## 4. Disk Pressure & Protective Eviction (`RustQueueBrokerDiskPressure`)

At `diskHighWatermarkPercent` (default 85%) or below `minFreeBytes` (default
10 GiB), the Broker stops accepting publishes (`429` / `E_THROTTLED`) while
keeping consumption and `FIN` active so consumers can drain the backlog.

### Immediate Response

1. **Grow the PVCs online** (requires `allowVolumeExpansion: true` on the
   `StorageClass`):
   ```sh
   rustqueuectl -n rustqueue storage 200Gi
   kubectl -n rustqueue get rustqueue rustqueue -o jsonpath='{.status.conditions}' | jq .
   ```
2. **Identify stalled or abandoned durable Channels** preventing segment GC:
   - Open RustQueue Console → **Topics** / **Storage**, or run:
     ```sh
     rustqueuectl -n rustqueue stats
     ```
   - Restore crashed consumers, or if an abandoned Channel is intentionally no
     longer needed, delete/empty it via Console management (with impact preview)
     or the authenticated Broker admin API.
3. **If `RustQueueProtectiveEviction` fired**:
   - Messages were intentionally dropped from the oldest immutable segments to
     preserve disk operability.
   - Inspect structured audit entries under `/data/audit/` and Broker logs for
     the exact evicted segment/position range and affected Channels.

---

## 5. Stuck Rollout, Canary Wait, or Rollback Fence

### Symptoms
- `rustqueuectl doctor` reports `current_operation` in `TimedOut`, `Blocked`,
  `Failed`, or `AwaitingCanaryApproval`.
- `Ready=False` or `UpgradeReady=False` on the `RustQueue` resource.

### Procedures

1. **Canary waiting for approval**:
   ```sh
   rustqueuectl -n rustqueue rollout approve
   ```
2. **Stalled rollout after transient issue**:
   ```sh
   rustqueuectl -n rustqueue rollout retry
   ```
3. **Emergency rollback to previous image**:
   ```sh
   rustqueuectl -n rustqueue rollout rollback ghcr.io/samuelsupe/rustqueue:<previous-tag>
   ```
   > **Rollback fence**: If `activeStorageFeatureLevel` has already been raised
   > beyond what `<previous-tag>` can read, preflight intentionally blocks the
   > rollback before touching any PVC. Recover by rolling forward to a fixed
   > reader-capable image (`rustqueuectl -n rustqueue rollout forward`).
4. **Storage expansion blocked (`StorageBlocked`)**:
   - Verify the target `storageSize` is strictly larger than every existing PVC
     and that the `StorageClass` has `allowVolumeExpansion: true`.

---

## 6. Orphaned PVC Cleanup After Scale-Down

Scale-down drains the highest ordinal to zero depth and retains its PVC in
`status.orphanedPvcs`. RustQueue never deletes retained PVCs automatically.

1. Confirm the cluster has stabilized at the lower replica count:
   ```sh
   rustqueuectl -n rustqueue doctor
   ```
2. Verify the PVC listed in `status.orphanedPvcs` is no longer mounted by any
   Pod:
   ```sh
   kubectl -n rustqueue get pods -o wide
   kubectl -n rustqueue get pvc <orphaned-pvc-name>
   ```
3. Delete the orphaned PVC only after confirming its data is no longer needed:
   ```sh
   kubectl -n rustqueue delete pvc <orphaned-pvc-name>
   ```

---

## Upgrade to 0.12.0

For 0.11.x clusters, use the 0.12.0 source bundle and CLI. The new CRDs serve
both `v1` and `v1alpha1` with the same schema. The Operator needs at least two
Ready Brokers for a rolling replacement. Plan a maintenance window for a
single-Broker deployment.

1. **Apply updated CRDs first** (Helm does not upgrade existing CRDs):
   ```sh
   kubectl apply -f deploy/helm/rustqueue/crds
   kubectl wait --for=condition=Established \
     crd/rustqueues.rustqueue.io \
     crd/rustqueuetopics.rustqueue.io \
     crd/rustqueuechannels.rustqueue.io \
     --timeout=60s
   ```
2. **Verify pre-upgrade health**:
   ```sh
   rustqueuectl -n rustqueue doctor
   ```
3. **Upgrade the Helm release** using Helm 3.17.3 or a compatible version.
   Merge the saved overrides with the new chart defaults so new fields such
   as `queue.clientTls` are populated. Review image overrides and use a
   digest-pinned runtime image for Kodo deployments.
   ```sh
   helm upgrade rustqueue deploy/helm/rustqueue \
     --namespace rustqueue --skip-crds --reset-then-reuse-values \
     --set operator.image.repository=ghcr.io/samuelsupe/rustqueue-operator \
     --set-string operator.image.tag=0.12.0 \
     --set queue.image=ghcr.io/samuelsupe/rustqueue:0.12.0 \
     --set queue.rollout.requireCanaryApproval=true
   ```
4. **Verify the canary Broker**, then approve the remainder of the fleet:
   ```sh
   rustqueuectl -n rustqueue brokers
   rustqueuectl -n rustqueue rollout approve
   ```
5. **Re-save any GitOps manifests** that still declare `apiVersion:
   rustqueue.io/v1alpha1` to `apiVersion: rustqueue.io/v1`.

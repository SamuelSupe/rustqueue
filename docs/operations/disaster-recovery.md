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
     Startup can fail with an integrity error. An indexed cold segment may
     instead fail on a payload read or during scrub. Preserve the Topic and
     segment names from the logs.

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

Each PVC holds its ordinal's retained messages and Channel state. No other
Broker can supply those records. Healthy Brokers can still serve traffic,
but clients may need to reconnect or retry while routes converge.

### Recovery Procedure

1. **Confirm the PVC is unrecoverable** and record which ordinal is affected
   (e.g., `rustqueue-2` / `data-rustqueue-2`).
2. **Verify producers and consumers are unaffected on healthy Brokers**:
   - Proxy automatically excludes unready Brokers from new publishes.
   - Discovery removes unready Brokers from `/lookup` after the 5-second stale
     window.
3. **Recover the named claim**. Fence the failed writer and confirm the old
   volume is detached before allowing a replacement to mount it. Coordinate
   with the storage administrator to restore the same claim from a verified
   snapshot if available. Reconcile any deliveries since that snapshot.
   Provision an empty replacement only after explicitly accepting the loss of
   the ordinal's retained data. The StatefulSet recreates missing Pods, so
   deleting a Pod alone cannot keep the claim unused. Do not bypass PVC
   protection or force a second writer onto the volume.
4. **Verify replacement** once the claim and Pod exist. Broker StatefulSets
   use `OnDelete`, so wait on the PVC, Pod and queue directly:
   ```sh
   kubectl -n rustqueue wait --for=jsonpath='{.status.phase}'=Bound pvc/data-rustqueue-2 --timeout=5m
   kubectl -n rustqueue wait --for=condition=Ready pod/rustqueue-2 --timeout=5m
   kubectl -n rustqueue wait --for=condition=Ready rustqueue/rustqueue --timeout=5m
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
   - Inspect the intent under `/data/audit/` for the Topic, segment, message
     count and position range. Check Broker logs and Channel state for the
     actual impact. An intent is written before the segment is removed.

---

## 5. Stuck Rollout, Canary Wait, or Rollback Fence

### Symptoms
- `rustqueuectl doctor` reports `current_operation` in `Blocked`, `Failed`
  (including a rollout timeout), or `AwaitingCanaryApproval`.
- `Ready=False` or `Upgradeable=False` on the `RustQueue` resource.

### Procedures

1. **Canary waiting for approval**:
   ```sh
   rustqueuectl -n rustqueue rollout approve
   ```
2. **Stalled rollout after transient issue**:
   ```sh
   rustqueuectl -n rustqueue rollout retry
   ```
3. **Emergency rollback to a previous image**. Set `PREVIOUS_IMAGE` to the
   full reference of a verified image available to the cluster. Use the
   original registry for releases that predate GHCR publishing.
   ```sh
   rustqueuectl -n rustqueue rollout rollback "${PREVIOUS_IMAGE:?set the previous runtime image}"
   ```
   > **Rollback fence**: If `activeStorageFeatureLevel` has already been raised
   > beyond what the previous image can read, preflight intentionally blocks the
   > rollback before replacing a Broker. Verify `spec.image` points to a
   > compatible reader, then clear the rollback override with
   > `rustqueuectl -n rustqueue rollout forward`.
4. **Storage expansion blocked (`StorageBlocked`)**:
   - Compare `spec.storageSize` with the **requests** on every active Broker
     PVC. The target must be at least the largest request, even if the reported
     capacity is still smaller. Confirm that the StorageClass matches and
     permits expansion before retrying. Check each PVC after an API error,
     since individual expansion requests can succeed before a later one fails.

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
   printf 'Retained PVC name: '
   read -r claim
   kubectl -n rustqueue get rustqueue rustqueue -o json | jq -e --arg pvc "$claim" \
     '(.status.orphanedPvcs // []) | index($pvc) != null'
   kubectl -n rustqueue describe pvc "$claim"
   kubectl -n rustqueue get pods -o json | jq -r --arg pvc "$claim" \
     '.items[] | select(any(.spec.volumes[]?; .persistentVolumeClaim.claimName == $pvc)) | .metadata.name'
   ```
   If any check fails or the last command prints a Pod name, stop. Check for
   concurrent scale-up or restoration before proceeding.
3. Delete the orphaned PVC only after confirming its data is no longer needed:
   ```sh
   kubectl -n rustqueue delete pvc "$claim"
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

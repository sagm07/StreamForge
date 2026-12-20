# Distributed Systems Guarantees

## Consistency Model

StreamForge is a **CP system** (consistency over availability). When the cluster cannot establish a safe leadership decision, it rejects writes rather than risk split-brain or data loss.

### What StreamForge Guarantees

| Guarantee | Mechanism |
|-----------|-----------|
| No split-brain | Majority quorum election, single vote per term, controller steps down on quorum loss |
| No stale-term commands | Term fencing on heartbeats and partition operations |
| No divergent committed data | High watermark; only data replicated to all ISR members is visible to consumers |
| No silent data corruption | CRC32 per record, validated on every read |
| Monotonic offsets | Append-only log with strict offset sequencing |
| Leader epoch correctness | Epoch-based truncation prevents divergent suffixes after leader change |
| Persistent election state | Term and vote survive broker restarts |

### What StreamForge Does Not Guarantee

| Non-guarantee | Explanation |
|---------------|-------------|
| Exactly-once delivery | Not implemented. Producers may retry and create duplicates. Consumers may re-read on restart. |
| Availability during minority partition | CP choice: writes are rejected when < 2 of 3 brokers are reachable |
| Zero-downtime failover | Failover takes multiple heartbeat cycles (3 × 100ms minimum for miss detection) |
| Transaction support | No multi-partition atomic writes |
| Message ordering across partitions | Ordering is per-partition only |

## Failure Scenarios and Behavior

### Single Broker Failure

| Scenario | Behavior |
|----------|----------|
| Follower dies | ISR shrinks. Writes continue. HW may stall until ISR catches up. |
| Leader dies (non-controller) | Controller detects after 3 missed heartbeats, elects new leader from ISR, bumps epoch. |
| Controller dies | Remaining brokers timeout, start election, new controller elected in 2-broker majority. |

### Network Partition

| Scenario | Behavior |
|----------|----------|
| Controller isolated | Controller detects quorum loss → steps down. Majority side elects new controller. |
| Follower isolated | Controller shrinks ISR for that follower. Writes continue on majority. |
| Symmetric split (1-1-1) | No majority possible. All brokers become followers. Writes rejected. |

### Recovery After Failure

1. Restarted broker loads persisted term and vote (no regression).
2. Receives heartbeat from current controller → updates metadata.
3. `ReplicaFetcher` detects epoch change → queries `OffsetForLeaderEpoch`.
4. Truncates divergent suffix if needed.
5. Resumes fetching from leader, gradually re-enters ISR.

## Replication Guarantees

### High Watermark Semantics

- **Producers** receive acknowledgment after local append (acks=1 equivalent).
- **Consumers** only read up to the high watermark (committed data).
- **HW advances** when all ISR replicas have fetched up to that offset.
- **HW never regresses** (`Math.max(currentHw, newHw)`).

### ISR Semantics

- A replica is in-sync if its fetch offset ≥ LEO **or** its last fetch was within 10 seconds.
- ISR shrinks when: (a) broker is unreachable, or (b) replica lag exceeds threshold.
- ISR can grow when a formerly lagging replica catches up (not yet fully automated).

### Data Loss Window

With the current acks=1 behavior, there is a data loss window between a produce acknowledgment and ISR replication:
- If the leader fails after acknowledging but before followers replicate, those records are lost.
- An acks=all mode is architecturally supported (check `NOT_ENOUGH_REPLICAS` error code) but not yet wired into the produce path.

## Consistency Invariants

These invariants are enforced by the implementation and verified by tests:

1. **At most one controller per term**: Majority quorum + single vote per term.
2. **Terms are monotonic**: `advanceTerm()` rejects regression. Persisted to disk.
3. **Leader epoch is monotonic per partition**: `electNewLeader()` always increments.
4. **Offsets are monotonic**: `CommitLog.append()` assigns sequentially.
5. **HW ≤ LEO on leader**: By construction in `advanceHighWatermark()`.
6. **HW ≤ min(ISR fetch offsets)**: HW is computed as `min(fetchOffset)` across ISR.
7. **Checkpoint ≤ last committed offset**: Updated after successful append/truncation.
8. **No writes without controller**: `requireController()` gate on PRODUCE and CREATE_TOPIC.

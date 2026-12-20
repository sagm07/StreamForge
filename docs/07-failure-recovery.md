# Failure Handling and Recovery

## Failure Detection

### Heartbeat-Based Detection

The controller sends heartbeats every `heartbeatIntervalMs` (default 100ms). Each peer maintains a `peerMissCount`:

```
Success → peerMissCount[peer] = 0
Failure → peerMissCount[peer]++
Unreachable when peerMissCount[peer] >= UNREACHABLE_THRESHOLD (3)
```

Minimum detection time: 3 × 100ms = 300ms.

### Quorum Loss Detection

After each heartbeat round:
```
if (reachablePeers + 1 < quorumSize) → controller steps down
```

The controller does not wait for miss threshold on quorum — it evaluates reachability after the full round.

## Recovery Procedures

### Broker Restart Recovery

1. **Election state loaded**: `ElectionState` reads `(term, votedFor)` from disk. Corrupt or missing file → term 0, no vote.
2. **CommitLog recovery**: Each partition's `RecoveryCheckpoint` provides the last known-good offset. The log scans forward, validating CRC32, and truncates corrupt trailing records.
3. **Cluster rejoin**: Broker starts as FOLLOWER, receives heartbeat from controller → applies current metadata.
4. **Replication catch-up**: `ReplicaFetcher` resumes from persisted fetch offset or local LEO.

### Leader Failover Recovery

1. Controller detects leader unreachable (3 consecutive heartbeat misses).
2. `handleUnreachableBrokers()`:
   - For partitions led by dead broker: elect new leader from ISR (excluding unreachable), bump epoch, fire `epochChangeListener`.
   - For partitions where dead broker is a follower: shrink ISR.
3. New leader begins serving reads/writes immediately.
4. Followers detect epoch change → query `OffsetForLeaderEpoch` → truncate divergent suffix → resume fetching.

### Controller Failover Recovery

1. Remaining brokers' election timers expire (300–600ms after last heartbeat).
2. First timeout triggers `startElection()`: increment term, vote for self, request votes from peers.
3. If 2 of 3 brokers reachable → majority achieved → new controller elected.
4. New controller sends heartbeats with updated term → followers accept and update.
5. Partition metadata is rebuilt from the new controller's `PartitionRegistry`.

### Log Truncation Recovery

When a follower detects `currentEpoch > knownEpoch` for a partition:

```
1. Send OffsetForLeaderEpoch(oldEpoch) to new leader
2. Receive endOffset (start of next epoch)
3. If local LEO > endOffset → truncateTo(endOffset)
4. Update knownEpochs only after truncation succeeds
5. Resume fetching from truncation point
```

If truncation fails (exception), `knownEpochs` is not updated, so the next fetch cycle retries the truncation.

### Checkpoint Recovery

`RecoveryCheckpoint` values:
- `-1`: Empty log (truncated to zero or never written).
- `N (≥ 0)`: Last committed offset.

On open, `CommitLog` reads the checkpoint and scans forward to validate remaining records.

## Failure Matrix

| Component | Failure Mode | Detection | Recovery | Data Loss? |
|-----------|-------------|-----------|----------|------------|
| Leader broker | Process crash | 3 heartbeat misses (300ms) | ISR-based failover | Uncommitted records (between local append and HW advance) |
| Controller broker | Process crash | Election timeout (300-600ms) | Majority election | No data loss (metadata rebuilt) |
| Follower broker | Process crash | 3 heartbeat misses | ISR shrink; catch-up on restart | No (follower data is replicated) |
| Network partition | Asymmetric | Heartbeat misses / quorum check | Controller step-down; new election on majority side | Uncommitted records on minority side |
| Disk corruption | CRC mismatch | On read | Log truncation from checkpoint | Records after checkpoint |
| Full disk | Write failure | IOException on append | Broker stops accepting writes | No (last checkpoint is consistent) |

## Known Limitations

1. **No automatic ISR expansion**: A recovered replica catches up via fetching but is not automatically added back to ISR. It remains in the replica list and receives data, but ISR membership currently only grows on initial assignment or manual intervention.
2. **No fencing tokens for client requests**: A client connected to an old leader may receive a stale response before the leader realizes it has been fenced. Clients should check error codes and retry on NOT_LEADER.
3. **Metadata loss on total cluster failure**: If all 3 brokers fail simultaneously, topic/partition metadata exists only in the PartitionRegistry (in-memory, propagated via heartbeats). Persistent metadata storage is not yet implemented — recovery requires all brokers to restart with their data directories intact.

# Cluster Formation, Election, and Failover

## Cluster Topology

StreamForge runs a fixed three-broker cluster. Each broker has:
- A **broker ID** (0, 1, 2)
- A **client port** for application traffic
- A **cluster port** for inter-broker communication
- A **data directory** for persistent state

Brokers discover each other through a static peer list provided at startup.

## Controller Election

### Algorithm

Majority-based election inspired by Raft, with single-vote-per-term semantics.

1. **Term**: Monotonically increasing 64-bit counter. Persisted to disk.
2. **Vote**: Each broker votes for at most one candidate per term. Persisted to disk.
3. **Quorum**: `floor(clusterSize / 2) + 1` (2 out of 3 brokers).

### Election Flow

```
Follower timeout expires → becomes CANDIDATE
  ├─ Increments term
  ├─ Votes for self (persisted)
  ├─ Sends VOTE_REQUEST to all peers
  │   ├─ If majority grants → becomes CONTROLLER
  │   ├─ If higher term seen → steps down to FOLLOWER
  │   └─ If no majority → steps down to FOLLOWER
  └─ Election result captured inside lock (no TOCTOU race)
```

### State Persistence (ElectionState)

`ElectionState` persists `(term, votedFor)` to a file in the data directory using atomic write-then-rename:
1. Write to `election.tmp`.
2. Rename to `election.state`.

This ensures:
- Restarts cannot cause term regression.
- Duplicate votes in the same term are prevented.
- Corrupt/missing files are handled gracefully (start at term 0, no vote).

### Roles

| Role | Behavior |
|------|----------|
| FOLLOWER | Waits for heartbeats. Starts election on timeout. |
| CANDIDATE | Requests votes. Transitions to CONTROLLER or FOLLOWER. |
| CONTROLLER | Sends periodic heartbeats. Manages partition metadata. |

### Heartbeat Protocol

The controller sends heartbeats to all peers at a configurable interval (default 100ms).

Heartbeats carry:
- Controller ID and term
- Metadata version
- Full partition assignment table (topic, partition, leader, replicas, ISR, epoch)

Followers:
- Accept heartbeats with current or higher term.
- Reject heartbeats with stale term.
- Apply metadata updates (create topics, update partition registry).
- Reset election deadline on valid heartbeat.

### Election Timeout

Randomized between `electionTimeoutMs` and `2 * electionTimeoutMs` (default 300–600ms). Prevents synchronized elections (split vote).

## Failure Detection

### Consecutive Miss Threshold

A single heartbeat failure does not trigger failover. The controller tracks `peerMissCount` per peer:

1. Heartbeat success → `peerMissCount[peer] = 0`
2. Heartbeat failure → `peerMissCount[peer]++`
3. Only when `peerMissCount[peer] >= UNREACHABLE_THRESHOLD (3)` is the peer declared unreachable.

This prevents false failovers from transient network issues.

### Controller Step-Down on Quorum Loss

After each heartbeat round, the controller checks:
```
if (reachablePeers + 1 < quorumSize) → stepDownToFollower()
```

This is the CP guarantee: the controller rejects all writes rather than operate in a minority partition.

## Partition Failover

When the controller detects an unreachable broker:

### Leader Failover
For partitions where the dead broker was leader:
1. Filter ISR to exclude all unreachable brokers.
2. If non-empty ISR remains, elect the first available member as new leader.
3. Increment leader epoch.
4. Fire `epochChangeListener` to record the epoch boundary.

### ISR Shrink for Followers
For partitions where the dead broker was a follower (but not leader):
1. Remove the dead broker from ISR.
2. Update the partition registry.

Both operations bump `metadataVersion`, propagating changes to all followers via the next heartbeat.

## Epoch Fencing

### Leader Epoch

Each partition tracks a `leaderEpoch` that increments on every leader change. This prevents:
- **Stale writes**: A produce request to an old leader is rejected with NOT_LEADER.
- **Divergent logs**: Followers truncate their logs to the epoch boundary after a leader change.

### Term Fencing

Controller commands (heartbeats, metadata) carry the controller's term. Brokers reject commands with a stale term, preventing split-brain from a partitioned old controller.

### Epoch Offset Cache

`TopicManager.epochStartOffsets` stores `epoch → startOffset` per partition:
- Epoch 1 starts at offset 0 (topic creation).
- Subsequent epochs record the leader's LEO at the time of the epoch change.
- `endOffsetForEpoch(epoch)` returns `startOffset` of the next higher epoch, used as the truncation point.

## Concurrency Model

`ClusterManager` uses a `ReentrantLock` (`stateLock`) to protect:
- Role transitions (FOLLOWER ↔ CANDIDATE ↔ CONTROLLER)
- Term and vote operations
- Election deadline resets

Volatile fields (`role`, `controllerId`, `peers`) provide visibility for reads that don't need atomicity with other state.

The timer thread (single thread) drives both election timeouts and heartbeat intervals, avoiding concurrent election attempts.

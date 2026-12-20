# Storage and Replication Design

## Commit Log

Each topic-partition is backed by a `CommitLog` — an append-only, segment-based log stored on disk.

### Directory Layout

```
<dataDir>/<topicName>/partition-<id>/
├── 00000000000000000000.log       Segment data file
├── 00000000000000000000.index     Sparse offset index
├── 00000000000000001024.log       Next segment (base offset 1024)
├── 00000000000000001024.log
└── checkpoint                     Recovery checkpoint
```

### Record Format (on disk)

```
┌────────────┬──────────┬──────┬───────────┬─────┬───────────┬───────┐
│ Offset (8B)│ Size (4B)│CRC(4)│Timestamp(8)│KeyLen│ Key      │ValLen │ Value │
└────────────┴──────────┴──────┴───────────┴─────┴───────────┴───────┘
```

- **Offset**: Monotonically increasing 64-bit sequence number.
- **Size**: Total payload size after the offset+size header (12 bytes of header excluded).
- **CRC32**: Covers timestamp + key + value. Validated on every read.
- **Key/Value**: Variable-length byte arrays. Length = -1 indicates null.
- **Min record size**: 32 bytes (header + CRC + timestamp + two length fields).
- **Max record size**: 1 MiB.

Implementation: `RecordCodec.encode()` / `RecordCodec.decode()`.

### Segment Management

- Segments roll when they exceed `maxSegmentBytes` (default 64 MiB).
- Each segment has a base offset equal to the first record's offset.
- `LogSegment` wraps a `FileChannel` for the `.log` file and an `OffsetIndex` for the `.index` file.

### Sparse Offset Index

`OffsetIndex` stores `(relativeOffset, filePosition)` pairs at configurable intervals (default every 4096 bytes of log data written).

- Relative offset = absolute offset - segment base offset.
- Lookup: binary search to find the floor entry, then linear scan from that file position.
- In-memory array backed; rebuilt on recovery if corrupted.

### Recovery Checkpoint

`RecoveryCheckpoint` persists the last known-good offset to `checkpoint` file. Used on restart to:
1. Read the checkpoint offset.
2. Scan forward from that position, validating CRC on each record.
3. Truncate any trailing corrupt bytes.

Truncate-to-zero writes checkpoint = -1 (not 0) to distinguish "empty log" from "one record committed".

### Concurrency

`CommitLog` uses a `ReadWriteLock`:
- **Write lock**: `append()`, `truncateTo()`
- **Read lock**: `read()`, `nextOffset()`

### Truncation

`CommitLog.truncateTo(targetOffset)`:
1. Removes segments whose base offset ≥ target offset.
2. Truncates the last remaining segment at the target position.
3. Rebuilds the index for the truncated segment.
4. Writes checkpoint = targetOffset - 1 (or -1 if truncating to 0).

Used by `ReplicaFetcher` after a leader epoch change to remove divergent suffix.

## Replication

### Model

Pull-based: followers fetch from the leader. Each broker runs a `ReplicaFetcher` thread that polls all partitions where this broker is a non-leader replica.

### Fetch Flow

```
ReplicaFetcher                              Leader (ClusterRequestHandler)
     │                                              │
     ├─ FETCH(topic, partition, offset, replicaId) ─►│
     │                                              ├─ Read from CommitLog
     │◄── FetchResponse(records) ──────────────────┤
     ├─ appendToLocalLog(records)                   ├─ updateReplicaPosition()
     │                                              ├─ advanceHighWatermark()
```

- Fetch interval: 200ms.
- Max records per fetch: 100.
- Offset contiguity enforced: `rec.offset() == log.nextOffset()`. Gap → break.

### Leader Epoch and Truncation

When a follower detects that the partition's leader epoch has advanced:

1. Send `OffsetForLeaderEpoch(oldEpoch)` to the new leader.
2. Leader responds with the end offset for that epoch (start offset of the next epoch).
3. Follower truncates its log to that offset.
4. Resumes fetching from the truncation point.

`knownEpochs` is updated only after truncation succeeds, ensuring retry on failure.

### Epoch Start Offsets

`TopicManager.epochStartOffsets` maps `(TopicPartition, epoch) → startOffset`.

- Populated on topic creation (epoch 1, offset 0).
- Updated via `BrokerServer.onEpochChange()` when this broker becomes leader at a new epoch.
- Queried by `ClusterRequestHandler.handleOffsetForLeaderEpoch()` using `higherEntry(epoch)` to find the boundary.

### High Watermark

The high watermark (HW) is the highest offset replicated to all ISR members.

- `ReplicaManager.advanceHighWatermark()` computes `min(fetchOffset)` across ISR members, capped at LEO.
- HW never regresses (`Math.max(currentHw, newHw)`).
- Client fetches are bounded by HW. Replica fetches read up to LEO.

### ISR (In-Sync Replicas)

- **Tracking**: `ReplicaManager` tracks `(fetchOffset, lastFetchTimeMs)` per replica.
- **Lag detection**: `checkLaggingReplicas()` flags replicas whose fetch offset < LEO and whose last fetch was > 10 seconds ago.
- **Shrink on failure**: When the controller detects an unreachable broker, ISR is shrunk for all partitions where that broker is a member (both leader failover and follower removal).

### Partition Assignment

Round-robin leader assignment across brokers. Replication factor capped at cluster size (default 3).

```
Partition 0: leader=0, replicas=[0,1,2]
Partition 1: leader=1, replicas=[1,2,0]
Partition 2: leader=2, replicas=[2,0,1]
```

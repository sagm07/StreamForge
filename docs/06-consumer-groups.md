# Consumer Group Architecture (Planned — M6)

## Overview

Consumer groups allow multiple consumers to coordinate partition assignment for a topic, enabling parallel consumption with each partition assigned to exactly one consumer in the group.

## Protocol (API Keys Reserved)

The following API keys are reserved in `ApiKeys.java` and error codes exist in `ErrorCode.java`:

| API Key | ID | Purpose |
|---------|----|----|
| JOIN_GROUP | 10 | Consumer joins or re-joins a group |
| SYNC_GROUP | 11 | Leader distributes partition assignments |
| LEAVE_GROUP | 12 | Consumer leaves the group |
| OFFSET_COMMIT | 8 | Commit consumed offsets |
| OFFSET_FETCH | 9 | Retrieve last committed offsets |

| Error Code | ID | Purpose |
|------------|----|----|
| UNKNOWN_GROUP | 10 | Group does not exist |
| GROUP_REBALANCING | 11 | Group is mid-rebalance |

## Planned Design

### Group Coordinator

Each consumer group is managed by a single broker acting as the group coordinator. The coordinator handles:
- Tracking group membership
- Managing rebalance protocol
- Storing committed offsets

### Rebalance Protocol

1. **JOIN_GROUP**: Consumer sends its group ID and subscribed topics. Coordinator waits for all members, then designates one as the group leader.
2. **SYNC_GROUP**: The group leader computes partition assignments (range or round-robin strategy) and sends them to the coordinator. Coordinator distributes assignments to all members.
3. **LEAVE_GROUP**: Consumer notifies coordinator on graceful shutdown.

### Offset Management

- **OFFSET_COMMIT**: Consumers periodically commit their current offsets per partition.
- **OFFSET_FETCH**: On startup or rebalance, consumers fetch their last committed offsets.
- Offsets stored in a broker-local map (not compacted topic — simpler for portfolio scope).

### Consumer Heartbeats

Consumers send periodic heartbeats (piggyback on OFFSET_COMMIT or dedicated heartbeat). If a consumer misses heartbeats, the coordinator triggers rebalance.

## Implementation Components (Planned)

| Component | Module | Purpose |
|-----------|--------|---------|
| `ConsumerGroupManager` | broker | Tracks group membership, triggers rebalance |
| `OffsetStore` | broker | In-memory + persistent offset storage |
| `GroupCoordinatorHandler` | broker | Handles JOIN/SYNC/LEAVE/OFFSET RPCs |
| `ConsumerClient` | client | Consumer API with auto-commit, group subscription |
| Request/Response classes | common | Serialization for 5 new RPC types |

## Dependencies

- Requires M4/M5 (cluster formation, replication) to be stable — **completed and verified**.
- Group coordinator assignment depends on partition metadata being available.
- Offset storage requires a durable write path (use existing CommitLog or simpler file-based store).

## Scope Boundaries

**In scope for M6:**
- Basic consumer group join/leave/rebalance
- Range partition assignment strategy
- In-memory offset commit/fetch with persistence to disk
- Single coordinator per group (the controller)

**Out of scope:**
- Cooperative rebalancing (eager stop-the-world only)
- Consumer group metrics
- Offset retention/compaction
- Exactly-once consumer semantics

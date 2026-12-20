# StreamForge Architecture

## Overview

StreamForge is a distributed event streaming platform built from scratch in Java 21. It implements a three-broker cluster with controller election, partitioned topics, pull-based replication, and CP (consistency-preferring) fault tolerance.

No Apache Kafka libraries are used. The entire protocol, storage engine, network layer, and cluster coordination are original implementations.

## Module Structure

```
streamforge/
├── common/       Wire protocol, records, error codes
├── storage/      Append-only commit log, segment management, indexing
├── network/      NIO transport (server + client), frame codec
├── broker/       Cluster management, replication, request dispatch
├── client/       Blocking client library for produce/fetch/metadata
├── tests/        Integration test module (empty — tests live in broker/)
└── benchmark/    Performance benchmarking (planned)
```

### Dependency Graph

```
common ← storage ← broker → network
                      ↑
                    client (test only)
```

- **common**: Zero dependencies. Defines `Record`, `RecordCodec` (CRC32 integrity), `ApiKeys` (14 RPC types), `ErrorCode` (15 error codes), and all request/response serialization.
- **storage**: Depends on common. Provides `CommitLog`, `LogSegment`, `OffsetIndex`, `RecoveryCheckpoint`.
- **network**: Depends on common. Provides `NioServer` (Selector-based, non-blocking), `NioClient` (blocking with 500ms connect timeout), `FrameCodec` (length-prefixed framing).
- **broker**: Depends on common, storage, network. Contains all cluster logic, replication, topic management, and request handling.
- **client**: Depends on common, network. `BrokerClient` wraps `NioClient` with typed produce/fetch/metadata methods. Used only in tests.

## Component Interactions

### Single-Broker Path

```
Client → NioClient → FrameCodec → NioServer → RequestDispatcher → TopicManager → CommitLog
```

`RequestDispatcher` handles PRODUCE, FETCH, METADATA, and CREATE_TOPIC on the client port. It enforces leader checks and controller availability before accepting writes.

### Cluster Path

```
Controller:  ClusterManager timer → sendHeartbeats() → peers' ClusterRequestHandler
Follower:    ClusterRequestHandler.handleHeartbeat() → applyMetadata()
Replication: ReplicaFetcher → NioClient → leader's ClusterRequestHandler.handleFetch()
```

Each broker runs two `NioServer` instances:
1. **Client port**: Accepts produce, fetch, metadata, create-topic from application clients.
2. **Cluster port**: Accepts heartbeats, vote requests, replica fetches, and OffsetForLeaderEpoch from peers.

### Startup Sequence

1. `BrokerServer.start(config)` creates `TopicManager` and `RequestDispatcher`, starts the client `NioServer`.
2. If peers are configured, `startCluster()` initializes `ElectionState` (persistent term/vote), `ClusterManager`, `ReplicaManager`, `ReplicaFetcher`, and starts the cluster `NioServer`.
3. `ClusterManager.start()` launches the timer thread which drives election timeouts and heartbeat intervals.

## Design Decisions

| Decision | Rationale |
|----------|-----------|
| CP over AP | Reject writes when leadership is uncertain rather than risk split-brain |
| Pull-based replication | Followers initiate fetches; simpler flow control, no push backpressure |
| Single Selector thread per server | Reactor pattern; avoids thread-per-connection overhead |
| Blocking client with timeout | Simplicity for the client library; non-blocking server handles scale |
| CRC32 per record | Detect corruption at storage layer without full-page checksums |
| Length-prefixed framing | Simple, efficient; 4-byte length + payload, max 1 MiB |

## Status

| Component | Status |
|-----------|--------|
| Storage engine (CommitLog, segments, indexing, checkpoints) | **Complete** |
| Network transport (NIO server/client, frame codec) | **Complete** |
| Single-broker operations (produce, fetch, metadata, create-topic) | **Complete** |
| Controller election (majority-based, persistent term/vote) | **Complete** |
| Partition assignment and metadata propagation | **Complete** |
| Pull-based replication with ISR tracking | **Complete** |
| High watermark, leader epoch, log truncation | **Complete** |
| Partition failover and leader epoch fencing | **Complete** |
| Consumer groups | **Planned** |
| Docker deployment | **Planned** |
| Monitoring and metrics | **Planned** |
| Benchmarking | **Planned** |

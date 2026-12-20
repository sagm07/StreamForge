# Implementation Roadmap

## Completed Milestones

### M1: Storage Engine — COMPLETE
- Append-only CommitLog with segment rollover
- CRC32 record integrity
- Sparse offset index with binary search
- Recovery checkpoint for crash recovery
- Log truncation with index rebuild

### M2: Network Transport — COMPLETE
- NIO Selector-based server (Reactor pattern)
- Length-prefixed frame codec (1 MiB max)
- Blocking client with 500ms connect timeout
- FD leak protection on connect failure

### M3: Single-Broker Operations — COMPLETE
- Produce, Fetch, Metadata, CreateTopic RPCs
- Topic and partition management
- Partition-level concurrency (ReadWriteLock)

### M4: Cluster Formation and Controller Election — COMPLETE
- Majority-based election (2/3 quorum)
- Persistent term and vote (atomic file write)
- Heartbeat-based liveness with 3-miss threshold
- Controller step-down on quorum loss (CP guarantee)
- Partition assignment with round-robin leader distribution

### M5: Replication and Failover — COMPLETE
- Pull-based replication via ReplicaFetcher
- High watermark tracking
- ISR management (shrink on failure, lag detection)
- Leader epoch fencing and log truncation
- OffsetForLeaderEpoch protocol
- Epoch offset cache for correct truncation points
- Partition failover from ISR
- 12/12 adversarial findings resolved

## Remaining Milestones

### M6: Consumer Groups — NEXT

**Scope**: Coordinated consumption with partition assignment.

| Task | Estimate | Dependencies |
|------|----------|--------------|
| Request/Response classes (5 RPC types) | 2h | common module |
| ConsumerGroupManager | 3h | broker module |
| OffsetStore (commit/fetch) | 2h | storage module |
| GroupCoordinatorHandler (JOIN/SYNC/LEAVE) | 3h | ConsumerGroupManager |
| Wire into RequestDispatcher | 1h | GroupCoordinatorHandler |
| ConsumerClient API | 2h | client module |
| Unit tests | 2h | — |
| Integration tests (join, rebalance, leave) | 3h | Full stack |

**Acceptance criteria:**
- 3 consumers join a group and receive non-overlapping partition assignments
- Consumer failure triggers rebalance within 10 seconds
- Committed offsets survive consumer restart
- Offset commit/fetch round-trips correctly

### M7: Deployment, Benchmarking, Documentation — FINAL

| Task | Estimate | Dependencies |
|------|----------|--------------|
| Main class with CLI args | 1h | broker module |
| Dockerfile | 1h | Main class |
| docker-compose.yml (3 brokers) | 1h | Dockerfile |
| Docker smoke test script | 1h | Docker deployment |
| Produce/Fetch benchmark | 2h | benchmark module |
| Failover benchmark | 2h | benchmark module |
| Benchmark results document | 1h | Benchmarks run |
| GitHub Actions CI workflow | 1h | — |
| Final documentation review | 1h | All docs |

**Acceptance criteria:**
- `docker compose up` starts 3-broker cluster, elects controller within 2s
- Benchmark suite runs and produces measured results
- CI pipeline builds and tests on push
- All documentation reflects actual implementation

## Architectural Gaps

| Gap | Impact | Decision Needed |
|-----|--------|-----------------|
| No persistent metadata store | Topic/partition metadata lost if all 3 brokers fail simultaneously | Accept for portfolio scope (metadata is replicated via heartbeats to all living brokers) |
| No automatic ISR expansion | Recovered replicas catch up but are not re-added to ISR automatically | Implement in M5 follow-up or accept as known limitation |
| No acks=all produce path | Current produces are acks=1 (leader-only ack); data loss window exists | Wire min.insync.replicas check into produce path if time permits |
| No graceful shutdown protocol | Broker close is abrupt; leadership may not transfer cleanly | Add pre-shutdown leader transfer in M7 if time permits |
| No consumer group persistence | Group state is in-memory; lost on coordinator restart | Use file-based persistence in M6 |
| No TLS/authentication | All traffic is plaintext, no access control | Out of scope for portfolio |

## Risk Register

| Risk | Likelihood | Impact | Mitigation |
|------|-----------|--------|------------|
| Flaky integration tests in CI | Medium | Delays pipeline | Added retry logic to timing-sensitive tests; consider test isolation |
| Docker networking differences across OS | Medium | Deployment issues | Test on Linux/Mac/Windows; use bridge network |
| Consumer group rebalance timing | High | Flaky tests | Use polling loops with timeouts, not fixed sleeps |
| M6 scope creep | Medium | Timeline overrun | Strict scope boundary: basic join/rebalance/leave only |
| Benchmark results vary by hardware | Certain | Misleading comparisons | Report hardware specs; never claim absolute throughput |

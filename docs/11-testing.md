# Testing and CI/CD

## Test Suite Overview

**Total: 230 tests, all passing.**

| Module | Test Class | Tests | Category |
|--------|-----------|-------|----------|
| common | RecordTest | 5 | Unit |
| common | RecordCodecTest | 7 | Unit |
| common | ProtocolHeaderTest | 3 | Unit |
| common | ProtocolTypesTest | 11 | Unit |
| storage | OffsetIndexTest | 8 | Unit |
| storage | LogSegmentTest | 9 | Unit |
| storage | CommitLogTest | 15 | Unit |
| storage | CommitLogTruncationTest | 7 | Unit |
| storage | RecoveryCheckpointTest | 5 | Unit |
| network | FrameCodecTest | 7 | Unit |
| network | NioServerTest | 3 | Integration |
| broker | BrokerServerTest | 19 | Integration |
| broker | ClusterManagerTest | 14 | Unit |
| broker | ElectionStateTest | 14 | Unit |
| broker | PartitionRegistryTest | 14 | Unit |
| broker | PartitionFailoverTest | 5 | Unit |
| broker | ReplicaFetcherTest | 2 | Integration |
| broker | ReplicaManagerTest | 7 | Unit |
| broker | ClusterIntegrationTest | 10 | Integration |
| broker | ReplicationIntegrationTest | 7 | Integration |
| broker | AdversarialRegressionTest | 5 | Regression |

### Test Categories

**Unit tests** (137): Test individual classes in isolation. No network, no multi-broker.

**Integration tests** (41): Start actual `NioServer` and `BrokerServer` instances. Test end-to-end produce/fetch, cluster formation, replication.

**Regression tests** (5): `AdversarialRegressionTest` — targeted tests for bugs found during adversarial review:
1. Controller rejects writes after losing quorum (Finding #1)
2. Single heartbeat miss does not trigger immediate failover (Finding #2)
3. OffsetForLeaderEpoch returns epoch-specific offset (Finding #3)
4. Cluster fetch rejects non-leader (Finding #5)
5. Replica fetcher enforces offset contiguity (Finding #4)

**Missing test categories** (planned):
- Consumer group tests (M6)
- Benchmark validation tests
- Docker integration tests
- Chaos/fault injection tests

## Adversarial Review Remediation

12 findings from adversarial code review of M4/M5. All resolved:

| # | Finding | Priority | Resolution |
|---|---------|----------|------------|
| 1 | Stale leader accepts writes after quorum loss | P0 | Fixed: controller steps down on quorum loss |
| 2 | False failover on transient timeout | P1 | Fixed: 3-miss threshold before declaring unreachable |
| 3 | Missing epoch offset tracking | P1 | Fixed: epochStartOffsets in TopicManager |
| 4 | Replication offset mismatch (gap acceptance) | P1 | Fixed: strict equality check with break on gap |
| 5 | No leader check on cluster fetch | P2 | Fixed: NOT_LEADER returned for non-leader fetch |
| 6 | HW special case for single ISR | P2 | Fixed: redundant code removed |
| 7 | Truncate-to-zero checkpoint writes 0 not -1 | P2 | Fixed: writes -1 for empty log |
| 8 | NioClient FD leak on connect failure | P2 | Fixed: close channel in catch blocks |
| 9 | Read-after-unlock race in startElection | P3 | Fixed: captured result inside lock |
| 10 | Shared list safety in PartitionInfo | P3 | No fix needed: List.copyOf() already safe |
| 11 | ISR not shrunk for dead followers | P2 | Fixed: added follower ISR shrink in handleUnreachableBrokers |
| 12 | Truncation not retried after premature knownEpochs update | P3 | Fixed: update after truncation succeeds |

## CI/CD (Planned)

### GitHub Actions Workflow

```yaml
name: CI
on: [push, pull_request]
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-java@v4
        with:
          java-version: '21'
          distribution: 'temurin'
      - name: Build
        run: ./gradlew build
      - name: Test
        run: ./gradlew test
      - name: Test Report
        uses: dorny/test-reporter@v1
        if: always()
        with:
          name: Test Results
          path: '**/build/test-results/test/*.xml'
          reporter: java-junit
```

### Planned Pipeline Stages

1. **Build**: Compile all modules.
2. **Unit tests**: Fast feedback (< 30 seconds).
3. **Integration tests**: Multi-broker cluster tests (< 2 minutes).
4. **Docker build**: Build container images.
5. **Docker integration**: Run 3-broker cluster in Docker, execute smoke tests.

## Running Tests Locally

```bash
# Full suite
./gradlew clean test

# Single module
./gradlew :broker:test

# Single test class
./gradlew :broker:test --tests "com.streamforge.broker.cluster.ClusterIntegrationTest"

# Single test method
./gradlew :broker:test --tests "*.ClusterIntegrationTest.threeNodeClusterElectsOneController"
```

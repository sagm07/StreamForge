# StreamForge Documentation

StreamForge is a distributed event streaming platform built from scratch in Java 21. It implements a three-broker cluster with controller election, partitioned topics, pull-based replication, and CP fault tolerance. No Apache Kafka libraries are used.

## Documents

| # | Document | Description |
|---|----------|-------------|
| 01 | [Architecture](01-architecture.md) | System overview, module structure, component interactions, design decisions |
| 02 | [Protocol](02-protocol.md) | Wire protocol, frame format, all 14 API keys, request/response formats, error codes |
| 03 | [Storage & Replication](03-storage.md) | Commit log, segments, indexing, record format, replication model, HW, ISR, epoch cache |
| 04 | [Cluster & Election](04-cluster.md) | Controller election, heartbeats, failure detection, partition failover, epoch fencing |
| 05 | [Guarantees](05-guarantees.md) | Consistency model, failure scenarios, what is and is not guaranteed |
| 06 | [Consumer Groups](06-consumer-groups.md) | Consumer group coordination, rebalance, offset management |
| 07 | [Failure & Recovery](07-failure-recovery.md) | Detection mechanisms, recovery procedures, failure matrix, known limitations |
| 08 | [Deployment](08-deployment.md) | Docker deployment: 3-broker compose, Dockerfile, environment configuration |
| 09 | [Monitoring](09-monitoring.md) | Metrics approach, logging, JMX options |
| 10 | [Benchmarking](10-benchmarking.md) | Benchmark suite, measurement methodology, reporting rules |
| 11 | [Testing](11-testing.md) | 258 tests across 24 test classes, adversarial review remediation, CI workflow |
| 12 | [Roadmap](12-roadmap.md) | Completed milestones, remaining work, architectural gaps, risks |

## Project Status

| Milestone | Status |
|-----------|--------|
| M1: Storage Engine | **Complete** |
| M2: Network Transport | **Complete** |
| M3: Single-Broker Operations | **Complete** |
| M4: Cluster Formation | **Complete** (12/12 adversarial findings resolved) |
| M5: Replication & Failover | **Complete** (12/12 adversarial findings resolved) |
| M6: Consumer Groups | **Complete** |
| M7: Deployment & Benchmarking | **Complete** |

## Quick Start

```bash
# Build
./gradlew clean build

# Run all tests (258 tests)
./gradlew clean test

# Run specific module tests
./gradlew :broker:test
./gradlew :storage:test

# Run benchmark
./gradlew :benchmark:run --args="50000 100"

# Docker deployment (3 brokers)
./gradlew jar
docker compose up --build
```

## Source Statistics

- **61 source files** across 6 modules
- **24 test files** with 258 tests
- **Java 21**, Gradle 9.9.4
- **Zero external runtime dependencies** (JUnit 5 and AssertJ for tests only)

## Additional Documents

- [Benchmark Results](benchmark-results.md) — Measured performance numbers

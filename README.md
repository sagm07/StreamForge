# StreamForge

### A Distributed Event Streaming Platform Built from First Principles

StreamForge is a distributed event streaming system implemented from scratch in Java 21. It explores the engineering foundations of reliable messaging infrastructure, including persistent storage, broker coordination, replication, leader election, fault recovery, and concurrent message processing.

The project uses a multi-broker architecture and focuses on correctness, consistency, fault tolerance, and measurable performance.

<p align="center">
  <strong>Java 21 · Gradle · Java NIO · TCP · JUnit 5</strong>
</p>

---

## Project Status

| Attribute | Status |
|---|---|
| Language | Java 21 |
| Build system | Gradle |
| Architecture | Multi-broker |
| Brokers | 3 |
| M1 - Storage Engine | Implemented |
| M2 - Network Transport | Implemented |
| M3 - Single Broker | Implemented |
| M4 - Cluster Coordination | Implemented; remediation underway |
| M5 - Replication and Failover | Implemented; remediation underway |
| M6 - Consumer Groups | Planned |
| M7 - Deployment and Benchmarking | Planned |

**Current focus:** Correctness remediation across cluster coordination and replication before proceeding to consumer groups.

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Core Components](#core-components)
- [Distributed Systems Design](#distributed-systems-design)
- [Technology Stack](#technology-stack)
- [Development Roadmap](#development-roadmap)
- [Testing and Reliability](#testing-and-reliability)
- [Performance Evaluation](#performance-evaluation)
- [Getting Started](#getting-started)
- [Project Structure](#project-structure)
- [Engineering Principles](#engineering-principles)
- [Scope and Limitations](#scope-and-limitations)

---

## Overview

StreamForge implements the core mechanisms required to publish, persist, replicate, and consume distributed event streams.

The system is designed around:

- Persistent append-only message logs.
- Partition-based message organisation.
- Offset-based message retrieval.
- Custom TCP-based communication.
- Multi-broker cluster coordination.
- Majority-based controller election.
- Leader-follower replication.
- High-watermark and in-sync replica tracking.
- Epoch-based leadership fencing.
- Partition failover and log reconciliation.
- Consumer group coordination (planned).

Rather than using Apache Kafka as an underlying broker, StreamForge implements its own storage, transport, coordination, and replication mechanisms.

## Architecture

The target deployment consists of three independently running broker processes.

```text
                    PRODUCERS
                        |
                        v
              +-------------------+
              |    StreamForge    |
              |      Cluster      |
              +-------------------+
                   /    |    \
                  /     |     \
                 v      v      v
            +--------+--------+--------+
            | Broker | Broker | Broker |
            |   1    |   2    |   3    |
            |        |        |        |
            | Leader |Replica |Replica |
            +--------+--------+--------+
                  \     |     /
                   \    |    /
                        v
                    CONSUMERS
```

The architecture separates storage, networking, broker execution, cluster coordination, replication, and client operations into independently testable modules.

## Core Components

| Component | Responsibility |
|---|---|
| Common | Shared records, configuration, protocol models and errors |
| Storage | Append-only logs, segments, indexing and recovery |
| Network | TCP transport and network I/O |
| Broker | Topic management, partitions and request execution |
| Cluster Coordinator | Membership, heartbeats and controller election |
| Replication | Replica fetching, progress tracking and failover |
| Client | Producer and consumer communication |
| Tests | Unit, integration and failure-scenario testing |
| Benchmark | Performance evaluation |

## Distributed Systems Design

### 1. Persistent Storage

The storage engine uses an append-only log architecture.

Key mechanisms:

- Sequential message appends.
- Segment-based log organisation.
- Monotonically increasing offsets.
- Offset indexing.
- Persistent storage and recovery.
- Log truncation and checkpoint handling.

### 2. Network Transport

The network layer provides TCP-based communication between clients and brokers.

Key mechanisms:

- Request and response framing.
- Protocol encoding and decoding.
- Connection management.
- Java NIO-based I/O.
- Request validation and error handling.

### 3. Cluster Coordination

The cluster uses a three-broker architecture with majority-based controller election.

Key mechanisms:

- Broker membership.
- Heartbeat-based failure detection.
- Majority quorum.
- Persistent election terms.
- Controller election.
- Epoch-based stale-leader fencing.

### 4. Replication and Failover

The replication engine uses leader-follower replication with pull-based follower synchronisation.

Key mechanisms:

- ReplicaFetcher for follower data retrieval.
- Replica progress tracking.
- High-watermark advancement.
- In-sync replica tracking.
- Leader epoch management.
- Divergent log truncation.
- Partition failover.

The implementation is undergoing additional adversarial review and regression testing to strengthen correctness under network partitions, broker failures, and leadership transitions.

### 5. Consumer Groups

Consumer group coordination is the next planned implementation milestone.

Planned capabilities:

- Consumer registration and membership.
- Group coordination.
- Partition assignment.
- Consumer rebalancing.
- Offset commits and retrieval.
- Consumer failure recovery.

---

## Technology Stack

| Technology | Purpose |
|---|---|
| Java 21 | Core implementation |
| Gradle | Build automation |
| Java NIO | Network I/O |
| TCP | Client and broker communication |
| JUnit 5 | Testing |
| Docker | Containerisation (planned) |
| Docker Compose | Cluster deployment (planned) |
| Prometheus | Metrics collection (planned) |
| Grafana | Monitoring and visualisation (planned) |
| Python | Benchmarking and analysis |

---

## Development Roadmap

| Milestone | Scope | Status |
|---|---|---|
| M1 | Persistent Storage Engine | Implemented |
| M2 | Network Transport and Protocol | Implemented |
| M3 | Single Broker Runtime | Implemented |
| M4 | Cluster Formation and Election | Implemented; remediation |
| M5 | Replication and Failover | Implemented; remediation |
| M6 | Consumer Groups | Planned |
| M7 | Deployment and Benchmarking | Planned |

Milestones are validated through implementation reviews, regression tests, and integration testing.

---

## Testing and Reliability

Testing covers core functionality, concurrency, and distributed failure scenarios.

Existing test coverage includes:

- Record encoding and decoding.
- Append and read correctness.
- Offset management.
- Storage recovery.
- Network protocol handling.
- Topic creation and metadata.
- Producer and consumer operations.
- Multi-partition processing.
- Concurrent producers.
- Replica synchronisation.
- High-watermark advancement.
- Leader failure and failover.
- Leader epoch handling.
- ISR membership changes.

The original implementation reported 224 passing tests. Subsequent remediation work has introduced additional regression tests.

Test counts and reliability claims should be updated against the latest verified full test run.

---

## Performance Evaluation

Performance evaluation is planned around reproducible workloads.

| Metric | Measurement |
|---|---|
| Producer throughput | Messages per second |
| Consumer throughput | Messages per second |
| End-to-end latency | P50, P95 and P99 |
| Replication lag | Replica offset difference |
| Recovery time | Time to restore service |
| Resource utilisation | CPU and memory |
| Storage performance | Disk throughput |

Benchmark results will be documented with workload characteristics, hardware configuration, and test methodology.

No performance claims are made without measured results.

---

## Getting Started

### Prerequisites

- JDK 21
- Git
- Docker (for future cluster deployment)

The project uses the Gradle Wrapper.

### Clone the Repository

```bash
git clone https://github.com/sagm07/StreamForge.git
cd StreamForge
```

### Verify Java

```bash
java -version
```

Ensure Java 21 is installed.

### Build

**Windows:**

```powershell
.\gradlew.bat build
```

**Linux / macOS:**

```bash
./gradlew build
```

### Run Tests

**Windows:**

```powershell
.\gradlew.bat test
```

**Linux / macOS:**

```bash
./gradlew test
```

---

## Project Structure

```text
StreamForge/
│
├── common/
├── storage/
├── network/
├── broker/
├── client/
├── tests/
├── benchmark/
│
├── gradle/
│   └── wrapper/
│
├── docs/
│   ├── architecture/
│   ├── decisions/
│   ├── protocol/
│   └── reviews/
│
├── build.gradle
├── settings.gradle
├── gradlew
├── gradlew.bat
└── README.md
```

The structure reflects the separation of core infrastructure components and their tests.

---

## Engineering Principles

- **Correctness first:** Prioritise data integrity and well-defined system behaviour.
- **Explicit consistency:** Define leadership, replication, and commitment guarantees.
- **Fault awareness:** Design for broker failures and network interruptions.
- **Concurrency safety:** Make shared state and synchronisation boundaries explicit.
- **Modularity:** Keep infrastructure components independently testable.
- **Measurability:** Use reproducible benchmarks instead of unsupported performance claims.
- **Maintainability:** Document architectural decisions and engineering trade-offs.

## Scope and Limitations

StreamForge is an independent distributed systems engineering project.

It is not currently a production-ready messaging platform or a drop-in replacement for Apache Kafka.

The implementation is being validated incrementally, with additional work planned for consumer coordination, deployment, observability, performance evaluation, and distributed failure testing.

Reliability and consistency guarantees will be documented only when supported by implementation and reproducible tests.

---

## License

To be determined.

---

**StreamForge**

*Distributed event streaming, engineered from first principles.*

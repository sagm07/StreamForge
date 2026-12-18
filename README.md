# StreamForge

### Distributed Event Streaming, Engineered from First Principles.

StreamForge is a distributed event streaming platform built from scratch in Java 21. It explores the engineering principles behind reliable messaging infrastructure, including persistent log storage, broker coordination, replication, fault tolerance, and concurrent message processing.

The project is designed around a three-broker architecture, with an emphasis on correctness, consistency, and measurable performance.

**Status:** Active Development  
**Current Milestone:** M1 - Storage Engine  
**Language:** Java 21  
**Build System:** Gradle

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Core Components](#core-components)
- [Technical Design](#technical-design)
- [Technology Stack](#technology-stack)
- [Development Roadmap](#development-roadmap)
- [Testing Strategy](#testing-strategy)
- [Performance Evaluation](#performance-evaluation)
- [Getting Started](#getting-started)
- [Project Structure](#project-structure)
- [Engineering Principles](#engineering-principles)
- [Scope and Limitations](#scope-and-limitations)

---

## Overview

StreamForge aims to provide the core infrastructure required to publish, persist, replicate, and consume distributed event streams.

The system is being developed around the following capabilities:

- Persistent append-only message storage.
- Partition-based event organisation.
- Offset-based message retrieval.
- TCP-based client and broker communication.
- Leader-follower replication.
- Majority-based leader election.
- Consumer group coordination.
- Broker failure detection and recovery.
- Performance monitoring and benchmarking.

Rather than relying on an existing message broker, StreamForge implements its core storage, networking, coordination, and replication mechanisms independently.

## Architecture

The target architecture consists of three independently running broker processes.

```text
                  PRODUCERS
                      |
                      v
             +------------------+
             |   StreamForge    |
             |     Cluster      |
             +------------------+
                 /    |    \
                /     |     \
               v      v      v
          +--------+--------+--------+
          | Broker | Broker | Broker |
          |   1    |   2    |   3    |
          |        |        |        |
          | Leader | Replica| Replica|
          +--------+--------+--------+
                \     |     /
                 \    |    /
                      v
                  CONSUMERS
```

The architecture separates message storage, network communication, broker execution, cluster coordination, replication, and consumer coordination.

The design prioritises safe leadership transitions and explicit consistency guarantees. Writes should be rejected whenever the cluster cannot establish a valid leadership decision.

## Core Components

| Component | Responsibility |
|---|---|
| Common | Shared data models, configuration and utilities |
| Storage Engine | Append-only logs, segments, offset indexing and recovery |
| Network Layer | TCP transport, protocol framing and request handling |
| Broker Runtime | Message ingestion, partition management and request execution |
| Cluster Coordinator | Membership, heartbeats and leader election |
| Replication Engine | Follower synchronisation, replica progress and failover |
| Consumer Coordinator | Group membership, partition assignment and offset commits |
| Observability | Metrics, diagnostics and performance instrumentation |

## Technical Design

### 1. Storage Engine

The storage layer is designed around an append-only log architecture.

Key design areas:

- Sequential disk writes.
- Segment-based log organisation.
- Offset indexing.
- Message serialization and deserialization.
- Recovery after broker restarts.
- Handling partial writes and corrupted records.

### 2. Network Communication

Broker and client communication will use TCP-based transport.

Key design areas:

- Request and response framing.
- Message serialization.
- Connection lifecycle management.
- Java NIO-based network I/O.
- Request validation and error handling.

### 3. Replication and Consistency

The target replication architecture uses leader-follower replication with pull-based follower synchronisation.

Key design areas:

- Replica progress tracking.
- In-sync replica management.
- Replication acknowledgements.
- Message commitment semantics.
- Epoch-based stale-leader fencing.
- Recovery of lagging replicas.

### 4. Cluster Coordination

The initial cluster design uses three brokers and majority-based leadership election.

Key design areas:

- Majority quorum of two out of three brokers.
- Monotonically increasing leadership terms.
- Heartbeat-based failure detection.
- Stale-leader rejection.
- Safe write rejection during uncertain leadership transitions.

### 5. Consumer Coordination

The consumer layer is designed around partition-based message consumption.

Key design areas:

- Consumer group membership.
- Partition assignment and reassignment.
- Offset tracking.
- Offset commits.
- Consumer recovery.

---

## Technology Stack

| Technology | Purpose |
|---|---|
| Java 21 | Core system implementation |
| Gradle | Build automation and dependency management |
| Java NIO | Network I/O |
| TCP | Client and inter-broker communication |
| JUnit 5 | Unit and integration testing |
| Docker | Containerisation |
| Docker Compose | Multi-broker deployment |
| Prometheus | Metrics collection |
| Grafana | Monitoring and visualisation |
| Python | Benchmarking and data analysis |

---

## Development Roadmap

Development is divided into seven milestones.

| Milestone | Scope | Status |
|---|---|---|
| M1 | Persistent Storage Engine | In Progress |
| M2 | Network Transport and Protocol | Planned |
| M3 | Single Broker Runtime | Planned |
| M4 | Cluster Coordination and Election | Planned |
| M5 | Replication and Failover | Planned |
| M6 | Consumer Groups | Planned |
| M7 | Deployment, Observability and Benchmarking | Planned |

Each milestone has defined acceptance criteria. Subsequent components will build on the correctness and functionality established by earlier milestones.

## Testing Strategy

Testing will cover both normal operating conditions and failure scenarios.

Planned test coverage includes:

- Concurrent message producers.
- Concurrent message consumers.
- Message ordering within partitions.
- Offset persistence and recovery.
- Partial disk writes.
- Broker crashes and restarts.
- Network disconnections.
- Replication lag.
- Leader election and stale-leader fencing.
- Consumer recovery and reassignment.
- Resource management and concurrency safety.

Unit tests, integration tests, and fault-injection tests will be used to validate system behaviour.

## Performance Evaluation

Performance will be evaluated through reproducible workloads and benchmarks.

| Metric | Measurement |
|---|---|
| Producer throughput | Messages per second |
| Consumer throughput | Messages per second |
| End-to-end latency | P50, P95 and P99 |
| Replication lag | Replica offset difference |
| Recovery time | Time to restore service |
| Resource utilisation | CPU and memory |
| Storage performance | Disk throughput |

Benchmark reports will document the workload, environment, configuration, methodology, and measured results.

No performance figures will be reported without reproducible measurements.

---

## Getting Started

### Prerequisites

- JDK 21
- Git
- Docker (for future cluster deployment)

Gradle is managed through the project's Gradle Wrapper.

### Clone the Repository

```bash
git clone https://github.com/sagm07/StreamForge.git
cd StreamForge
```

### Verify Java Installation

```bash
java -version
```

Ensure that Java 21 is installed and configured.

### Build the Project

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

Detailed instructions for running individual brokers, configuring topics, producing messages, and deploying the cluster will be added as those capabilities become available.

---

## Project Structure

The intended repository organisation is:

```text
StreamForge/
│
├── common/
├── storage/
├── network/
├── protocol/
├── broker/
├── coordinator/
├── client/
│   ├── producer/
│   └── consumer/
│
├── tests/
├── benchmark/
│
├── docs/
│   ├── architecture/
│   ├── decisions/
│   ├── protocol/
│   └── benchmarks/
│
├── config/
├── docker/
│
├── gradle/
├── build.gradle
├── settings.gradle
├── gradlew
├── gradlew.bat
└── README.md
```

The module structure will evolve as implementation progresses.

---

## Engineering Principles

StreamForge follows a set of engineering principles throughout development:

- **Correctness first:** Prioritise data integrity and well-defined behaviour.
- **Explicit concurrency:** Make shared state and synchronisation boundaries clear.
- **Fault awareness:** Design for failures rather than assuming uninterrupted operation.
- **Consistency:** Define guarantees before implementing distributed operations.
- **Modularity:** Keep storage, networking, coordination, and broker execution independently testable.
- **Measurability:** Validate performance through reproducible benchmarks.
- **Maintainability:** Document architectural decisions and technical trade-offs.

## Scope and Limitations

StreamForge is an independent distributed systems engineering project.

It is not currently a production-ready messaging platform or a drop-in replacement for Apache Kafka.

The architecture describes the intended system. Individual capabilities will be considered implemented only after their corresponding code, tests, and acceptance criteria are complete.

Reliability, consistency, and performance claims will be supported by implementation evidence and reproducible testing.

---

**StreamForge**  
*Distributed event streaming, engineered from first principles.*

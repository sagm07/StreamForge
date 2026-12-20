# StreamForge

**A distributed event streaming platform implemented from first principles in Java 21.**

StreamForge is an experimental distributed messaging system designed to explore the architecture and engineering principles behind event streaming infrastructure. It implements persistent log storage, broker coordination, leader-follower replication, failure detection, partition failover and consumer group management.

The system uses a three-broker architecture and a custom TCP communication protocol, with an emphasis on modularity, concurrency, fault handling and testability.

> **Project status:** M1–M7 reported complete. Final end-to-end release validation is pending.

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Features](#features)
- [Technology Stack](#technology-stack)
- [Project Structure](#project-structure)
- [Getting Started](#getting-started)
- [Running the Cluster](#running-the-cluster)
- [Testing](#testing)
- [Performance](#performance)
- [Documentation](#documentation)
- [Design Considerations](#design-considerations)
- [Limitations](#limitations)

---

## Overview

StreamForge explores the implementation of a distributed event streaming system without using an existing messaging broker as its underlying runtime.

The platform is organised into independently testable modules responsible for:

- Persistent message storage.
- Network communication and protocol handling.
- Broker lifecycle and request processing.
- Partition management.
- Cluster coordination and leader election.
- Replication and failover.
- Consumer group coordination.
- Deployment and performance evaluation.

The implementation is intended as a distributed systems engineering project, with particular attention to consistency, failure handling and concurrent execution.

## Architecture

StreamForge follows a multi-broker architecture consisting of three independent broker processes.

```text
                    Producer Clients
                           |
                           v
                 +-------------------+
                 |   Client Layer    |
                 +-------------------+
                           |
                           v
                 +-------------------+
                 |  TCP / NIO Layer  |
                 | Custom Protocol   |
                 +-------------------+
                           |
             +-------------+-------------+
             |             |             |
             v             v             v
        +----------+  +----------+  +----------+
        | Broker 1 |  | Broker 2 |  | Broker 3 |
        +----------+  +----------+  +----------+
             |             |             |
             +-------------+-------------+
                           |
                 +-------------------+
                 | Cluster Coordination|
                 +-------------------+
                           |
                 +-------------------+
                 | Replication Layer |
                 +-------------------+
                           |
                 +-------------------+
                 | Persistent Storage|
                 +-------------------+
                           |
                           v
                    Consumer Clients
```

### Architectural Components

| Component | Responsibility |
|---|---|
| Broker | Request processing, topic and partition operations |
| Storage | Persistent append-only logs, indexes and recovery |
| Network | TCP transport, framing and protocol encoding |
| Coordinator | Broker membership and controller election |
| Replication | Replica synchronisation, ISR and high watermark management |
| Consumer Coordinator | Group membership, partition assignment and offset management |
| Client | Producer and consumer operations |
| Benchmark | Throughput and performance evaluation |

## Features

### Persistent Storage

- Append-only partition logs.
- Segment-based log organisation.
- Offset indexing.
- Recovery checkpoints.
- Log truncation and recovery.
- Configurable flush behaviour.

### Network Transport

- Custom TCP request/response protocol.
- Java NIO-based transport.
- Message framing and encoding.
- Protocol decoding and validation.
- Connection lifecycle management.

### Broker Operations

- Topic creation and metadata management.
- Partition management.
- Producer request handling.
- Consumer fetch operations.
- Concurrent client handling.

### Cluster Coordination

- Three-broker cluster architecture.
- Heartbeat-based failure detection.
- Majority-based controller election.
- Monotonic leadership epochs.
- Stale leader fencing.
- Partition leadership management.

### Replication and Failover

- Leader-follower replication.
- Pull-based replica fetching.
- In-Sync Replica (ISR) tracking.
- High watermark management.
- Replica progress tracking.
- Epoch-based recovery.
- Divergent log truncation.
- Partition failover.

### Consumer Groups

- Consumer group membership.
- Group coordination.
- Heartbeat and session management.
- Partition assignment.
- Consumer rebalancing.
- Offset commit and fetch.
- Consumer failure handling.

### Deployment and Automation

- Docker-based deployment.
- Three-broker Docker Compose configuration.
- Broker configuration through environment variables.
- GitHub Actions CI workflow.
- Automated build and test execution.

---

## Technology Stack

| Technology | Usage |
|---|---|
| Java 21 | Core implementation |
| Gradle | Build automation |
| Java NIO | Network transport |
| TCP | Client and broker communication |
| JUnit 5 | Automated testing |
| Docker | Containerisation |
| Docker Compose | Multi-broker deployment |
| GitHub Actions | Continuous integration |

The implementation reports no external runtime dependencies beyond the Java platform.

---

## Project Structure

```text
StreamForge/
├── broker/
│   └── src/
├── client/
│   └── src/
├── common/
│   └── src/
├── network/
│   └── src/
├── storage/
│   └── src/
├── tests/
├── benchmark/
├── docs/
├── .github/
│   └── workflows/
├── gradle/
├── build.gradle
├── settings.gradle
├── gradlew
├── gradlew.bat
└── README.md
```

The repository is organised as a Gradle multi-module project, separating broker execution, client operations, shared models, networking and storage.

---

## Getting Started

### Prerequisites

- JDK 21
- Git
- Docker Desktop (required for container deployment)

Verify the Java installation:

```bash
java -version
```

### Clone the Repository

```bash
git clone https://github.com/sagm07/StreamForge.git
cd StreamForge
```

### Build

Windows:

```powershell
.\gradlew.bat clean build
```

Linux/macOS:

```bash
./gradlew clean build
```

### Run Tests

Windows:

```powershell
.\gradlew.bat test
```

Linux/macOS:

```bash
./gradlew test
```

---

## Running the Cluster

Start Docker Desktop, then execute:

```bash
docker compose up --build
```

Inspect the running services:

```bash
docker compose ps
```

Stop the cluster:

```bash
docker compose down
```

Refer to the deployment documentation for broker configuration, ports, health checks and operational details.

---

## Testing

The latest implementation summary reports the following test inventory:

| Metric | Reported Result |
|---|---:|
| Source files | 61 |
| Test files | 23 |
| Passing tests | 250 |

Testing is organised around the major system components:

- Storage and recovery.
- Network framing and protocol handling.
- Broker operations.
- Cluster coordination.
- Replication and failover.
- Consumer group management.
- Integration and regression scenarios.

The reported test count should be confirmed against a clean build before release.

---

## Performance

The implementation summary reports these initial throughput measurements:

| Workload | Reported throughput |
|---|---:|
| Produce | 4,975 records/sec |
| Fetch | 3,392 records/sec |

These are implementation-reported measurements, not general performance guarantees.

Benchmark results should be interpreted alongside the hardware, payload size, batch configuration, concurrency, warm-up period and measurement duration. Reproducible methodology and results belong in `docs/benchmarks/`.

---

## Documentation

The `docs/` directory contains technical documentation covering:

- System architecture.
- Distributed systems guarantees.
- Storage and replication.
- Cluster coordination.
- Consumer groups.
- Network protocol.
- Failure scenarios and recovery.
- Deployment and operations.
- Monitoring.
- Benchmark methodology.
- Testing strategy.
- Implementation roadmap.

---

## Design Considerations

StreamForge is designed around the following engineering concerns:

**Consistency and leadership:** Leadership changes must be fenced using epochs to prevent stale leaders from accepting unsafe writes.

**Replication:** Replica progress and high watermarks are used to reason about replicated and committed records.

**Fault handling:** Broker failures, replica lag and recovery require explicit state transitions and validation.

**Concurrency:** Shared state, resource ownership and synchronisation boundaries must be carefully managed.

**Testability:** Components are separated to support unit, integration and failure-scenario testing.

**Measurability:** Performance claims should be supported by reproducible benchmark procedures.

---

## Limitations

StreamForge is an independent distributed systems engineering project. It is not a production-certified messaging platform or a drop-in replacement for Apache Kafka.

Its current implementation and reported results should not be interpreted as establishing production-grade durability, availability, security or performance.

Further validation is required for sustained workloads, network partitions, operational security, recovery guarantees and production deployment.

---

## License

No license has been specified yet.

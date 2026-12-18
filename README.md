# StreamForge

**A distributed event streaming system engineered from the ground up in Java 21.**

StreamForge is an exploration of distributed messaging infrastructure, focusing on durable event storage, broker coordination, replication, fault tolerance, and scalable message delivery.

The system is designed around a three-broker architecture and implements core streaming infrastructure without using Apache Kafka as an underlying dependency.

> **Project status:** Active development  
> **Current milestone:** M1 - Storage Engine

---

## Overview

StreamForge aims to provide a distributed platform for publishing, persisting, replicating, and consuming event streams.

The engineering focus is on the underlying mechanisms that make distributed messaging systems reliable:

- Persistent append-only log storage.
- Partition-based message organisation.
- Offset-based message retrieval.
- TCP-based broker communication.
- Leader-follower replication.
- Majority-based leader election.
- Consumer group coordination.
- Failure detection and recovery.
- Performance monitoring and benchmarking.

The project prioritises correctness, explicit consistency guarantees, and measurable performance over feature breadth.

## Architecture

The target deployment consists of three independently running broker processes.

```text
                 PRODUCERS
                     |
                     v
             +---------------+
             | StreamForge   |
             | Cluster       |
             +---------------+
                /    |    \
               /     |     \
              v      v      v
          +------+ +------+ +------+
          |  B1  | |  B2  | |  B3  |
          |      | |      | |      |
          |Leader| |Replica| |Replica|
          +------+ +------+ +------+
               \     |     /
                \    |    /
                     v
                  CONSUMERS
```

The architecture separates storage, transport, broker execution, cluster coordination, replication, and consumer coordination into distinct components.

## Core Components

| Component | Responsibility |
|---|---|
| Storage Engine | Append-only log segments, indexing, persistence and recovery |
| Network Layer | TCP transport, protocol framing and request handling |
| Broker Runtime | Message ingestion, partition management and request execution |
| Cluster Coordinator | Membership, heartbeats and leader election |
| Replication Engine | Replica synchronisation, progress tracking and failover |
| Consumer Coordinator | Group membership, partition assignment and offset commits |
| Observability | Metrics, diagnostics and performance instrumentation |

## Design Considerations

### Storage and Durability
- Sequential append-only writes.
- Segment-based log organisation.
- Offset indexing.
- Recovery from partial writes and broker restarts.

### Replication and Consistency
- Pull-based follower replication.
- Replica progress tracking.
- In-sync replica management.
- Epoch-based leader fencing.
- Explicit message commitment semantics.

### Cluster Coordination
- Three-broker deployment.
- Majority-based election (2 of 3).
- Monotonically increasing leadership terms.
- Rejection of writes when safe leadership cannot be established.

### Message Consumption
- Partition-based consumption.
- Offset tracking and commits.
- Consumer group membership.
- Partition reassignment and recovery.

## Technology Stack

| Technology | Application |
|---|---|
| Java 21 | Core system implementation |
| Gradle | Build and dependency management |
| Java NIO | Network I/O |
| TCP | Inter-broker and client communication |
| JUnit 5 | Unit and integration testing |
| Docker | Containerisation |
| Docker Compose | Multi-broker deployment |
| Prometheus | Metrics collection |
| Grafana | Monitoring and visualisation |
| Python | Benchmarking and data analysis |

## Development Roadmap

| Milestone | Scope | Status |
|---|---|---|
| M1 | Persistent Storage Engine | In progress |
| M2 | Network Transport and Protocol | Planned |
| M3 | Single Broker Runtime | Planned |
| M4 | Cluster Coordination and Election | Planned |
| M5 | Replication and Failover | Planned |
| M6 | Consumer Groups | Planned |
| M7 | Deployment, Observability and Benchmarking | Planned |

Each milestone has defined acceptance criteria and must pass its relevant test suite before subsequent components are introduced.

## Testing and Reliability

Testing is designed to cover correctness under both normal operation and failure conditions.

Planned coverage includes:

- Concurrent producers and consumers.
- Message ordering within partitions.
- Offset persistence and recovery.
- Partial writes and storage recovery.
- Broker crashes and restarts.
- Network partitions and disconnections.
- Replication lag and stale replicas.
- Leader election and fencing.
- Consumer group recovery.
- Resource management and concurrency safety.

Fault-injection and integration tests will complement unit testing.

## Performance Evaluation

Performance will be evaluated through reproducible benchmarks measuring:

| Metric | Measurement |
|---|---|
| Producer throughput | Messages per second |
| Consumer throughput | Messages per second |
| End-to-end latency | P50, P95, P99 |
| Replication lag | Offset difference |
| Recovery time | Time to restore service |
| Resource utilisation | CPU and memory |
| Storage performance | Disk throughput |

Benchmark results will include workload characteristics, hardware configuration, test methodology, and measured results.

## Getting Started

### Prerequisites

- JDK 21
- Git
- Docker (for cluster deployment)

Gradle is managed through the project's Gradle Wrapper.

### Clone

```bash
git clone https://github.com/YOUR_USERNAME/streamforge.git
cd streamforge
```

### Verify Java

```bash
java -version
```

### Build

**Windows:**

```powershell
.\gradlew.bat build
```

**Linux / macOS:**

```bash
./gradlew build
```

### Run tests

**Windows:**

```powershell
.\gradlew.bat test
```

**Linux / macOS:**

```bash
./gradlew test
```

Detailed execution and deployment instructions will be maintained as the corresponding components become available.

## Engineering Principles

- Correctness over premature optimisation.
- Explicit concurrency and state management.
- Defined failure and recovery semantics.
- Separation of concerns across system components.
- Reproducible testing and benchmarking.
- Documented architectural decisions and trade-offs.

## Scope and Limitations

StreamForge is an independent engineering project intended to explore distributed systems design and implementation.

It is not currently a production-ready messaging platform or a drop-in replacement for Apache Kafka. Reliability, consistency, and performance claims will be based on implemented functionality and reproducible tests.

## License

To be determined.

---

**StreamForge**  
*Distributed event streaming, engineered from first principles.*

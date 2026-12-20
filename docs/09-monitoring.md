# Monitoring, Metrics, and Logging (Planned — M7)

## Current State

StreamForge currently has no structured logging or metrics collection. Error handling uses exception propagation; diagnostic output is limited to test assertions.

## Planned Metrics

### Broker Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `broker.role` | Gauge | Current role (FOLLOWER=0, CANDIDATE=1, CONTROLLER=2) |
| `broker.term` | Gauge | Current election term |
| `broker.controller_id` | Gauge | Known controller ID (-1 if none) |
| `broker.uptime_ms` | Counter | Time since broker start |

### Storage Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `log.append_rate` | Counter | Records appended per second |
| `log.bytes_written` | Counter | Bytes written to log |
| `log.segment_count` | Gauge | Active segments per partition |
| `log.next_offset` | Gauge | LEO per partition |

### Replication Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `replication.high_watermark` | Gauge | HW per partition |
| `replication.lag` | Gauge | LEO - fetchOffset per replica |
| `replication.isr_size` | Gauge | ISR member count per partition |
| `replication.fetch_rate` | Counter | Replica fetches per second |

### Network Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `network.connections_active` | Gauge | Active client connections |
| `network.requests_rate` | Counter | Requests per second by API key |
| `network.errors_rate` | Counter | Error responses per second by error code |
| `network.bytes_in` | Counter | Bytes received |
| `network.bytes_out` | Counter | Bytes sent |

### Election Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `election.count` | Counter | Elections started |
| `election.wins` | Counter | Elections won |
| `election.duration_ms` | Histogram | Time to complete election |
| `election.failovers` | Counter | Partition leader failovers |

## Implementation Approach

### Option A: JMX (Recommended for Portfolio)

Use `java.lang.management` MBeans to expose metrics. Zero external dependencies.

```java
public interface BrokerMetricsMXBean {
    String getRole();
    long getTerm();
    int getControllerId();
    long getAppendRate();
}
```

Advantages: Standard Java, works with VisualVM and JConsole, no library overhead.

### Option B: Micrometer + Prometheus

Add Micrometer for structured metrics collection and expose a Prometheus scrape endpoint.

Advantages: Industry standard, Grafana dashboards. Disadvantage: adds dependencies.

### Recommended: Option A for core + a simple JSON `/metrics` HTTP endpoint for demonstration.

## Logging

### Planned Approach

Use `java.util.logging` (JUL) or SLF4J facade:
- INFO: Election events, leader changes, ISR changes.
- WARN: Heartbeat failures, replication lag, checkpoint recovery.
- ERROR: Corrupt records, unrecoverable I/O failures.
- DEBUG: Individual fetch/produce operations, vote requests.

### Structured Log Events

```
[broker-0] [ELECTION] Term advanced to 5, role=CANDIDATE
[broker-0] [FAILOVER] Partition test-topic/0: new leader=1, epoch=3
[broker-0] [ISR] Partition test-topic/0: ISR shrunk to [0, 1]
[broker-0] [REPLICATION] Partition test-topic/0: truncated to offset 42
```

# Performance Benchmarking (Planned — M7)

## Objectives

Measure and report StreamForge's throughput, latency, and fault tolerance characteristics with honest, reproducible benchmarks. No fabricated results.

## Benchmark Suite

### 1. Single-Broker Throughput

**Setup**: 1 broker, 1 topic, 1 partition.

| Test | Metric | Method |
|------|--------|--------|
| Produce throughput | Records/sec, MB/sec | Burst-produce N records (100B each), measure wall time |
| Fetch throughput | Records/sec, MB/sec | Produce N records, then fetch all, measure wall time |
| Produce latency | p50, p95, p99 | Produce records one at a time, measure round-trip |

### 2. Multi-Broker Throughput

**Setup**: 3 brokers, 1 topic, 3 partitions, RF=3.

| Test | Metric | Method |
|------|--------|--------|
| Replicated produce throughput | Records/sec | Produce to leader, measure after HW advance |
| End-to-end latency | Producer send → consumer visible | Produce, poll until HW covers the offset |
| Multi-partition produce | Records/sec across partitions | Round-robin produce to all partitions |

### 3. Failover Benchmarks

| Test | Metric | Method |
|------|--------|--------|
| Failover detection time | ms | Kill leader, measure time until new leader elected |
| Failover recovery time | ms | Kill leader, measure time until new leader accepts produces |
| Total unavailability window | ms | Kill leader, measure time from last successful produce to first successful produce on new leader |

### 4. Storage Benchmarks

| Test | Metric | Method |
|------|--------|--------|
| Sequential write throughput | MB/sec | Append N records to CommitLog, measure wall time |
| Sequential read throughput | MB/sec | Read N records sequentially, measure wall time |
| Index lookup time | ns | Lookup random offsets via OffsetIndex |
| Segment roll latency | ms | Measure time to create new segment |

## Implementation

### Benchmark Module

The `benchmark/` Gradle module is reserved. Implementation uses plain Java (no JMH dependency) for simplicity:

```java
public class ProduceBenchmark {
    public static void main(String[] args) {
        // Parse: recordCount, recordSize, brokerHost, brokerPort
        // Warmup: produce 1000 records
        // Measure: produce N records, capture nanoTime before/after
        // Report: total time, records/sec, MB/sec, latency percentiles
    }
}
```

### Result Format

```
=== StreamForge Benchmark Results ===
Date: 2024-XX-XX
Configuration: 3 brokers, 1 topic, 3 partitions, RF=3

Single-Broker Produce:
  Records:     1,000,000
  Record size: 100 bytes
  Throughput:  XX,XXX records/sec (XX.X MB/sec)
  Latency p50: X.XX ms
  Latency p99: X.XX ms

Failover:
  Detection:   XXX ms
  Recovery:    XXX ms
  Unavailable: XXX ms
```

### Reporting Rules

- All results are measured, not projected.
- Record the hardware/environment (CPU, RAM, disk type, OS).
- Report both single-run and average of 3 runs.
- Include standard deviation for latency measurements.
- Do not compare to Kafka (different scope and maturity).
- Do not claim "production-ready" throughput numbers.

## Acceptance Criteria

1. `./gradlew :benchmark:run` executes the benchmark suite.
2. Results are printed to stdout in a parseable format.
3. A summary document in `docs/benchmark-results.md` with actual measured numbers.
4. No fabricated or extrapolated results.

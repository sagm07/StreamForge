# StreamForge Benchmark Results

## Environment

- **OS**: Windows 11
- **Java**: 21 (Temurin)
- **Mode**: Single-broker, in-process, localhost loopback
- **Date**: 2026-12-20

## Single-Broker Produce + Fetch

**Configuration**: 1 broker, 1 topic, 1 partition, no replication.

| Metric | Value |
|--------|-------|
| Metric | Run 1 (50K) | Run 2 (100K) |
|--------|-------------|--------------|
| Record count | 50,000 | 100,000 |
| Record size | 100 bytes | 100 bytes |
| **Produce throughput** | **4,975 records/sec** | **4,868 records/sec** |
| Produce throughput | 0.47 MB/sec | 0.46 MB/sec |
| Produce latency p50 | 0.183 ms | 0.191 ms |
| Produce latency p95 | 0.279 ms | 0.281 ms |
| Produce latency p99 | 0.347 ms | 0.406 ms |
| **Fetch throughput** | **3,392 records/sec** | **3,072 records/sec** |
| Fetch throughput | 0.32 MB/sec | 0.29 MB/sec |
| Records fetched | 51,000 | 101,000 |

## Notes

- These are single-record-per-request benchmarks measuring round-trip latency over localhost TCP. Batching would significantly increase throughput.
- Fetch throughput is bounded by the 100-record batch size per fetch request.
- Results are measured, not projected. Run on different hardware or with different record sizes to compare.
- This is a portfolio project demonstrating distributed systems fundamentals, not a production message broker. Throughput comparisons with Apache Kafka are not meaningful given the difference in scope and optimization.

## Reproduce

```bash
./gradlew :benchmark:run --args="50000 100"
```

package com.streamforge.benchmark;

import com.streamforge.broker.BrokerServer;
import com.streamforge.broker.BrokerServer.BrokerConfig;
import com.streamforge.client.BrokerClient;
import com.streamforge.common.errors.ErrorCode;
import com.streamforge.common.protocol.request.ProduceRequest;
import com.streamforge.common.protocol.response.ProduceResponse;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

public final class ProduceBenchmark {

    private static final int WARMUP_RECORDS = 1_000;
    private static final int DEFAULT_RECORD_COUNT = 100_000;
    private static final int DEFAULT_RECORD_SIZE = 100;

    public static void main(String[] args) throws Exception {
        int recordCount = args.length > 0 ? Integer.parseInt(args[0]) : DEFAULT_RECORD_COUNT;
        int recordSize = args.length > 1 ? Integer.parseInt(args[1]) : DEFAULT_RECORD_SIZE;

        Path dataDir = Files.createTempDirectory("streamforge-bench");

        System.out.println("=== StreamForge Produce Benchmark ===");
        System.out.println("Records:     " + recordCount);
        System.out.println("Record size: " + recordSize + " bytes");
        System.out.println();

        BrokerServer broker = BrokerServer.start(new BrokerConfig(dataDir, 0));
        int port = broker.port();

        try (BrokerClient client = BrokerClient.connect("localhost", port)) {
            client.createTopic("bench-topic", 1);

            byte[] value = new byte[recordSize];
            Arrays.fill(value, (byte) 'x');
            byte[] key = "key".getBytes(StandardCharsets.UTF_8);

            System.out.println("Warming up (" + WARMUP_RECORDS + " records)...");
            for (int i = 0; i < WARMUP_RECORDS; i++) {
                var rec = new ProduceRequest.ProduceRecord(System.currentTimeMillis(), key, value);
                client.produce(new ProduceRequest("bench-topic", 0, List.of(rec)));
            }

            System.out.println("Benchmarking produce throughput...");
            long[] latencies = new long[recordCount];
            long startNs = System.nanoTime();

            for (int i = 0; i < recordCount; i++) {
                long recStart = System.nanoTime();
                var rec = new ProduceRequest.ProduceRecord(System.currentTimeMillis(), key, value);
                ProduceResponse resp = client.produce(new ProduceRequest("bench-topic", 0, List.of(rec)));
                latencies[i] = System.nanoTime() - recStart;

                if (resp.errorCode() != ErrorCode.NONE) {
                    System.err.println("Error at record " + i + ": " + resp.errorCode());
                    return;
                }
            }

            long totalNs = System.nanoTime() - startNs;
            double totalSec = totalNs / 1_000_000_000.0;
            double recordsPerSec = recordCount / totalSec;
            double mbPerSec = (recordCount * (long) recordSize) / (1024.0 * 1024.0) / totalSec;

            Arrays.sort(latencies);
            double p50 = latencies[(int) (recordCount * 0.50)] / 1_000_000.0;
            double p95 = latencies[(int) (recordCount * 0.95)] / 1_000_000.0;
            double p99 = latencies[(int) (recordCount * 0.99)] / 1_000_000.0;

            System.out.println();
            System.out.println("=== Results ===");
            System.out.printf("Total time:  %.2f s%n", totalSec);
            System.out.printf("Throughput:  %,.0f records/sec%n", recordsPerSec);
            System.out.printf("Throughput:  %.2f MB/sec%n", mbPerSec);
            System.out.printf("Latency p50: %.3f ms%n", p50);
            System.out.printf("Latency p95: %.3f ms%n", p95);
            System.out.printf("Latency p99: %.3f ms%n", p99);

            System.out.println();
            System.out.println("Benchmarking fetch throughput...");
            long fetchStart = System.nanoTime();
            long offset = 0;
            long fetched = 0;
            while (offset < WARMUP_RECORDS + recordCount) {
                var fetchResp = client.fetch("bench-topic", 0, offset, 100);
                if (fetchResp.records().isEmpty()) break;
                fetched += fetchResp.records().size();
                offset = fetchResp.records().get(fetchResp.records().size() - 1).offset() + 1;
            }
            long fetchTotalNs = System.nanoTime() - fetchStart;
            double fetchSec = fetchTotalNs / 1_000_000_000.0;
            double fetchRecordsPerSec = fetched / fetchSec;
            double fetchMbPerSec = (fetched * recordSize) / (1024.0 * 1024.0) / fetchSec;

            System.out.printf("Fetched:     %,d records%n", fetched);
            System.out.printf("Throughput:  %,.0f records/sec%n", fetchRecordsPerSec);
            System.out.printf("Throughput:  %.2f MB/sec%n", fetchMbPerSec);
        } finally {
            broker.close();
            deleteRecursive(dataDir);
        }
    }

    private static void deleteRecursive(Path path) {
        try (var stream = Files.walk(path)) {
            stream.sorted(java.util.Comparator.reverseOrder())
                    .forEach(p -> { try { Files.delete(p); } catch (Exception ignored) {} });
        } catch (Exception ignored) {}
    }
}

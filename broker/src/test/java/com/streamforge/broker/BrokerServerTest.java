package com.streamforge.broker;

import com.streamforge.broker.BrokerServer.BrokerConfig;
import com.streamforge.common.errors.ErrorCode;
import com.streamforge.common.protocol.ApiKeys;
import com.streamforge.common.protocol.RequestHeader;
import com.streamforge.common.protocol.ResponseHeader;
import com.streamforge.common.protocol.request.FetchRequest;
import com.streamforge.common.protocol.request.ProduceRequest;
import com.streamforge.common.protocol.response.CreateTopicResponse;
import com.streamforge.common.protocol.response.FetchResponse;
import com.streamforge.common.protocol.response.MetadataResponse;
import com.streamforge.common.protocol.response.ProduceResponse;
import com.streamforge.network.transport.NioClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class BrokerServerTest {

    @TempDir
    Path tempDir;

    private BrokerServer broker;

    @BeforeEach
    void setUp() {
        BrokerConfig config = new BrokerConfig(tempDir, 0, 1024 * 1024, 4096);
        broker = BrokerServer.start(config);
    }

    @AfterEach
    void tearDown() {
        broker.close();
    }

    @Test
    void createTopicReturnsSuccess() {
        try (NioClient client = NioClient.connect("localhost", broker.port())) {
            CreateTopicResponse resp = sendCreateTopic(client, "orders", 3);
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.NONE);
        }
    }

    @Test
    void createDuplicateTopicReturnsError() {
        try (NioClient client = NioClient.connect("localhost", broker.port())) {
            sendCreateTopic(client, "orders", 3);
            CreateTopicResponse resp = sendCreateTopic(client, "orders", 3);
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.TOPIC_ALREADY_EXISTS);
        }
    }

    @Test
    void createTopicWithInvalidPartitionCount() {
        try (NioClient client = NioClient.connect("localhost", broker.port())) {
            CreateTopicResponse resp = sendCreateTopic(client, "orders", 0);
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.INVALID_REQUEST);
        }
    }

    @Test
    void produceAndFetchSingleRecord() {
        try (NioClient client = NioClient.connect("localhost", broker.port())) {
            sendCreateTopic(client, "events", 1);

            ProduceResponse produceResp = sendProduce(client, "events", 0,
                    List.of(record("key1", "value1")));
            assertThat(produceResp.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(produceResp.baseOffset()).isEqualTo(0L);

            FetchResponse fetchResp = sendFetch(client, "events", 0, 0L, 10);
            assertThat(fetchResp.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(fetchResp.records()).hasSize(1);
            assertThat(fetchResp.records().get(0).offset()).isEqualTo(0L);
            assertThat(fetchResp.records().get(0).key()).isEqualTo(bytes("key1"));
            assertThat(fetchResp.records().get(0).value()).isEqualTo(bytes("value1"));
        }
    }

    @Test
    void produceMultipleRecordsAndFetchAll() {
        try (NioClient client = NioClient.connect("localhost", broker.port())) {
            sendCreateTopic(client, "logs", 1);

            List<ProduceRequest.ProduceRecord> records = List.of(
                    record("k0", "v0"),
                    record("k1", "v1"),
                    record("k2", "v2")
            );
            ProduceResponse resp = sendProduce(client, "logs", 0, records);
            assertThat(resp.baseOffset()).isEqualTo(0L);

            FetchResponse fetch = sendFetch(client, "logs", 0, 0L, 100);
            assertThat(fetch.records()).hasSize(3);
            for (int i = 0; i < 3; i++) {
                assertThat(fetch.records().get(i).offset()).isEqualTo(i);
                assertThat(fetch.records().get(i).key()).isEqualTo(bytes("k" + i));
            }
        }
    }

    @Test
    void fetchFromOffset() {
        try (NioClient client = NioClient.connect("localhost", broker.port())) {
            sendCreateTopic(client, "data", 1);

            for (int i = 0; i < 5; i++) {
                sendProduce(client, "data", 0, List.of(record("k" + i, "v" + i)));
            }

            FetchResponse fetch = sendFetch(client, "data", 0, 3L, 100);
            assertThat(fetch.records()).hasSize(2);
            assertThat(fetch.records().get(0).offset()).isEqualTo(3L);
            assertThat(fetch.records().get(1).offset()).isEqualTo(4L);
        }
    }

    @Test
    void fetchLimitedByMaxRecords() {
        try (NioClient client = NioClient.connect("localhost", broker.port())) {
            sendCreateTopic(client, "stream", 1);

            for (int i = 0; i < 10; i++) {
                sendProduce(client, "stream", 0, List.of(record("k" + i, "v" + i)));
            }

            FetchResponse fetch = sendFetch(client, "stream", 0, 0L, 3);
            assertThat(fetch.records()).hasSize(3);
            assertThat(fetch.records().get(0).offset()).isEqualTo(0L);
            assertThat(fetch.records().get(2).offset()).isEqualTo(2L);
        }
    }

    @Test
    void fetchFromEmptyTopicReturnsEmptyList() {
        try (NioClient client = NioClient.connect("localhost", broker.port())) {
            sendCreateTopic(client, "empty", 1);

            FetchResponse fetch = sendFetch(client, "empty", 0, 0L, 10);
            assertThat(fetch.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(fetch.records()).isEmpty();
        }
    }

    @Test
    void produceToNonExistentTopicReturnsError() {
        try (NioClient client = NioClient.connect("localhost", broker.port())) {
            ProduceResponse resp = sendProduce(client, "ghost", 0,
                    List.of(record("k", "v")));
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.UNKNOWN_TOPIC);
        }
    }

    @Test
    void fetchFromNonExistentTopicReturnsError() {
        try (NioClient client = NioClient.connect("localhost", broker.port())) {
            FetchResponse resp = sendFetch(client, "ghost", 0, 0L, 10);
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.UNKNOWN_TOPIC);
        }
    }

    @Test
    void produceToInvalidPartitionReturnsError() {
        try (NioClient client = NioClient.connect("localhost", broker.port())) {
            sendCreateTopic(client, "t", 2);

            ProduceResponse resp = sendProduce(client, "t", 5,
                    List.of(record("k", "v")));
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.INVALID_PARTITION);
        }
    }

    @Test
    void fetchFromInvalidPartitionReturnsError() {
        try (NioClient client = NioClient.connect("localhost", broker.port())) {
            sendCreateTopic(client, "t", 2);

            FetchResponse resp = sendFetch(client, "t", 5, 0L, 10);
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.INVALID_PARTITION);
        }
    }

    @Test
    void metadataForSpecificTopic() {
        try (NioClient client = NioClient.connect("localhost", broker.port())) {
            sendCreateTopic(client, "metrics", 4);

            MetadataResponse resp = sendMetadata(client, "metrics");
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(resp.topics()).hasSize(1);
            assertThat(resp.topics().get(0).topicName()).isEqualTo("metrics");
            assertThat(resp.topics().get(0).partitionCount()).isEqualTo(4);
        }
    }

    @Test
    void metadataForAllTopics() {
        try (NioClient client = NioClient.connect("localhost", broker.port())) {
            sendCreateTopic(client, "a", 1);
            sendCreateTopic(client, "b", 2);
            sendCreateTopic(client, "c", 3);

            MetadataResponse resp = sendMetadata(client, "");
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(resp.topics()).hasSize(3);
        }
    }

    @Test
    void metadataForNonExistentTopic() {
        try (NioClient client = NioClient.connect("localhost", broker.port())) {
            MetadataResponse resp = sendMetadata(client, "ghost");
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.UNKNOWN_TOPIC);
        }
    }

    @Test
    void produceAcrossMultiplePartitions() {
        try (NioClient client = NioClient.connect("localhost", broker.port())) {
            sendCreateTopic(client, "multi", 3);

            sendProduce(client, "multi", 0, List.of(record("p0", "v0")));
            sendProduce(client, "multi", 1, List.of(record("p1", "v1")));
            sendProduce(client, "multi", 2, List.of(record("p2", "v2")));

            for (int p = 0; p < 3; p++) {
                FetchResponse fetch = sendFetch(client, "multi", p, 0L, 10);
                assertThat(fetch.records()).hasSize(1);
                assertThat(fetch.records().get(0).key()).isEqualTo(bytes("p" + p));
            }
        }
    }

    @Test
    void produceWithNullKeyAndValue() {
        try (NioClient client = NioClient.connect("localhost", broker.port())) {
            sendCreateTopic(client, "nulls", 1);

            ProduceRequest.ProduceRecord rec = new ProduceRequest.ProduceRecord(
                    System.currentTimeMillis(), null, null);
            sendProduce(client, "nulls", 0, List.of(rec));

            FetchResponse fetch = sendFetch(client, "nulls", 0, 0L, 10);
            assertThat(fetch.records()).hasSize(1);
            assertThat(fetch.records().get(0).key()).isNull();
            assertThat(fetch.records().get(0).value()).isNull();
        }
    }

    @Test
    void concurrentProducersToSamePartition() throws Exception {
        sendCreateTopic(NioClient.connect("localhost", broker.port()), "concurrent", 1);

        int threadCount = 4;
        int recordsPerThread = 50;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch latch = new CountDownLatch(threadCount);
        CopyOnWriteArrayList<Long> allOffsets = new CopyOnWriteArrayList<>();

        for (int t = 0; t < threadCount; t++) {
            final int threadId = t;
            executor.submit(() -> {
                try (NioClient client = NioClient.connect("localhost", broker.port())) {
                    for (int i = 0; i < recordsPerThread; i++) {
                        ProduceResponse resp = sendProduce(client, "concurrent", 0,
                                List.of(record("t" + threadId + "-" + i, "val")));
                        allOffsets.add(resp.baseOffset());
                    }
                } finally {
                    latch.countDown();
                }
            });
        }

        assertThat(latch.await(30, TimeUnit.SECONDS)).isTrue();
        executor.shutdown();

        int totalRecords = threadCount * recordsPerThread;
        assertThat(allOffsets).hasSize(totalRecords);

        List<Long> sorted = new ArrayList<>(allOffsets);
        sorted.sort(Long::compareTo);
        for (int i = 0; i < totalRecords; i++) {
            assertThat(sorted.get(i)).isEqualTo(i);
        }

        try (NioClient client = NioClient.connect("localhost", broker.port())) {
            FetchResponse fetch = sendFetch(client, "concurrent", 0, 0L, totalRecords);
            assertThat(fetch.records()).hasSize(totalRecords);
        }
    }

    @Test
    void multipleClientsSequential() {
        try (NioClient c1 = NioClient.connect("localhost", broker.port())) {
            sendCreateTopic(c1, "shared", 1);
            sendProduce(c1, "shared", 0, List.of(record("from-c1", "v1")));
        }

        try (NioClient c2 = NioClient.connect("localhost", broker.port())) {
            sendProduce(c2, "shared", 0, List.of(record("from-c2", "v2")));
            FetchResponse fetch = sendFetch(c2, "shared", 0, 0L, 10);
            assertThat(fetch.records()).hasSize(2);
            assertThat(fetch.records().get(0).key()).isEqualTo(bytes("from-c1"));
            assertThat(fetch.records().get(1).key()).isEqualTo(bytes("from-c2"));
        }
    }

    // --- helpers ---

    private CreateTopicResponse sendCreateTopic(NioClient client, String topic, int partitions) {
        var req = new com.streamforge.common.protocol.request.CreateTopicRequest(topic, partitions);
        ByteBuffer body = req.serialize();
        ByteBuffer resp = sendRaw(client, ApiKeys.CREATE_TOPIC, body);
        ResponseHeader.readFrom(resp);
        return CreateTopicResponse.deserialize(resp);
    }

    private ProduceResponse sendProduce(NioClient client, String topic, int partition,
                                         List<ProduceRequest.ProduceRecord> records) {
        var req = new ProduceRequest(topic, partition, records);
        ByteBuffer resp = sendRaw(client, ApiKeys.PRODUCE, req.serialize());
        ResponseHeader.readFrom(resp);
        return ProduceResponse.deserialize(resp);
    }

    private FetchResponse sendFetch(NioClient client, String topic, int partition,
                                     long offset, int maxRecords) {
        var req = new FetchRequest(topic, partition, offset, maxRecords);
        ByteBuffer resp = sendRaw(client, ApiKeys.FETCH, req.serialize());
        ResponseHeader.readFrom(resp);
        return FetchResponse.deserialize(resp);
    }

    private MetadataResponse sendMetadata(NioClient client, String topic) {
        var req = new com.streamforge.common.protocol.request.MetadataRequest(topic);
        ByteBuffer resp = sendRaw(client, ApiKeys.METADATA, req.serialize());
        ResponseHeader.readFrom(resp);
        return MetadataResponse.deserialize(resp);
    }

    private ByteBuffer sendRaw(NioClient client, ApiKeys apiKey, ByteBuffer body) {
        ByteBuffer request = ByteBuffer.allocate(RequestHeader.SIZE_BYTES + body.remaining());
        new RequestHeader(apiKey, (short) 1, 0).writeTo(request);
        request.put(body);
        request.flip();
        return client.sendAndReceive(request);
    }

    private static ProduceRequest.ProduceRecord record(String key, String value) {
        return new ProduceRequest.ProduceRecord(
                System.currentTimeMillis(),
                key == null ? null : key.getBytes(StandardCharsets.UTF_8),
                value == null ? null : value.getBytes(StandardCharsets.UTF_8));
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}

package com.streamforge.broker.validation;

import com.streamforge.broker.BrokerServer;
import com.streamforge.broker.BrokerServer.BrokerConfig;
import com.streamforge.broker.cluster.BrokerAddress;
import com.streamforge.broker.cluster.BrokerRole;
import com.streamforge.broker.election.ElectionConfig;
import com.streamforge.broker.replication.PartitionInfo;
import com.streamforge.broker.topic.TopicPartition;
import com.streamforge.client.BrokerClient;
import com.streamforge.common.errors.ErrorCode;
import com.streamforge.common.protocol.request.*;
import com.streamforge.common.protocol.response.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class ThreeBrokerValidationTest {

    @TempDir Path tempDir;
    private final Map<Integer, BrokerServer> brokers = new HashMap<>();
    private final ElectionConfig electionConfig = new ElectionConfig(100, 500, 1500);
    private List<BrokerAddress> peers;

    private void startCluster(int count) {
        for (int i = 0; i < count; i++) {
            Path dataDir = tempDir.resolve("broker-" + i);
            BrokerConfig config = new BrokerConfig(dataDir, 0);
            BrokerServer broker = BrokerServer.start(config);
            broker.joinCluster(i, List.of(), electionConfig, dataDir, false);
            brokers.put(i, broker);
        }

        peers = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            peers.add(new BrokerAddress(i, "localhost", brokers.get(i).clusterPort()));
        }

        for (var broker : brokers.values()) {
            broker.clusterManager().setPeers(peers);
            broker.updatePeers(peers);
            broker.clusterManager().start();
            broker.startReplicaFetcher();
        }
    }

    @AfterEach
    void tearDown() {
        brokers.values().forEach(b -> { try { b.close(); } catch (Exception ignored) {} });
        brokers.clear();
    }

    private int waitForController(long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            for (var entry : brokers.entrySet()) {
                if (entry.getValue().clusterManager() != null
                        && entry.getValue().clusterManager().role() == BrokerRole.CONTROLLER) {
                    return entry.getKey();
                }
            }
            Thread.sleep(50);
        }
        throw new AssertionError("No controller elected within " + timeoutMs + "ms");
    }

    private int findPartitionLeader(String topic, int partition) {
        TopicPartition tp = new TopicPartition(topic, partition);
        for (var entry : brokers.entrySet()) {
            var info = entry.getValue().clusterManager().partitionRegistry().get(tp);
            if (info != null && info.isLeader(entry.getKey())) {
                return entry.getKey();
            }
        }
        return -1;
    }

    private void waitForTopicOnAllBrokers(String topic, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            boolean allHave = brokers.values().stream()
                    .allMatch(b -> b.topicManager().topicExists(topic));
            if (allHave) return;
            Thread.sleep(100);
        }
        throw new AssertionError("Not all brokers have topic " + topic);
    }

    // ===== PHASE 2: Three-Broker Validation =====

    @Test
    @Order(1)
    void clusterElectsControllerAndAllBrokersAgree() throws Exception {
        startCluster(3);
        int controllerId = waitForController(10_000);
        assertThat(controllerId).isBetween(0, 2);

        Thread.sleep(500);
        for (var entry : brokers.entrySet()) {
            var cm = entry.getValue().clusterManager();
            assertThat(cm.hasController())
                    .as("Broker %d should have a controller", entry.getKey())
                    .isTrue();
        }
    }

    @Test
    @Order(2)
    void createTopicWithMultiplePartitionsAndProduceRecords() throws Exception {
        startCluster(3);
        int controllerId = waitForController(10_000);

        try (BrokerClient client = BrokerClient.connect("localhost", brokers.get(controllerId).port())) {
            var resp = client.createTopic("validation-topic", 3);
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.NONE);
        }

        waitForTopicOnAllBrokers("validation-topic", 5000);

        for (int p = 0; p < 3; p++) {
            int leaderId = findPartitionLeader("validation-topic", p);
            assertThat(leaderId).as("Partition %d should have a leader", p).isNotEqualTo(-1);
            try (BrokerClient client = BrokerClient.connect("localhost", brokers.get(leaderId).port())) {
                for (int i = 0; i < 5; i++) {
                    var rec = new ProduceRequest.ProduceRecord(
                            System.currentTimeMillis(),
                            ("key-" + p + "-" + i).getBytes(StandardCharsets.UTF_8),
                            ("val-" + p + "-" + i).getBytes(StandardCharsets.UTF_8));
                    ProduceResponse resp = client.produce(
                            new ProduceRequest("validation-topic", p, List.of(rec)));
                    assertThat(resp.errorCode()).isEqualTo(ErrorCode.NONE);
                }
            }
        }
    }

    @Test
    @Order(3)
    void replicationVerifiedAcrossAllBrokers() throws Exception {
        startCluster(3);
        int controllerId = waitForController(10_000);

        try (BrokerClient client = BrokerClient.connect("localhost", brokers.get(controllerId).port())) {
            client.createTopic("repl-topic", 1);
        }
        waitForTopicOnAllBrokers("repl-topic", 5000);

        int leaderId = -1;
        for (var entry : brokers.entrySet()) {
            var info = entry.getValue().clusterManager().partitionRegistry()
                    .get(new TopicPartition("repl-topic", 0));
            if (info != null && info.isLeader(entry.getKey())) {
                leaderId = entry.getKey();
                break;
            }
        }
        assertThat(leaderId).isNotEqualTo(-1);

        try (BrokerClient client = BrokerClient.connect("localhost", brokers.get(leaderId).port())) {
            for (int i = 0; i < 10; i++) {
                var rec = new ProduceRequest.ProduceRecord(
                        System.currentTimeMillis(),
                        ("k" + i).getBytes(StandardCharsets.UTF_8),
                        ("v" + i).getBytes(StandardCharsets.UTF_8));
                client.produce(new ProduceRequest("repl-topic", 0, List.of(rec)));
            }
        }

        // Wait for replication
        TopicPartition tp = new TopicPartition("repl-topic", 0);
        long deadline = System.currentTimeMillis() + 10_000;
        while (System.currentTimeMillis() < deadline) {
            boolean allReplicated = brokers.values().stream()
                    .allMatch(b -> {
                        var log = b.topicManager().getLog(tp);
                        return log != null && log.nextOffset() >= 10;
                    });
            if (allReplicated) break;
            Thread.sleep(200);
        }

        for (var entry : brokers.entrySet()) {
            var log = entry.getValue().topicManager().getLog(tp);
            assertThat(log.nextOffset())
                    .as("Broker %d should have all 10 records", entry.getKey())
                    .isEqualTo(10);
        }
    }

    @Test
    @Order(4)
    void consumerGroupJoinSyncAndOffsetCommit() throws Exception {
        startCluster(3);
        int controllerId = waitForController(10_000);

        try (BrokerClient client = BrokerClient.connect("localhost", brokers.get(controllerId).port())) {
            client.createTopic("cg-topic", 2);

            // Produce some records
            for (int p = 0; p < 2; p++) {
                for (int i = 0; i < 5; i++) {
                    var rec = new ProduceRequest.ProduceRecord(
                            System.currentTimeMillis(), null,
                            ("msg-" + p + "-" + i).getBytes(StandardCharsets.UTF_8));
                    client.produce(new ProduceRequest("cg-topic", p, List.of(rec)));
                }
            }
        }

        // Two consumers join via two separate connections
        try (BrokerClient c1 = BrokerClient.connect("localhost", brokers.get(controllerId).port());
             BrokerClient c2 = BrokerClient.connect("localhost", brokers.get(controllerId).port())) {

            JoinGroupResponse j1 = c1.joinGroup("test-cg", "c1", List.of("cg-topic"));
            assertThat(j1.errorCode()).isEqualTo(ErrorCode.NONE);

            JoinGroupResponse j2 = c2.joinGroup("test-cg", "c2", List.of("cg-topic"));
            assertThat(j2.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(j2.members()).containsExactly("c1", "c2");

            // Leader assigns partitions
            var assignments = List.of(
                    new SyncGroupRequest.Assignment("c1",
                            List.of(new SyncGroupRequest.TopicPartitionAssignment("cg-topic", 0))),
                    new SyncGroupRequest.Assignment("c2",
                            List.of(new SyncGroupRequest.TopicPartitionAssignment("cg-topic", 1)))
            );
            SyncGroupResponse s1 = c1.syncGroup(
                    new SyncGroupRequest("test-cg", "c1", j2.generationId(), assignments));
            assertThat(s1.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(s1.assignments()).hasSize(1);

            SyncGroupResponse s2 = c2.syncGroup(
                    new SyncGroupRequest("test-cg", "c2", j2.generationId(), List.of()));
            assertThat(s2.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(s2.assignments()).hasSize(1);

            // Commit offsets
            OffsetCommitResponse commitResp = c1.commitOffsets(
                    new OffsetCommitRequest("test-cg", "c1", j2.generationId(),
                            List.of(new OffsetCommitRequest.PartitionOffset("cg-topic", 0, 3))));
            assertThat(commitResp.errorCode()).isEqualTo(ErrorCode.NONE);

            // Fetch committed offset
            OffsetFetchResponse fetchResp = c1.fetchOffsets(
                    new OffsetFetchRequest("test-cg",
                            List.of(new OffsetFetchRequest.TopicPartitionKey("cg-topic", 0))));
            assertThat(fetchResp.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(fetchResp.offsets().get(0).offset()).isEqualTo(3);

            // Leave group
            LeaveGroupResponse leaveResp = c1.leaveGroup("test-cg", "c1");
            assertThat(leaveResp.errorCode()).isEqualTo(ErrorCode.NONE);
        }
    }

    @Test
    @Order(5)
    void leaderFailoverAndRecovery() throws Exception {
        startCluster(3);
        int controllerId = waitForController(10_000);

        try (BrokerClient client = BrokerClient.connect("localhost", brokers.get(controllerId).port())) {
            client.createTopic("failover-topic", 1);
        }
        waitForTopicOnAllBrokers("failover-topic", 5000);

        TopicPartition tp = new TopicPartition("failover-topic", 0);
        PartitionInfo info = brokers.get(controllerId).clusterManager().partitionRegistry().get(tp);
        int originalLeader = info.leader();

        // Produce records to original leader
        try (BrokerClient client = BrokerClient.connect("localhost", brokers.get(originalLeader).port())) {
            for (int i = 0; i < 5; i++) {
                var rec = new ProduceRequest.ProduceRecord(
                        System.currentTimeMillis(), null,
                        ("before-failover-" + i).getBytes(StandardCharsets.UTF_8));
                client.produce(new ProduceRequest("failover-topic", 0, List.of(rec)));
            }
        }

        // Wait for replication to all followers
        long replDeadline = System.currentTimeMillis() + 10_000;
        while (System.currentTimeMillis() < replDeadline) {
            boolean allReplicated = brokers.entrySet().stream()
                    .filter(e -> e.getKey() != originalLeader)
                    .allMatch(e -> {
                        var log = e.getValue().topicManager().getLog(tp);
                        return log != null && log.nextOffset() >= 5;
                    });
            if (allReplicated) break;
            Thread.sleep(100);
        }

        // Kill the leader
        brokers.get(originalLeader).close();
        brokers.remove(originalLeader);

        // Wait for new controller if needed
        long deadline = System.currentTimeMillis() + 15_000;
        int newControllerId = -1;
        while (System.currentTimeMillis() < deadline) {
            for (var entry : brokers.entrySet()) {
                if (entry.getValue().clusterManager() != null
                        && entry.getValue().clusterManager().role() == BrokerRole.CONTROLLER) {
                    newControllerId = entry.getKey();
                    break;
                }
            }
            if (newControllerId >= 0) break;
            Thread.sleep(100);
        }
        assertThat(newControllerId).isNotEqualTo(-1);

        // Wait for new leader
        deadline = System.currentTimeMillis() + 10_000;
        int newLeader = -1;
        while (System.currentTimeMillis() < deadline) {
            var newInfo = brokers.get(newControllerId).clusterManager().partitionRegistry().get(tp);
            if (newInfo != null && newInfo.leader() != originalLeader
                    && brokers.containsKey(newInfo.leader())) {
                newLeader = newInfo.leader();
                break;
            }
            Thread.sleep(100);
        }
        assertThat(newLeader).isNotEqualTo(-1);
        assertThat(newLeader).isNotEqualTo(originalLeader);

        // Produce to new leader — retry until the new leader accepts writes.
        // After failover, the new controller must propagate updated partition
        // assignments via heartbeats before the new leader accepts produces.
        deadline = System.currentTimeMillis() + 15_000;
        boolean produced = false;
        while (System.currentTimeMillis() < deadline) {
            try (BrokerClient client = BrokerClient.connect("localhost", brokers.get(newLeader).port())) {
                var rec = new ProduceRequest.ProduceRecord(
                        System.currentTimeMillis(), null,
                        "after-failover".getBytes(StandardCharsets.UTF_8));
                ProduceResponse resp = client.produce(
                        new ProduceRequest("failover-topic", 0, List.of(rec)));
                if (resp.errorCode() == ErrorCode.NONE) {
                    produced = true;
                    break;
                }
            } catch (Exception e) {
                // Connection or timeout — retry
            }
            Thread.sleep(200);
        }
        assertThat(produced).as("Should produce after failover").isTrue();
    }

    // ===== PHASE 3: Reliability =====

    @Test
    @Order(6)
    void concurrentProducersToSamePartition() throws Exception {
        startCluster(3);
        int controllerId = waitForController(10_000);

        try (BrokerClient client = BrokerClient.connect("localhost", brokers.get(controllerId).port())) {
            client.createTopic("concurrent-topic", 1);
        }
        waitForTopicOnAllBrokers("concurrent-topic", 5000);

        int leaderId = findPartitionLeader("concurrent-topic", 0);
        assertThat(leaderId).isNotEqualTo(-1);

        int numProducers = 5;
        int recordsPerProducer = 20;
        ExecutorService executor = Executors.newFixedThreadPool(numProducers);
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger errorCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(numProducers);

        for (int p = 0; p < numProducers; p++) {
            final int producerId = p;
            executor.submit(() -> {
                try (BrokerClient client = BrokerClient.connect("localhost",
                        brokers.get(leaderId).port())) {
                    for (int i = 0; i < recordsPerProducer; i++) {
                        var rec = new ProduceRequest.ProduceRecord(
                                System.currentTimeMillis(),
                                ("producer-" + producerId + "-key-" + i).getBytes(StandardCharsets.UTF_8),
                                ("value-" + i).getBytes(StandardCharsets.UTF_8));
                        ProduceResponse resp = client.produce(
                                new ProduceRequest("concurrent-topic", 0, List.of(rec)));
                        if (resp.errorCode() == ErrorCode.NONE) {
                            successCount.incrementAndGet();
                        } else {
                            errorCount.incrementAndGet();
                        }
                    }
                } catch (Exception e) {
                    errorCount.addAndGet(recordsPerProducer);
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(30, TimeUnit.SECONDS);
        executor.shutdown();

        assertThat(successCount.get()).isEqualTo(numProducers * recordsPerProducer);
        assertThat(errorCount.get()).isZero();

        // Verify all records readable on the leader
        TopicPartition tp = new TopicPartition("concurrent-topic", 0);
        var log = brokers.get(leaderId).topicManager().getLog(tp);
        assertThat(log.nextOffset()).isEqualTo(numProducers * recordsPerProducer);
    }

    @Test
    @Order(7)
    void consumerRebalanceOnLeave() throws Exception {
        startCluster(3);
        int controllerId = waitForController(10_000);

        try (BrokerClient c1 = BrokerClient.connect("localhost", brokers.get(controllerId).port());
             BrokerClient c2 = BrokerClient.connect("localhost", brokers.get(controllerId).port())) {

            c1.joinGroup("rebal-grp", "m1", List.of("some-topic"));
            JoinGroupResponse j2 = c2.joinGroup("rebal-grp", "m2", List.of("some-topic"));
            assertThat(j2.members()).hasSize(2);

            // m1 leaves
            c1.leaveGroup("rebal-grp", "m1");

            // m2 re-joins to get updated generation
            JoinGroupResponse j3 = c2.joinGroup("rebal-grp", "m2", List.of("some-topic"));
            assertThat(j3.members()).containsExactly("m2");
            assertThat(j3.generationId()).isGreaterThan(j2.generationId());
        }
    }

    @Test
    @Order(8)
    void metadataReflectsPartitionLeadersAcrossAllBrokers() throws Exception {
        startCluster(3);
        int controllerId = waitForController(10_000);

        try (BrokerClient client = BrokerClient.connect("localhost", brokers.get(controllerId).port())) {
            client.createTopic("meta-topic", 3);
        }
        waitForTopicOnAllBrokers("meta-topic", 5000);

        // Verify metadata on each broker
        for (var entry : brokers.entrySet()) {
            try (BrokerClient client = BrokerClient.connect("localhost", entry.getValue().port())) {
                MetadataResponse meta = client.metadata("meta-topic");
                assertThat(meta.errorCode()).isEqualTo(ErrorCode.NONE);
                assertThat(meta.topics()).hasSize(1);
                assertThat(meta.topics().get(0).partitions()).hasSize(3);

                for (var pMeta : meta.topics().get(0).partitions()) {
                    assertThat(pMeta.leader())
                            .as("Partition %d should have a valid leader on broker %d",
                                    pMeta.partition(), entry.getKey())
                            .isBetween(0, 2);
                    assertThat(pMeta.replicas()).hasSize(3);
                    assertThat(pMeta.isr()).isNotEmpty();
                }
            }
        }
    }
}

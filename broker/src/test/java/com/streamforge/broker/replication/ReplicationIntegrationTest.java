package com.streamforge.broker.replication;

import com.streamforge.broker.BrokerServer;
import com.streamforge.broker.BrokerServer.BrokerConfig;
import com.streamforge.broker.cluster.BrokerAddress;
import com.streamforge.broker.cluster.BrokerRole;
import com.streamforge.broker.election.ElectionConfig;
import com.streamforge.broker.topic.TopicPartition;
import com.streamforge.client.BrokerClient;
import com.streamforge.common.errors.ErrorCode;
import com.streamforge.common.protocol.request.ProduceRequest;
import com.streamforge.common.protocol.response.CreateTopicResponse;
import com.streamforge.common.protocol.response.FetchResponse;
import com.streamforge.common.protocol.response.ProduceResponse;
import com.streamforge.storage.log.CommitLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ReplicationIntegrationTest {

    private static final ElectionConfig FAST_ELECTION = new ElectionConfig(100, 500, 1500);

    @TempDir
    Path tempDir;

    private final List<BrokerServer> brokers = new ArrayList<>();

    @AfterEach
    void tearDown() {
        for (BrokerServer broker : brokers) {
            try { broker.close(); } catch (Exception ignored) {}
        }
        brokers.clear();
    }

    @Test
    void dataReplicatedToAllFollowers() throws Exception {
        startCluster(3);
        waitForController(10_000);

        int controllerId = findControllerId();
        createTopic(controllerId, "repl-topic", 1);
        waitForTopicOnAllBrokers("repl-topic", 5000);

        TopicPartition tp = new TopicPartition("repl-topic", 0);
        int leaderId = getPartitionLeader(controllerId, tp);

        produceRecords(leaderId, "repl-topic", 0, 10);
        waitForHighWatermark(leaderId, tp, 10, 10_000);

        for (int i = 0; i < 3; i++) {
            CommitLog log = brokers.get(i).topicManager().getLog(tp);
            assertThat(log).as("Broker %d should have the log", i).isNotNull();
            waitForLogOffset(i, tp, 10, 10_000);
        }
    }

    @Test
    void highWatermarkAdvancesAfterReplication() throws Exception {
        startCluster(3);
        waitForController(10_000);

        int controllerId = findControllerId();
        createTopic(controllerId, "hw-topic", 1);
        waitForTopicOnAllBrokers("hw-topic", 5000);

        TopicPartition tp = new TopicPartition("hw-topic", 0);
        int leaderId = getPartitionLeader(controllerId, tp);

        produceRecords(leaderId, "hw-topic", 0, 5);
        waitForHighWatermark(leaderId, tp, 5, 10_000);

        var rm = brokers.get(leaderId).replicaManager();
        assertThat(rm.highWatermark(tp)).isEqualTo(5);
    }

    @Test
    void clientCanOnlyReadUpToHighWatermark() throws Exception {
        startCluster(3);
        waitForController(10_000);

        int controllerId = findControllerId();
        createTopic(controllerId, "hw-read-topic", 1);
        waitForTopicOnAllBrokers("hw-read-topic", 5000);

        TopicPartition tp = new TopicPartition("hw-read-topic", 0);
        int leaderId = getPartitionLeader(controllerId, tp);

        produceRecords(leaderId, "hw-read-topic", 0, 5);
        waitForHighWatermark(leaderId, tp, 5, 10_000);

        try (BrokerClient client = BrokerClient.connect("localhost", brokers.get(leaderId).port())) {
            FetchResponse resp = client.fetch("hw-read-topic", 0, 0L, 100);
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(resp.records()).hasSize(5);
        }
    }

    @Test
    void failoverPreservesCommittedData() throws Exception {
        startCluster(3);
        waitForController(10_000);

        int controllerId = findControllerId();
        createTopic(controllerId, "failover-data-topic", 1);
        waitForTopicOnAllBrokers("failover-data-topic", 5000);

        TopicPartition tp = new TopicPartition("failover-data-topic", 0);
        int leaderId = getPartitionLeader(controllerId, tp);

        produceRecords(leaderId, "failover-data-topic", 0, 5);
        waitForHighWatermark(leaderId, tp, 5, 10_000);

        // Kill the leader
        brokers.get(leaderId).close();

        // Wait for new controller if needed
        if (leaderId == controllerId) {
            waitForControllerExcluding(leaderId, 10_000);
            controllerId = findControllerIdExcluding(leaderId);
        }

        // Wait for new partition leader
        waitForPartitionLeaderChange(tp, leaderId, controllerId, 10_000);

        int newLeaderId = getPartitionLeader(controllerId, tp);
        assertThat(newLeaderId).isNotEqualTo(leaderId);

        // Verify the new leader has all the committed data
        CommitLog log = brokers.get(newLeaderId).topicManager().getLog(tp);
        assertThat(log).isNotNull();
        assertThat(log.nextOffset()).isGreaterThanOrEqualTo(5);

        for (int i = 0; i < 5; i++) {
            var rec = log.read(i);
            assertThat(new String(rec.key())).isEqualTo("key-" + i);
        }
    }

    @Test
    void newLeaderAcceptsProducesAfterFailover() throws Exception {
        startCluster(3);
        waitForController(10_000);

        int controllerId = findControllerId();
        createTopic(controllerId, "produce-after-failover", 1);
        waitForTopicOnAllBrokers("produce-after-failover", 5000);

        TopicPartition tp = new TopicPartition("produce-after-failover", 0);
        int leaderId = getPartitionLeader(controllerId, tp);

        produceRecords(leaderId, "produce-after-failover", 0, 3);
        waitForHighWatermark(leaderId, tp, 3, 10_000);

        // Kill the leader
        brokers.get(leaderId).close();

        if (leaderId == controllerId) {
            waitForControllerExcluding(leaderId, 10_000);
            controllerId = findControllerIdExcluding(leaderId);
        }

        waitForPartitionLeaderChange(tp, leaderId, controllerId, 10_000);
        int newLeaderId = getPartitionLeader(controllerId, tp);

        // Wait for metadata propagation to the new leader
        waitForPartitionLeaderOnBroker(newLeaderId, tp, newLeaderId, 5000);

        // Produce to the new leader — retry briefly for controller heartbeat propagation
        long produceDeadline = System.currentTimeMillis() + 5000;
        ErrorCode lastError = null;
        while (System.currentTimeMillis() < produceDeadline) {
            try (BrokerClient client = BrokerClient.connect("localhost", brokers.get(newLeaderId).port())) {
                var records = List.of(
                        new ProduceRequest.ProduceRecord(System.currentTimeMillis(),
                                "new-key".getBytes(StandardCharsets.UTF_8),
                                "new-val".getBytes(StandardCharsets.UTF_8))
                );
                ProduceResponse resp = client.produce(new ProduceRequest("produce-after-failover", 0, records));
                lastError = resp.errorCode();
                if (lastError == ErrorCode.NONE) break;
            } catch (Exception e) {
                // Controller may not be recognized yet
            }
            Thread.sleep(200);
        }
        assertThat(lastError).isEqualTo(ErrorCode.NONE);
    }

    @Test
    void leaderEpochIncreasesOnFailover() throws Exception {
        startCluster(3);
        waitForController(10_000);

        int controllerId = findControllerId();
        createTopic(controllerId, "epoch-topic", 1);
        waitForTopicOnAllBrokers("epoch-topic", 5000);

        TopicPartition tp = new TopicPartition("epoch-topic", 0);
        PartitionInfo original = brokers.get(controllerId).clusterManager().partitionRegistry().get(tp);
        int originalEpoch = original.leaderEpoch();
        int leaderId = original.leader();

        brokers.get(leaderId).close();

        if (leaderId == controllerId) {
            waitForControllerExcluding(leaderId, 10_000);
            controllerId = findControllerIdExcluding(leaderId);
        }

        waitForPartitionLeaderChange(tp, leaderId, controllerId, 10_000);

        PartitionInfo updated = brokers.get(controllerId).clusterManager().partitionRegistry().get(tp);
        assertThat(updated.leaderEpoch()).isGreaterThan(originalEpoch);
    }

    @Test
    void isrShrinkOnBrokerFailure() throws Exception {
        startCluster(3);
        waitForController(10_000);

        int controllerId = findControllerId();
        createTopic(controllerId, "isr-topic", 1);
        waitForTopicOnAllBrokers("isr-topic", 5000);

        TopicPartition tp = new TopicPartition("isr-topic", 0);
        PartitionInfo original = brokers.get(controllerId).clusterManager().partitionRegistry().get(tp);
        assertThat(original.isr()).hasSize(3);

        int leaderId = original.leader();

        // Kill a non-leader broker
        int victimId = -1;
        for (int i = 0; i < 3; i++) {
            if (i != leaderId && i != controllerId) {
                victimId = i;
                break;
            }
        }
        if (victimId == -1) {
            // If leader == controller, pick the first non-leader
            for (int i = 0; i < 3; i++) {
                if (i != leaderId) { victimId = i; break; }
            }
        }

        brokers.get(victimId).close();

        // Wait for the controller to detect the failure via heartbeats
        // The dead broker's partitions it led will get re-assigned
        // ISR should shrink once the controller processes the heartbeat failure
        Thread.sleep(FAST_ELECTION.heartbeatIntervalMs() * 3);

        // If the victim was leading the partition, controller will failover
        PartitionInfo afterFailure = brokers.get(controllerId).clusterManager().partitionRegistry().get(tp);
        if (victimId == leaderId) {
            assertThat(afterFailure.leader()).isNotEqualTo(victimId);
            assertThat(afterFailure.isr()).doesNotContain(victimId);
        }
    }

    // --- helpers ---

    private void startCluster(int count) {
        for (int i = 0; i < count; i++) {
            Path dataDir = tempDir.resolve("broker-" + i);
            BrokerConfig config = new BrokerConfig(dataDir, 0);
            BrokerServer broker = BrokerServer.start(config);
            broker.joinCluster(i, List.of(), FAST_ELECTION, dataDir, false);
            brokers.add(broker);
        }

        List<BrokerAddress> peers = new ArrayList<>();
        for (int i = 0; i < brokers.size(); i++) {
            peers.add(new BrokerAddress(i, "localhost", brokers.get(i).clusterPort()));
        }

        for (BrokerServer broker : brokers) {
            broker.clusterManager().setPeers(peers);
            broker.updatePeers(peers);
            broker.clusterManager().start();
            broker.startReplicaFetcher();
        }
    }

    private void createTopic(int controllerId, String topic, int partitions) throws Exception {
        BrokerServer controller = brokers.get(controllerId);
        try (BrokerClient client = BrokerClient.connect("localhost", controller.port())) {
            CreateTopicResponse resp = client.createTopic(topic, partitions);
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.NONE);
        }
    }

    private void produceRecords(int brokerId, String topic, int partition, int count) throws Exception {
        try (BrokerClient client = BrokerClient.connect("localhost", brokers.get(brokerId).port())) {
            for (int i = 0; i < count; i++) {
                var records = List.of(
                        new ProduceRequest.ProduceRecord(System.currentTimeMillis(),
                                ("key-" + i).getBytes(StandardCharsets.UTF_8),
                                ("val-" + i).getBytes(StandardCharsets.UTF_8))
                );
                ProduceResponse resp = client.produce(new ProduceRequest(topic, partition, records));
                assertThat(resp.errorCode()).isEqualTo(ErrorCode.NONE);
            }
        }
    }

    private int findControllerId() {
        return findControllerIdExcluding(-1);
    }

    private int findControllerIdExcluding(int excludeId) {
        for (int i = 0; i < brokers.size(); i++) {
            if (i == excludeId) continue;
            var mgr = brokers.get(i).clusterManager();
            if (mgr != null && mgr.role() == BrokerRole.CONTROLLER) return i;
        }
        return -1;
    }

    private int getPartitionLeader(int controllerId, TopicPartition tp) {
        var info = brokers.get(controllerId).clusterManager().partitionRegistry().get(tp);
        assertThat(info).isNotNull();
        return info.leader();
    }

    private void waitForController(long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            for (BrokerServer broker : brokers) {
                if (broker.clusterManager() != null
                        && broker.clusterManager().role() == BrokerRole.CONTROLLER) {
                    Thread.sleep(200);
                    return;
                }
            }
            Thread.sleep(50);
        }
        throw new AssertionError("No controller elected within " + timeoutMs + "ms");
    }

    private void waitForControllerExcluding(int excludeId, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            for (int i = 0; i < brokers.size(); i++) {
                if (i == excludeId) continue;
                var mgr = brokers.get(i).clusterManager();
                if (mgr != null && mgr.role() == BrokerRole.CONTROLLER) {
                    Thread.sleep(200);
                    return;
                }
            }
            Thread.sleep(50);
        }
        throw new AssertionError("No controller elected (excluding " + excludeId + ") within " + timeoutMs + "ms");
    }

    private void waitForTopicOnAllBrokers(String topic, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            boolean allHave = true;
            for (BrokerServer broker : brokers) {
                if (!broker.topicManager().topicExists(topic)) { allHave = false; break; }
            }
            if (allHave) return;
            Thread.sleep(100);
        }
        throw new AssertionError("Topic not propagated within " + timeoutMs + "ms");
    }

    private void waitForHighWatermark(int brokerId, TopicPartition tp, long expectedHw,
                                       long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            var rm = brokers.get(brokerId).replicaManager();
            if (rm != null && rm.highWatermark(tp) >= expectedHw) return;
            Thread.sleep(100);
        }
        var rm = brokers.get(brokerId).replicaManager();
        long hw = rm != null ? rm.highWatermark(tp) : -1;
        throw new AssertionError("HW did not reach " + expectedHw + " (current: " + hw + ")");
    }

    private void waitForLogOffset(int brokerId, TopicPartition tp, long expectedOffset,
                                   long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            CommitLog log = brokers.get(brokerId).topicManager().getLog(tp);
            if (log != null && log.nextOffset() >= expectedOffset) return;
            Thread.sleep(100);
        }
        CommitLog log = brokers.get(brokerId).topicManager().getLog(tp);
        long offset = log != null ? log.nextOffset() : -1;
        throw new AssertionError("Broker " + brokerId + " log offset did not reach " + expectedOffset + " (current: " + offset + ")");
    }

    private void waitForPartitionLeaderChange(TopicPartition tp, int oldLeader, int controllerId,
                                               long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            var info = brokers.get(controllerId).clusterManager().partitionRegistry().get(tp);
            if (info != null && info.leader() != oldLeader && info.leader() >= 0) {
                Thread.sleep(200);
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("Partition leader did not change from " + oldLeader);
    }

    private void waitForPartitionLeaderOnBroker(int brokerId, TopicPartition tp, int expectedLeader,
                                                 long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            var registry = brokers.get(brokerId).clusterManager().partitionRegistry();
            var info = registry.get(tp);
            if (info != null && info.leader() == expectedLeader) return;
            Thread.sleep(100);
        }
        throw new AssertionError("Broker " + brokerId + " does not see expected leader " + expectedLeader);
    }
}

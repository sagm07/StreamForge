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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ReplicaFetcherTest {

    private static final ElectionConfig FAST_ELECTION = new ElectionConfig(100, 500, 1500);

    @TempDir
    Path tempDir;

    private final List<BrokerServer> brokers = new ArrayList<>();

    @AfterEach
    void tearDown() {
        for (BrokerServer broker : brokers) {
            try { broker.close(); } catch (Exception ignored) {}
        }
    }

    @Test
    void followerReplicatesDataFromLeader() throws Exception {
        startCluster(3);
        waitForController(10_000);

        int controllerId = findControllerId();
        BrokerServer controller = brokers.get(controllerId);

        // Create topic on the controller
        try (BrokerClient client = BrokerClient.connect("localhost", controller.port())) {
            CreateTopicResponse createResp = client.createTopic("replicated-topic", 1);
            assertThat(createResp.errorCode()).isEqualTo(ErrorCode.NONE);
        }

        waitForTopicOnAllBrokers("replicated-topic", 5000);

        // Find the partition leader
        var registry = controller.clusterManager().partitionRegistry();
        var info = registry.get(new TopicPartition("replicated-topic", 0));
        assertThat(info).isNotNull();
        int leaderId = info.leader();
        BrokerServer leader = brokers.get(leaderId);

        // Produce records to the leader
        try (BrokerClient client = BrokerClient.connect("localhost", leader.port())) {
            for (int i = 0; i < 5; i++) {
                var records = List.of(new ProduceRequest.ProduceRecord(
                        System.currentTimeMillis(),
                        ("key-" + i).getBytes(StandardCharsets.UTF_8),
                        ("value-" + i).getBytes(StandardCharsets.UTF_8)));
                ProduceResponse resp = client.produce(new ProduceRequest("replicated-topic", 0, records));
                assertThat(resp.errorCode()).isEqualTo(ErrorCode.NONE);
            }
        }

        // Wait for replication to catch up
        TopicPartition tp = new TopicPartition("replicated-topic", 0);
        waitForReplication(tp, leaderId, 5, 10_000);

        // Verify all replicas have the data
        for (int i = 0; i < brokers.size(); i++) {
            if (i == leaderId) continue;
            CommitLog log = brokers.get(i).topicManager().getLog(tp);
            assertThat(log).isNotNull();
            assertThat(log.nextOffset()).isEqualTo(5);

            for (int j = 0; j < 5; j++) {
                var rec = log.read(j);
                assertThat(new String(rec.key(), StandardCharsets.UTF_8)).isEqualTo("key-" + j);
                assertThat(new String(rec.value(), StandardCharsets.UTF_8)).isEqualTo("value-" + j);
            }
        }
    }

    @Test
    void replicaFetcherTracksOffset() throws Exception {
        startCluster(3);
        waitForController(10_000);

        int controllerId = findControllerId();
        BrokerServer controller = brokers.get(controllerId);

        try (BrokerClient client = BrokerClient.connect("localhost", controller.port())) {
            client.createTopic("offset-topic", 1);
        }

        waitForTopicOnAllBrokers("offset-topic", 5000);

        var registry = controller.clusterManager().partitionRegistry();
        var info = registry.get(new TopicPartition("offset-topic", 0));
        int leaderId = info.leader();
        BrokerServer leader = brokers.get(leaderId);

        // Produce some records
        try (BrokerClient client = BrokerClient.connect("localhost", leader.port())) {
            var records = List.of(new ProduceRequest.ProduceRecord(
                    System.currentTimeMillis(),
                    "k".getBytes(StandardCharsets.UTF_8),
                    "v".getBytes(StandardCharsets.UTF_8)));
            client.produce(new ProduceRequest("offset-topic", 0, records));
            client.produce(new ProduceRequest("offset-topic", 0, records));
            client.produce(new ProduceRequest("offset-topic", 0, records));
        }

        TopicPartition tp = new TopicPartition("offset-topic", 0);
        waitForReplication(tp, leaderId, 3, 10_000);

        // After replication, follower fetcher offset should be at 3
        for (int i = 0; i < brokers.size(); i++) {
            if (i == leaderId) continue;
            ReplicaFetcher fetcher = brokers.get(i).replicaFetcher();
            assertThat(fetcher.fetchOffset(tp)).isEqualTo(3);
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

        List<BrokerAddress> peers = buildPeerList();

        for (BrokerServer broker : brokers) {
            broker.clusterManager().setPeers(peers);
            broker.updatePeers(peers);
            broker.clusterManager().start();
            broker.startReplicaFetcher();
        }
    }

    private List<BrokerAddress> buildPeerList() {
        List<BrokerAddress> peers = new ArrayList<>();
        for (int i = 0; i < brokers.size(); i++) {
            peers.add(new BrokerAddress(i, "localhost", brokers.get(i).clusterPort()));
        }
        return peers;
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

    private int findControllerId() {
        for (int i = 0; i < brokers.size(); i++) {
            var mgr = brokers.get(i).clusterManager();
            if (mgr != null && mgr.role() == BrokerRole.CONTROLLER) return i;
        }
        return -1;
    }

    private void waitForTopicOnAllBrokers(String topic, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            boolean allHave = true;
            for (BrokerServer broker : brokers) {
                if (!broker.topicManager().topicExists(topic)) {
                    allHave = false;
                    break;
                }
            }
            if (allHave) return;
            Thread.sleep(100);
        }
        throw new AssertionError("Topic not on all brokers within " + timeoutMs + "ms");
    }

    private void waitForReplication(TopicPartition tp, int leaderId, long expectedOffset,
                                    long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            boolean allCaughtUp = true;
            for (int i = 0; i < brokers.size(); i++) {
                if (i == leaderId) continue;
                CommitLog log = brokers.get(i).topicManager().getLog(tp);
                if (log == null || log.nextOffset() < expectedOffset) {
                    allCaughtUp = false;
                    break;
                }
            }
            if (allCaughtUp) return;
            Thread.sleep(100);
        }
        throw new AssertionError("Replication did not complete within " + timeoutMs + "ms");
    }
}

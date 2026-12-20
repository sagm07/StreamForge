package com.streamforge.broker.cluster;

import com.streamforge.broker.BrokerServer;
import com.streamforge.broker.BrokerServer.BrokerConfig;
import com.streamforge.broker.election.ElectionConfig;
import com.streamforge.broker.replication.PartitionInfo;
import com.streamforge.broker.topic.TopicPartition;
import com.streamforge.client.BrokerClient;
import com.streamforge.common.errors.ErrorCode;
import com.streamforge.common.protocol.ApiKeys;
import com.streamforge.common.protocol.RequestHeader;
import com.streamforge.common.protocol.ResponseHeader;
import com.streamforge.common.protocol.request.OffsetForLeaderEpochRequest;
import com.streamforge.common.protocol.request.ProduceRequest;
import com.streamforge.common.protocol.response.CreateTopicResponse;
import com.streamforge.common.protocol.response.OffsetForLeaderEpochResponse;
import com.streamforge.common.protocol.response.ProduceResponse;
import com.streamforge.common.record.Record;
import com.streamforge.network.transport.NioClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class AdversarialRegressionTest {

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

    /**
     * Finding #1: A controller that loses quorum must reject writes (CP behavior).
     *
     * Scenario: Controller is also the partition leader. Both followers die.
     * The controller cannot heartbeat a majority of peers but never steps down.
     * Clients continue producing to the stale controller, violating the split-brain
     * safety invariant: "reject writes when leadership is uncertain."
     */
    @Test
    void controllerRejectsWritesAfterLosingQuorum() throws Exception {
        startCluster(3);
        waitForController(10_000);

        int controllerId = findControllerId();
        BrokerServer controller = brokers.get(controllerId);

        // Create a 3-partition topic. Round-robin: partition P is led by broker P % 3.
        // So partition `controllerId` is led by the controller.
        try (BrokerClient client = BrokerClient.connect("localhost", controller.port())) {
            CreateTopicResponse resp = client.createTopic("quorum-test", 3);
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.NONE);
        }
        waitForTopicOnAllBrokers("quorum-test", 5000);

        TopicPartition tp = new TopicPartition("quorum-test", controllerId);
        PartitionInfo info = controller.clusterManager().partitionRegistry().get(tp);
        assertThat(info.isLeader(controllerId))
                .as("Controller should be leader for partition %d", controllerId)
                .isTrue();

        // Produce works while cluster is healthy
        try (BrokerClient client = BrokerClient.connect("localhost", controller.port())) {
            var records = List.of(
                    new ProduceRequest.ProduceRecord(System.currentTimeMillis(),
                            "healthy-key".getBytes(StandardCharsets.UTF_8),
                            "healthy-val".getBytes(StandardCharsets.UTF_8)));
            ProduceResponse resp = client.produce(
                    new ProduceRequest("quorum-test", controllerId, records));
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.NONE);
        }

        // Kill both followers — controller loses quorum
        for (int i = 0; i < 3; i++) {
            if (i != controllerId) brokers.get(i).close();
        }

        // Wait for the controller to attempt heartbeats and detect both peers unreachable.
        // With UNREACHABLE_THRESHOLD=3 consecutive misses and 100ms heartbeat interval,
        // we need at least 3 heartbeat cycles to detect unreachability.
        Thread.sleep(FAST_ELECTION.heartbeatIntervalMs() * 20);

        // CP invariant: controller without quorum MUST reject writes.
        // The server returns a short NO_CONTROLLER error (2 bytes) which causes
        // BufferUnderflowException in the client's ProduceResponse deserializer.
        // Either a non-NONE error code or a deserialization failure means rejection.
        boolean writeRejected = false;
        try (BrokerClient client = BrokerClient.connect("localhost", controller.port())) {
            var records = List.of(
                    new ProduceRequest.ProduceRecord(System.currentTimeMillis(),
                            "stale-key".getBytes(StandardCharsets.UTF_8),
                            "stale-val".getBytes(StandardCharsets.UTF_8)));
            ProduceResponse resp = client.produce(
                    new ProduceRequest("quorum-test", controllerId, records));
            writeRejected = resp.errorCode() != ErrorCode.NONE;
        } catch (Exception e) {
            writeRejected = true;
        }
        assertThat(writeRejected)
                .as("Controller without quorum must reject writes")
                .isTrue();
    }

    /**
     * Finding #2: A single heartbeat miss must not trigger partition failover.
     *
     * Scenario: A non-controller broker leads a partition and briefly becomes
     * unreachable (one heartbeat miss). The controller should NOT immediately
     * reassign leadership. Failover should only occur after sustained
     * unreachability (multiple consecutive missed heartbeats).
     */
    @Test
    void singleHeartbeatMissDoesNotTriggerImmediateFailover() throws Exception {
        startCluster(3);
        waitForController(10_000);

        int controllerId = findControllerId();
        BrokerServer controller = brokers.get(controllerId);

        // Create topic with 3 partitions (round-robin: partition P → leader P % 3)
        try (BrokerClient client = BrokerClient.connect("localhost", controller.port())) {
            CreateTopicResponse resp = client.createTopic("transient-test", 3);
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.NONE);
        }
        waitForTopicOnAllBrokers("transient-test", 5000);

        // Find a non-controller broker that leads a partition
        int victimId = -1;
        for (int i = 0; i < 3; i++) {
            if (i != controllerId) { victimId = i; break; }
        }

        TopicPartition tp = new TopicPartition("transient-test", victimId);
        PartitionInfo original = controller.clusterManager().partitionRegistry().get(tp);
        assertThat(original.isLeader(victimId)).isTrue();
        int originalEpoch = original.leaderEpoch();

        // Kill the victim broker
        brokers.get(victimId).close();

        // After 150ms: at most 1-2 heartbeat cycles have completed
        // (100ms timer sleep + fast localhost connect-refused).
        // With the fix (threshold 3), failover must NOT have triggered.
        Thread.sleep(150);

        PartitionInfo afterShortWait = controller.clusterManager().partitionRegistry().get(tp);
        assertThat(afterShortWait.leaderEpoch())
                .as("Single heartbeat miss must not trigger immediate failover")
                .isEqualTo(originalEpoch);

        // Failover must eventually happen after sustained unreachability
        long deadline = System.currentTimeMillis() + 10_000;
        while (System.currentTimeMillis() < deadline) {
            PartitionInfo current = controller.clusterManager().partitionRegistry().get(tp);
            if (current.leaderEpoch() > originalEpoch) return;
            Thread.sleep(100);
        }
        throw new AssertionError("Failover did not happen after sustained unreachability");
    }

    /**
     * Finding #3: OffsetForLeaderEpoch always returns LEO regardless of epoch.
     *
     * After a leader failover (epoch 1 → epoch 2), querying for epoch 1
     * must return the offset where epoch 1 ended (= start of epoch 2),
     * NOT the current LEO. Without per-epoch offset tracking, truncation
     * on followers cannot remove divergent records.
     */
    @Test
    void offsetForLeaderEpochReturnsEpochSpecificOffset() throws Exception {
        startCluster(3);
        waitForController(10_000);

        int controllerId = findControllerId();
        BrokerServer controller = brokers.get(controllerId);

        try (BrokerClient client = BrokerClient.connect("localhost", controller.port())) {
            CreateTopicResponse resp = client.createTopic("epoch-test", 3);
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.NONE);
        }
        waitForTopicOnAllBrokers("epoch-test", 5000);

        // Find a partition whose leader is NOT the controller
        TopicPartition tp = null;
        int victimId = -1;
        for (int p = 0; p < 3; p++) {
            TopicPartition candidate = new TopicPartition("epoch-test", p);
            PartitionInfo info = controller.clusterManager().partitionRegistry().get(candidate);
            if (info.leader() != controllerId) {
                tp = candidate;
                victimId = info.leader();
                break;
            }
        }
        assertThat(tp).as("Need a partition with non-controller leader").isNotNull();

        // Produce 5 records under epoch 1
        try (BrokerClient client = BrokerClient.connect("localhost", brokers.get(victimId).port())) {
            for (int i = 0; i < 5; i++) {
                var records = List.of(new ProduceRequest.ProduceRecord(
                        System.currentTimeMillis(),
                        ("k" + i).getBytes(StandardCharsets.UTF_8),
                        ("v" + i).getBytes(StandardCharsets.UTF_8)));
                client.produce(new ProduceRequest("epoch-test", tp.partition(), records));
            }
        }

        // Wait for replication to ALL followers (any could become the new leader)
        final TopicPartition tpRef = tp;
        final int victimRef = victimId;
        long replDeadline = System.currentTimeMillis() + 10_000;
        while (System.currentTimeMillis() < replDeadline) {
            boolean allReplicated = true;
            for (int i = 0; i < brokers.size(); i++) {
                if (i == victimRef) continue;
                var log = brokers.get(i).topicManager().getLog(tpRef);
                if (log == null || log.nextOffset() < 5) { allReplicated = false; break; }
            }
            if (allReplicated) break;
            Thread.sleep(100);
        }

        // Kill the partition leader → controller elects new leader at epoch 2
        brokers.get(victimId).close();

        int newLeaderId = -1;
        long deadline = System.currentTimeMillis() + 10_000;
        while (System.currentTimeMillis() < deadline) {
            PartitionInfo info = controller.clusterManager().partitionRegistry().get(tp);
            if (info.leaderEpoch() > 1 && info.leader() != victimId) {
                newLeaderId = info.leader();
                break;
            }
            Thread.sleep(100);
        }
        assertThat(newLeaderId).as("New leader elected").isGreaterThanOrEqualTo(0);

        BrokerServer newLeader = brokers.get(newLeaderId);

        // Wait for the new leader to know it's the partition leader
        final TopicPartition finalTp = tp;
        final int fNewLeaderId = newLeaderId;
        deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline) {
            PartitionInfo local = newLeader.clusterManager().partitionRegistry().get(finalTp);
            if (local != null && local.isLeader(fNewLeaderId)) break;
            Thread.sleep(100);
        }

        // Produce 1 record under epoch 2 to advance LEO beyond epoch-1 boundary
        try (BrokerClient client = BrokerClient.connect("localhost", newLeader.port())) {
            var records = List.of(new ProduceRequest.ProduceRecord(
                    System.currentTimeMillis(),
                    "k-new".getBytes(StandardCharsets.UTF_8),
                    "v-new".getBytes(StandardCharsets.UTF_8)));
            ProduceResponse resp = client.produce(
                    new ProduceRequest("epoch-test", tp.partition(), records));
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.NONE);
        }

        // Query OffsetForLeaderEpoch(epoch=1) on the new leader's cluster port.
        // Correct answer: 5 (epoch 2 starts at offset 5).
        // Bug: returns 6 (LEO, ignoring epoch).
        OffsetForLeaderEpochRequest epochReq = new OffsetForLeaderEpochRequest(
                tp.topic(), tp.partition(), 1);
        ByteBuffer body = epochReq.toBuffer();
        ByteBuffer reqBuf = ByteBuffer.allocate(RequestHeader.SIZE_BYTES + body.remaining());
        new RequestHeader(ApiKeys.OFFSET_FOR_LEADER_EPOCH, (short) 1, 1).writeTo(reqBuf);
        reqBuf.put(body);
        reqBuf.flip();

        try (NioClient clusterClient = NioClient.connect("localhost", newLeader.clusterPort())) {
            ByteBuffer respBuf = clusterClient.sendAndReceive(reqBuf);
            ResponseHeader.readFrom(respBuf);
            OffsetForLeaderEpochResponse epochResp =
                    OffsetForLeaderEpochResponse.fromBuffer(respBuf);

            assertThat(epochResp.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(epochResp.endOffset())
                    .as("OffsetForLeaderEpoch(1) must return start of epoch 2 (5), not LEO")
                    .isEqualTo(5);
        }
    }

    /**
     * Finding #5: Cluster-port FETCH must verify this broker is the partition leader.
     *
     * Without a leader check, a stale follower could serve outdated data
     * to replica fetchers, causing replication corruption.
     */
    @Test
    void clusterFetchRejectsNonLeader() throws Exception {
        startCluster(3);
        waitForController(10_000);

        int controllerId = findControllerId();
        BrokerServer controller = brokers.get(controllerId);

        try (BrokerClient client = BrokerClient.connect("localhost", controller.port())) {
            CreateTopicResponse resp = client.createTopic("leader-check-test", 3);
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.NONE);
        }
        waitForTopicOnAllBrokers("leader-check-test", 5000);

        // Find a partition and a broker that is NOT the leader for it
        TopicPartition tp = new TopicPartition("leader-check-test", 0);
        int leaderId = controller.clusterManager().partitionRegistry().get(tp).leader();
        int nonLeaderId = -1;
        for (int i = 0; i < 3; i++) {
            if (i != leaderId) { nonLeaderId = i; break; }
        }

        BrokerServer nonLeader = brokers.get(nonLeaderId);

        // Send a FETCH request to the non-leader's cluster port
        com.streamforge.common.protocol.request.FetchRequest fetchReq =
                new com.streamforge.common.protocol.request.FetchRequest(
                        "leader-check-test", 0, 0, 10, nonLeaderId);
        ByteBuffer body = fetchReq.serialize();
        ByteBuffer reqBuf = ByteBuffer.allocate(RequestHeader.SIZE_BYTES + body.remaining());
        new RequestHeader(ApiKeys.FETCH, (short) 1, 1).writeTo(reqBuf);
        reqBuf.put(body);
        reqBuf.flip();

        try (NioClient clusterClient = NioClient.connect("localhost", nonLeader.clusterPort())) {
            ByteBuffer respBuf = clusterClient.sendAndReceive(reqBuf);
            ResponseHeader.readFrom(respBuf);
            com.streamforge.common.protocol.response.FetchResponse fetchResp =
                    com.streamforge.common.protocol.response.FetchResponse.deserialize(respBuf);

            assertThat(fetchResp.errorCode())
                    .as("Cluster-port FETCH to non-leader must return NOT_LEADER")
                    .isEqualTo(ErrorCode.NOT_LEADER);
        }
    }

    /**
     * Finding #4: ReplicaFetcher must enforce strict offset contiguity.
     *
     * appendToLocalLog uses `rec.offset() >= log.nextOffset()` which allows
     * gaps — if fetchOffset diverges from the log's actual nextOffset, records
     * are stored at incorrect local positions. The fix tightens the check to
     * `rec.offset() == log.nextOffset()` and breaks on gaps.
     */
    @Test
    void replicaFetcherEnforcesOffsetContiguity() throws Exception {
        startCluster(3);
        waitForController(10_000);

        int controllerId = findControllerId();
        BrokerServer controller = brokers.get(controllerId);

        try (BrokerClient client = BrokerClient.connect("localhost", controller.port())) {
            CreateTopicResponse resp = client.createTopic("contiguity-test", 3);
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.NONE);
        }
        waitForTopicOnAllBrokers("contiguity-test", 5000);

        // Find partition 0 and its leader
        TopicPartition tp = new TopicPartition("contiguity-test", 0);
        int leaderId = controller.clusterManager().partitionRegistry().get(tp).leader();
        BrokerServer leader = brokers.get(leaderId);

        // Produce 10 records with known keys to identify them by offset
        try (BrokerClient client = BrokerClient.connect("localhost", leader.port())) {
            for (int i = 0; i < 10; i++) {
                var records = List.of(new ProduceRequest.ProduceRecord(
                        System.currentTimeMillis(),
                        ("offset-" + i).getBytes(StandardCharsets.UTF_8),
                        ("value-" + i).getBytes(StandardCharsets.UTF_8)));
                client.produce(new ProduceRequest("contiguity-test", 0, records));
            }
        }

        // Wait for replication to complete on at least one follower
        long replDeadline2 = System.currentTimeMillis() + 10_000;
        while (System.currentTimeMillis() < replDeadline2) {
            boolean anyReplicated = false;
            for (int i = 0; i < 3; i++) {
                if (i == leaderId) continue;
                var log2 = brokers.get(i).topicManager().getLog(tp);
                if (log2 != null && log2.nextOffset() >= 10) { anyReplicated = true; break; }
            }
            if (anyReplicated) break;
            Thread.sleep(100);
        }

        // Verify every follower's log has strictly contiguous offsets with matching data
        for (int i = 0; i < 3; i++) {
            if (i == leaderId) continue;
            var log = brokers.get(i).topicManager().getLog(tp);
            if (log == null || log.nextOffset() == 0) continue;

            for (long offset = 0; offset < log.nextOffset(); offset++) {
                Record rec = log.read(offset);
                String expectedKey = "offset-" + offset;
                assertThat(new String(rec.key(), StandardCharsets.UTF_8))
                        .as("Follower %d offset %d key must match leader", i, offset)
                        .isEqualTo(expectedKey);
            }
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

    private int findControllerId() {
        for (int i = 0; i < brokers.size(); i++) {
            var mgr = brokers.get(i).clusterManager();
            if (mgr != null && mgr.role() == BrokerRole.CONTROLLER) return i;
        }
        return -1;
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
}

package com.streamforge.broker.consumer;

import com.streamforge.broker.BrokerServer;
import com.streamforge.broker.BrokerServer.BrokerConfig;
import com.streamforge.client.BrokerClient;
import com.streamforge.common.errors.ErrorCode;
import com.streamforge.common.protocol.request.OffsetCommitRequest;
import com.streamforge.common.protocol.request.OffsetFetchRequest;
import com.streamforge.common.protocol.request.SyncGroupRequest;
import com.streamforge.common.protocol.response.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ConsumerGroupIntegrationTest {

    @TempDir Path tempDir;
    private BrokerServer broker;

    @BeforeEach
    void setUp() {
        broker = BrokerServer.start(new BrokerConfig(tempDir, 0));
    }

    @AfterEach
    void tearDown() {
        if (broker != null) broker.close();
    }

    @Test
    void joinGroupViaNetwork() {
        try (BrokerClient client = BrokerClient.connect("localhost", broker.port())) {
            JoinGroupResponse resp = client.joinGroup("test-group", "", List.of("topic-a"));
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(resp.memberId()).isNotEmpty();
            assertThat(resp.generationId()).isEqualTo(1);
            assertThat(resp.members()).hasSize(1);
        }
    }

    @Test
    void twoConsumersJoinAndSync() {
        try (BrokerClient c1 = BrokerClient.connect("localhost", broker.port());
             BrokerClient c2 = BrokerClient.connect("localhost", broker.port())) {

            client(c1).createTopic("my-topic", 2);

            JoinGroupResponse j1 = c1.joinGroup("grp", "consumer-1", List.of("my-topic"));
            JoinGroupResponse j2 = c2.joinGroup("grp", "consumer-2", List.of("my-topic"));

            assertThat(j2.members()).containsExactly("consumer-1", "consumer-2");

            var assignments = List.of(
                    new SyncGroupRequest.Assignment("consumer-1",
                            List.of(new SyncGroupRequest.TopicPartitionAssignment("my-topic", 0))),
                    new SyncGroupRequest.Assignment("consumer-2",
                            List.of(new SyncGroupRequest.TopicPartitionAssignment("my-topic", 1)))
            );

            SyncGroupResponse s1 = c1.syncGroup(
                    new SyncGroupRequest("grp", "consumer-1", j2.generationId(), assignments));
            assertThat(s1.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(s1.assignments()).hasSize(1);
            assertThat(s1.assignments().get(0).topic()).isEqualTo("my-topic");
            assertThat(s1.assignments().get(0).partition()).isEqualTo(0);

            SyncGroupResponse s2 = c2.syncGroup(
                    new SyncGroupRequest("grp", "consumer-2", j2.generationId(), List.of()));
            assertThat(s2.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(s2.assignments()).hasSize(1);
            assertThat(s2.assignments().get(0).partition()).isEqualTo(1);
        }
    }

    @Test
    void leaveGroupViaNetwork() {
        try (BrokerClient client = BrokerClient.connect("localhost", broker.port())) {
            JoinGroupResponse join = client.joinGroup("grp", "m1", List.of("topic-a"));
            assertThat(join.errorCode()).isEqualTo(ErrorCode.NONE);

            LeaveGroupResponse leave = client.leaveGroup("grp", "m1");
            assertThat(leave.errorCode()).isEqualTo(ErrorCode.NONE);
        }
    }

    @Test
    void commitAndFetchOffsetsViaNetwork() {
        try (BrokerClient client = BrokerClient.connect("localhost", broker.port())) {
            JoinGroupResponse join = client.joinGroup("grp", "m1", List.of("topic-a"));

            var commitReq = new OffsetCommitRequest("grp", "m1", join.generationId(),
                    List.of(new OffsetCommitRequest.PartitionOffset("topic-a", 0, 50)));
            OffsetCommitResponse commitResp = client.commitOffsets(commitReq);
            assertThat(commitResp.errorCode()).isEqualTo(ErrorCode.NONE);

            var fetchReq = new OffsetFetchRequest("grp",
                    List.of(new OffsetFetchRequest.TopicPartitionKey("topic-a", 0)));
            OffsetFetchResponse fetchResp = client.fetchOffsets(fetchReq);
            assertThat(fetchResp.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(fetchResp.offsets()).hasSize(1);
            assertThat(fetchResp.offsets().get(0).offset()).isEqualTo(50);
        }
    }

    @Test
    void leaveUnknownGroupReturnsError() {
        try (BrokerClient client = BrokerClient.connect("localhost", broker.port())) {
            LeaveGroupResponse resp = client.leaveGroup("no-such", "m1");
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.UNKNOWN_GROUP);
        }
    }

    @Test
    void offsetFetchForUnknownGroupReturnsError() {
        try (BrokerClient client = BrokerClient.connect("localhost", broker.port())) {
            var fetchReq = new OffsetFetchRequest("no-such",
                    List.of(new OffsetFetchRequest.TopicPartitionKey("topic-a", 0)));
            OffsetFetchResponse resp = client.fetchOffsets(fetchReq);
            assertThat(resp.errorCode()).isEqualTo(ErrorCode.UNKNOWN_GROUP);
        }
    }

    private BrokerClient client(BrokerClient c) {
        return c;
    }
}

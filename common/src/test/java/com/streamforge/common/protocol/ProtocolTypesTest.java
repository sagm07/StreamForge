package com.streamforge.common.protocol;

import com.streamforge.common.errors.ErrorCode;
import com.streamforge.common.protocol.request.CreateTopicRequest;
import com.streamforge.common.protocol.request.FetchRequest;
import com.streamforge.common.protocol.request.HeartbeatRequest;
import com.streamforge.common.protocol.request.MetadataRequest;
import com.streamforge.common.protocol.request.ProduceRequest;
import com.streamforge.common.protocol.request.VoteRequest;
import com.streamforge.common.protocol.response.CreateTopicResponse;
import com.streamforge.common.protocol.response.FetchResponse;
import com.streamforge.common.protocol.response.HeartbeatResponse;
import com.streamforge.common.protocol.response.MetadataResponse;
import com.streamforge.common.protocol.response.ProduceResponse;
import com.streamforge.common.protocol.response.VoteResponse;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ProtocolTypesTest {

    @Test
    void createTopicRequestRoundTrip() {
        var req = new CreateTopicRequest("orders", 3);
        ByteBuffer buf = req.serialize();
        var decoded = CreateTopicRequest.deserialize(buf);
        assertThat(decoded.topicName()).isEqualTo("orders");
        assertThat(decoded.partitionCount()).isEqualTo(3);
    }

    @Test
    void createTopicResponseRoundTrip() {
        var resp = new CreateTopicResponse(ErrorCode.NONE);
        ByteBuffer buf = resp.serialize();
        var decoded = CreateTopicResponse.deserialize(buf);
        assertThat(decoded.errorCode()).isEqualTo(ErrorCode.NONE);
    }

    @Test
    void produceRequestRoundTrip() {
        var records = List.of(
            new ProduceRequest.ProduceRecord(1000L, "k1".getBytes(StandardCharsets.UTF_8), "v1".getBytes(StandardCharsets.UTF_8)),
            new ProduceRequest.ProduceRecord(2000L, null, "v2".getBytes(StandardCharsets.UTF_8))
        );
        var req = new ProduceRequest("events", 0, records);
        ByteBuffer buf = req.serialize();
        var decoded = ProduceRequest.deserialize(buf);
        assertThat(decoded.topicName()).isEqualTo("events");
        assertThat(decoded.partition()).isEqualTo(0);
        assertThat(decoded.records()).hasSize(2);
        assertThat(decoded.records().get(0).key()).isEqualTo("k1".getBytes(StandardCharsets.UTF_8));
        assertThat(decoded.records().get(1).key()).isNull();
    }

    @Test
    void produceResponseRoundTrip() {
        var resp = new ProduceResponse(ErrorCode.NONE, 42L);
        ByteBuffer buf = resp.serialize();
        var decoded = ProduceResponse.deserialize(buf);
        assertThat(decoded.errorCode()).isEqualTo(ErrorCode.NONE);
        assertThat(decoded.baseOffset()).isEqualTo(42L);
    }

    @Test
    void fetchRequestRoundTrip() {
        var req = new FetchRequest("logs", 2, 100L, 50);
        ByteBuffer buf = req.serialize();
        var decoded = FetchRequest.deserialize(buf);
        assertThat(decoded.topicName()).isEqualTo("logs");
        assertThat(decoded.partition()).isEqualTo(2);
        assertThat(decoded.fetchOffset()).isEqualTo(100L);
        assertThat(decoded.maxRecords()).isEqualTo(50);
    }

    @Test
    void fetchResponseRoundTrip() {
        var records = List.of(
            new FetchResponse.FetchedRecord(0L, 1000L, "k".getBytes(StandardCharsets.UTF_8), "v".getBytes(StandardCharsets.UTF_8)),
            new FetchResponse.FetchedRecord(1L, 2000L, null, null)
        );
        var resp = new FetchResponse(ErrorCode.NONE, records);
        ByteBuffer buf = resp.serialize();
        var decoded = FetchResponse.deserialize(buf);
        assertThat(decoded.errorCode()).isEqualTo(ErrorCode.NONE);
        assertThat(decoded.records()).hasSize(2);
        assertThat(decoded.records().get(0).offset()).isEqualTo(0L);
        assertThat(decoded.records().get(1).key()).isNull();
        assertThat(decoded.records().get(1).value()).isNull();
    }

    @Test
    void metadataRequestRoundTrip() {
        var req = new MetadataRequest("my-topic");
        ByteBuffer buf = req.serialize();
        var decoded = MetadataRequest.deserialize(buf);
        assertThat(decoded.topicName()).isEqualTo("my-topic");
    }

    @Test
    void metadataResponseRoundTrip() {
        var p0 = new MetadataResponse.PartitionMetadata(0, 0, List.of(0, 1, 2), List.of(0, 1, 2), 1);
        var p1 = new MetadataResponse.PartitionMetadata(1, 1, List.of(1, 2, 0), List.of(1, 2), 2);
        var p2 = new MetadataResponse.PartitionMetadata(2, 2, List.of(2, 0, 1), List.of(2, 0, 1), 1);
        var topics = List.of(
            new MetadataResponse.TopicMetadata("orders", List.of(p0, p1, p2)),
            new MetadataResponse.TopicMetadata("events", List.of(
                new MetadataResponse.PartitionMetadata(0, 1, List.of(1), List.of(1), 1)))
        );
        var resp = new MetadataResponse(ErrorCode.NONE, topics);
        ByteBuffer buf = resp.serialize();
        var decoded = MetadataResponse.deserialize(buf);
        assertThat(decoded.errorCode()).isEqualTo(ErrorCode.NONE);
        assertThat(decoded.topics()).hasSize(2);
        assertThat(decoded.topics().get(0).topicName()).isEqualTo("orders");
        assertThat(decoded.topics().get(0).partitionCount()).isEqualTo(3);
        assertThat(decoded.topics().get(0).partitions().get(1).leader()).isEqualTo(1);
        assertThat(decoded.topics().get(0).partitions().get(1).isr()).containsExactly(1, 2);
        assertThat(decoded.topics().get(0).partitions().get(1).leaderEpoch()).isEqualTo(2);
        assertThat(decoded.topics().get(1).partitionCount()).isEqualTo(1);
    }

    @Test
    void produceRequestEmptyRecords() {
        var req = new ProduceRequest("t", 0, List.of());
        ByteBuffer buf = req.serialize();
        var decoded = ProduceRequest.deserialize(buf);
        assertThat(decoded.records()).isEmpty();
    }

    @Test
    void fetchResponseEmptyRecords() {
        var resp = new FetchResponse(ErrorCode.UNKNOWN_TOPIC, List.of());
        ByteBuffer buf = resp.serialize();
        var decoded = FetchResponse.deserialize(buf);
        assertThat(decoded.errorCode()).isEqualTo(ErrorCode.UNKNOWN_TOPIC);
        assertThat(decoded.records()).isEmpty();
    }

    @Test
    void protocolBufferStringHandlesUnicode() {
        ByteBuffer buf = ByteBuffer.allocate(100);
        ProtocolBuffer.writeString(buf, "日本語テスト");
        buf.flip();
        assertThat(ProtocolBuffer.readString(buf)).isEqualTo("日本語テスト");
    }

    @Test
    void createTopicResponseError() {
        var resp = new CreateTopicResponse(ErrorCode.TOPIC_ALREADY_EXISTS);
        ByteBuffer buf = resp.serialize();
        var decoded = CreateTopicResponse.deserialize(buf);
        assertThat(decoded.errorCode()).isEqualTo(ErrorCode.TOPIC_ALREADY_EXISTS);
    }

    @Test
    void heartbeatRequestRoundTrip() {
        var req = new HeartbeatRequest(2, 7L);
        ByteBuffer buf = req.serialize();
        var decoded = HeartbeatRequest.deserialize(buf);
        assertThat(decoded.controllerId()).isEqualTo(2);
        assertThat(decoded.term()).isEqualTo(7L);
        assertThat(decoded.metadataVersion()).isEqualTo(0);
        assertThat(decoded.assignments()).isEmpty();
    }

    @Test
    void heartbeatRequestWithAssignmentsRoundTrip() {
        var assignments = List.of(
            new HeartbeatRequest.PartitionAssignment("orders", 0, 0, List.of(0, 1, 2), List.of(0, 1, 2), 1),
            new HeartbeatRequest.PartitionAssignment("orders", 1, 1, List.of(1, 2, 0), List.of(1, 2), 2)
        );
        var req = new HeartbeatRequest(0, 5L, 3L, assignments);
        ByteBuffer buf = req.serialize();
        var decoded = HeartbeatRequest.deserialize(buf);
        assertThat(decoded.controllerId()).isEqualTo(0);
        assertThat(decoded.term()).isEqualTo(5L);
        assertThat(decoded.metadataVersion()).isEqualTo(3L);
        assertThat(decoded.assignments()).hasSize(2);
        assertThat(decoded.assignments().get(0).topic()).isEqualTo("orders");
        assertThat(decoded.assignments().get(0).leader()).isEqualTo(0);
        assertThat(decoded.assignments().get(1).isr()).containsExactly(1, 2);
        assertThat(decoded.assignments().get(1).leaderEpoch()).isEqualTo(2);
    }

    @Test
    void heartbeatResponseRoundTrip() {
        var resp = new HeartbeatResponse(5L, true);
        ByteBuffer buf = resp.serialize();
        var decoded = HeartbeatResponse.deserialize(buf);
        assertThat(decoded.term()).isEqualTo(5L);
        assertThat(decoded.accepted()).isTrue();
    }

    @Test
    void heartbeatResponseRejected() {
        var resp = new HeartbeatResponse(10L, false);
        ByteBuffer buf = resp.serialize();
        var decoded = HeartbeatResponse.deserialize(buf);
        assertThat(decoded.term()).isEqualTo(10L);
        assertThat(decoded.accepted()).isFalse();
    }

    @Test
    void voteRequestRoundTrip() {
        var req = new VoteRequest(1, 3L);
        ByteBuffer buf = req.serialize();
        var decoded = VoteRequest.deserialize(buf);
        assertThat(decoded.candidateId()).isEqualTo(1);
        assertThat(decoded.term()).isEqualTo(3L);
    }

    @Test
    void voteResponseGranted() {
        var resp = new VoteResponse(4L, true);
        ByteBuffer buf = resp.serialize();
        var decoded = VoteResponse.deserialize(buf);
        assertThat(decoded.term()).isEqualTo(4L);
        assertThat(decoded.voteGranted()).isTrue();
    }

    @Test
    void voteResponseRejected() {
        var resp = new VoteResponse(4L, false);
        ByteBuffer buf = resp.serialize();
        var decoded = VoteResponse.deserialize(buf);
        assertThat(decoded.term()).isEqualTo(4L);
        assertThat(decoded.voteGranted()).isFalse();
    }
}

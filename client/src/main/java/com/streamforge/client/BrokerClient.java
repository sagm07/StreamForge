package com.streamforge.client;

import com.streamforge.common.protocol.ApiKeys;
import com.streamforge.common.protocol.RequestHeader;
import com.streamforge.common.protocol.ResponseHeader;
import com.streamforge.common.protocol.request.*;
import com.streamforge.common.protocol.response.*;
import com.streamforge.network.transport.NioClient;

import java.io.Closeable;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

public final class BrokerClient implements Closeable {

    private final NioClient nioClient;
    private final AtomicInteger correlationIdCounter = new AtomicInteger(0);

    private BrokerClient(NioClient nioClient) {
        this.nioClient = nioClient;
    }

    public static BrokerClient connect(String host, int port) {
        return new BrokerClient(NioClient.connect(host, port));
    }

    public CreateTopicResponse createTopic(String topic, int partitions) {
        ByteBuffer body = new CreateTopicRequest(topic, partitions).serialize();
        ByteBuffer response = sendRequest(ApiKeys.CREATE_TOPIC, body);
        ResponseHeader.readFrom(response);
        return CreateTopicResponse.deserialize(response);
    }

    public ProduceResponse produce(ProduceRequest request) {
        ByteBuffer body = request.serialize();
        ByteBuffer response = sendRequest(ApiKeys.PRODUCE, body);
        ResponseHeader.readFrom(response);
        return ProduceResponse.deserialize(response);
    }

    public FetchResponse fetch(String topic, int partition, long offset, int maxRecords) {
        ByteBuffer body = new FetchRequest(topic, partition, offset, maxRecords).serialize();
        ByteBuffer response = sendRequest(ApiKeys.FETCH, body);
        ResponseHeader.readFrom(response);
        return FetchResponse.deserialize(response);
    }

    public MetadataResponse metadata(String topic) {
        ByteBuffer body = new MetadataRequest(topic).serialize();
        ByteBuffer response = sendRequest(ApiKeys.METADATA, body);
        ResponseHeader.readFrom(response);
        return MetadataResponse.deserialize(response);
    }

    public JoinGroupResponse joinGroup(String groupId, String memberId, List<String> topics) {
        ByteBuffer body = new JoinGroupRequest(groupId, memberId, topics).serialize();
        ByteBuffer response = sendRequest(ApiKeys.JOIN_GROUP, body);
        ResponseHeader.readFrom(response);
        return JoinGroupResponse.deserialize(response);
    }

    public SyncGroupResponse syncGroup(SyncGroupRequest request) {
        ByteBuffer body = request.serialize();
        ByteBuffer response = sendRequest(ApiKeys.SYNC_GROUP, body);
        ResponseHeader.readFrom(response);
        return SyncGroupResponse.deserialize(response);
    }

    public LeaveGroupResponse leaveGroup(String groupId, String memberId) {
        ByteBuffer body = new LeaveGroupRequest(groupId, memberId).serialize();
        ByteBuffer response = sendRequest(ApiKeys.LEAVE_GROUP, body);
        ResponseHeader.readFrom(response);
        return LeaveGroupResponse.deserialize(response);
    }

    public OffsetCommitResponse commitOffsets(OffsetCommitRequest request) {
        ByteBuffer body = request.serialize();
        ByteBuffer response = sendRequest(ApiKeys.OFFSET_COMMIT, body);
        ResponseHeader.readFrom(response);
        return OffsetCommitResponse.deserialize(response);
    }

    public OffsetFetchResponse fetchOffsets(OffsetFetchRequest request) {
        ByteBuffer body = request.serialize();
        ByteBuffer response = sendRequest(ApiKeys.OFFSET_FETCH, body);
        ResponseHeader.readFrom(response);
        return OffsetFetchResponse.deserialize(response);
    }

    @Override
    public void close() {
        nioClient.close();
    }

    private ByteBuffer sendRequest(ApiKeys apiKey, ByteBuffer body) {
        int correlationId = correlationIdCounter.getAndIncrement();
        ByteBuffer request = ByteBuffer.allocate(RequestHeader.SIZE_BYTES + body.remaining());
        new RequestHeader(apiKey, (short) 1, correlationId).writeTo(request);
        request.put(body);
        request.flip();
        return nioClient.sendAndReceive(request);
    }
}

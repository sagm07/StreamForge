package com.streamforge.broker.cluster;

import com.streamforge.broker.replication.ReplicaManager;
import com.streamforge.broker.topic.TopicManager;
import com.streamforge.broker.topic.TopicPartition;
import com.streamforge.common.errors.ErrorCode;
import com.streamforge.common.protocol.ApiKeys;
import com.streamforge.common.protocol.RequestHeader;
import com.streamforge.common.protocol.ResponseHeader;
import com.streamforge.common.protocol.request.FetchRequest;
import com.streamforge.common.protocol.request.HeartbeatRequest;
import com.streamforge.common.protocol.request.VoteRequest;
import com.streamforge.common.protocol.request.OffsetForLeaderEpochRequest;
import com.streamforge.common.protocol.response.FetchResponse;
import com.streamforge.common.protocol.response.HeartbeatResponse;
import com.streamforge.common.protocol.response.OffsetForLeaderEpochResponse;
import com.streamforge.common.protocol.response.VoteResponse;
import com.streamforge.storage.log.CommitLog;
import com.streamforge.common.record.Record;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

public final class ClusterRequestHandler {

    private final ClusterManager clusterManager;
    private volatile TopicManager topicManager;
    private volatile ReplicaManager replicaManager;

    public ClusterRequestHandler(ClusterManager clusterManager) {
        this.clusterManager = clusterManager;
    }

    public void setTopicManager(TopicManager topicManager) {
        this.topicManager = topicManager;
    }

    public void setReplicaManager(ReplicaManager replicaManager) {
        this.replicaManager = replicaManager;
    }

    public ByteBuffer handle(ByteBuffer request) {
        RequestHeader header = RequestHeader.readFrom(request);
        ApiKeys apiKey = header.apiKey();

        ByteBuffer responseBody = switch (apiKey) {
            case HEARTBEAT -> handleHeartbeat(request);
            case VOTE_REQUEST -> handleVoteRequest(request);
            case FETCH -> handleFetch(request);
            case OFFSET_FOR_LEADER_EPOCH -> handleOffsetForLeaderEpoch(request);
            default -> ByteBuffer.allocate(0);
        };

        ByteBuffer result = ByteBuffer.allocate(ResponseHeader.SIZE_BYTES + responseBody.remaining());
        new ResponseHeader(header.correlationId()).writeTo(result);
        result.put(responseBody);
        result.flip();
        return result;
    }

    private ByteBuffer handleHeartbeat(ByteBuffer body) {
        HeartbeatRequest req = HeartbeatRequest.deserialize(body);
        HeartbeatResponse resp = clusterManager.handleHeartbeat(req);
        return resp.serialize();
    }

    private ByteBuffer handleVoteRequest(ByteBuffer body) {
        VoteRequest req = VoteRequest.deserialize(body);
        VoteResponse resp = clusterManager.handleVoteRequest(req);
        return resp.serialize();
    }

    private ByteBuffer handleFetch(ByteBuffer body) {
        TopicManager tm = topicManager;
        FetchRequest req = FetchRequest.deserialize(body);

        if (tm == null || !tm.topicExists(req.topicName())) {
            return new FetchResponse(ErrorCode.UNKNOWN_TOPIC, List.of()).serialize();
        }

        TopicPartition tp = new TopicPartition(req.topicName(), req.partition());

        var info = clusterManager.partitionRegistry().get(tp);
        if (info != null && !info.isLeader(clusterManager.brokerId())) {
            return new FetchResponse(ErrorCode.NOT_LEADER, List.of()).serialize();
        }

        CommitLog log = tm.getLog(tp);
        if (log == null) {
            return new FetchResponse(ErrorCode.INVALID_PARTITION, List.of()).serialize();
        }

        long nextOffset = log.nextOffset();
        if (req.fetchOffset() >= nextOffset) {
            if (req.isReplicaFetch()) {
                updateReplicaPosition(tp, req.replicaId(), req.fetchOffset(), nextOffset);
            }
            return new FetchResponse(ErrorCode.NONE, List.of()).serialize();
        }

        List<FetchResponse.FetchedRecord> records = new ArrayList<>();
        long offset = req.fetchOffset();
        int maxRecords = Math.max(1, req.maxRecords());

        while (records.size() < maxRecords && offset < nextOffset) {
            try {
                Record rec = log.read(offset);
                records.add(new FetchResponse.FetchedRecord(
                        rec.offset(), rec.timestamp(), rec.key(), rec.value()));
                offset++;
            } catch (IllegalArgumentException e) {
                break;
            }
        }

        if (req.isReplicaFetch()) {
            updateReplicaPosition(tp, req.replicaId(), offset, nextOffset);
        }

        return new FetchResponse(ErrorCode.NONE, records).serialize();
    }

    private ByteBuffer handleOffsetForLeaderEpoch(ByteBuffer body) {
        TopicManager tm = topicManager;
        OffsetForLeaderEpochRequest req = OffsetForLeaderEpochRequest.fromBuffer(body);

        if (tm == null || !tm.topicExists(req.topicName())) {
            return new OffsetForLeaderEpochResponse(ErrorCode.UNKNOWN_TOPIC, -1).toBuffer();
        }

        TopicPartition tp = new TopicPartition(req.topicName(), req.partition());
        var registry = clusterManager.partitionRegistry();
        var info = registry.get(tp);

        if (info == null) {
            return new OffsetForLeaderEpochResponse(ErrorCode.INVALID_PARTITION, -1).toBuffer();
        }

        CommitLog log = tm.getLog(tp);
        if (log == null) {
            return new OffsetForLeaderEpochResponse(ErrorCode.INVALID_PARTITION, -1).toBuffer();
        }

        if (req.leaderEpoch() >= info.leaderEpoch()) {
            return new OffsetForLeaderEpochResponse(ErrorCode.NONE, log.nextOffset()).toBuffer();
        }

        long endOffset = tm.endOffsetForEpoch(tp, req.leaderEpoch());
        if (endOffset >= 0) {
            return new OffsetForLeaderEpochResponse(ErrorCode.NONE, endOffset).toBuffer();
        }
        return new OffsetForLeaderEpochResponse(ErrorCode.NONE, log.nextOffset()).toBuffer();
    }

    private void updateReplicaPosition(TopicPartition tp, int replicaId, long fetchOffset, long leaderLeo) {
        ReplicaManager rm = replicaManager;
        if (rm == null) return;

        rm.updateReplicaFetchPosition(tp, replicaId, fetchOffset);

        var registry = clusterManager.partitionRegistry();
        var info = registry.get(tp);
        if (info != null) {
            rm.advanceHighWatermark(tp, info, leaderLeo);
        }
    }
}

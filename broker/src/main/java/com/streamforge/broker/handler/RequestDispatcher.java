package com.streamforge.broker.handler;

import com.streamforge.broker.cluster.ClusterManager;
import com.streamforge.broker.consumer.ConsumerGroupManager;
import com.streamforge.broker.topic.TopicManager;
import com.streamforge.broker.topic.TopicPartition;
import com.streamforge.common.errors.ErrorCode;
import com.streamforge.common.protocol.ApiKeys;
import com.streamforge.common.protocol.RequestHeader;
import com.streamforge.common.protocol.ResponseHeader;
import com.streamforge.common.protocol.request.*;
import com.streamforge.common.protocol.response.*;
import com.streamforge.common.record.Record;
import com.streamforge.broker.replication.PartitionRegistry;
import com.streamforge.broker.replication.ReplicaManager;
import com.streamforge.storage.log.CommitLog;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

public final class RequestDispatcher {

    private final TopicManager topicManager;
    private volatile ClusterManager clusterManager;
    private volatile PartitionRegistry partitionRegistry;
    private volatile ReplicaManager replicaManager;
    private volatile ConsumerGroupManager consumerGroupManager;

    public RequestDispatcher(TopicManager topicManager) {
        this.topicManager = topicManager;
    }

    public void setConsumerGroupManager(ConsumerGroupManager consumerGroupManager) {
        this.consumerGroupManager = consumerGroupManager;
    }

    public void setClusterManager(ClusterManager clusterManager) {
        this.clusterManager = clusterManager;
    }

    public void setPartitionRegistry(PartitionRegistry partitionRegistry) {
        this.partitionRegistry = partitionRegistry;
    }

    public void setReplicaManager(ReplicaManager replicaManager) {
        this.replicaManager = replicaManager;
    }

    public ByteBuffer dispatch(ByteBuffer request) {
        RequestHeader header = RequestHeader.readFrom(request);
        ApiKeys apiKey = header.apiKey();

        ByteBuffer responseBody = switch (apiKey) {
            case CREATE_TOPIC -> requireController(this::handleCreateTopic, request);
            case PRODUCE -> requireController(this::handleProduce, request);
            case FETCH -> handleFetch(request);
            case METADATA -> handleMetadata(request);
            case JOIN_GROUP -> handleJoinGroup(request);
            case SYNC_GROUP -> handleSyncGroup(request);
            case LEAVE_GROUP -> handleLeaveGroup(request);
            case OFFSET_COMMIT -> handleOffsetCommit(request);
            case OFFSET_FETCH -> handleOffsetFetch(request);
            default -> errorResponse(ErrorCode.INVALID_REQUEST);
        };

        return assembleResponse(header.correlationId(), responseBody);
    }

    private ByteBuffer requireController(java.util.function.Function<ByteBuffer, ByteBuffer> handler, ByteBuffer body) {
        if (clusterManager != null && !clusterManager.hasController()) {
            return errorResponse(ErrorCode.NO_CONTROLLER);
        }
        return handler.apply(body);
    }

    private ByteBuffer handleCreateTopic(ByteBuffer body) {
        CreateTopicRequest req = CreateTopicRequest.deserialize(body);
        if (req.partitionCount() <= 0) {
            return new CreateTopicResponse(ErrorCode.INVALID_REQUEST).serialize();
        }
        boolean created = topicManager.createTopic(req.topicName(), req.partitionCount());
        if (!created) {
            return new CreateTopicResponse(ErrorCode.TOPIC_ALREADY_EXISTS).serialize();
        }
        if (partitionRegistry != null && clusterManager != null) {
            partitionRegistry.assignPartitions(req.topicName(), req.partitionCount(), 3);
            clusterManager.bumpMetadataVersion();
        }
        return new CreateTopicResponse(ErrorCode.NONE).serialize();
    }

    private ByteBuffer handleProduce(ByteBuffer body) {
        ProduceRequest req = ProduceRequest.deserialize(body);

        if (!topicManager.topicExists(req.topicName())) {
            return new ProduceResponse(ErrorCode.UNKNOWN_TOPIC, -1L).serialize();
        }

        int partitionCount = topicManager.partitionCount(req.topicName());
        if (req.partition() < 0 || req.partition() >= partitionCount) {
            return new ProduceResponse(ErrorCode.INVALID_PARTITION, -1L).serialize();
        }

        TopicPartition tp = new TopicPartition(req.topicName(), req.partition());

        if (partitionRegistry != null && clusterManager != null) {
            var info = partitionRegistry.get(tp);
            if (info != null && !info.isLeader(clusterManager.brokerId())) {
                return new ProduceResponse(ErrorCode.NOT_LEADER, -1L).serialize();
            }
        }

        CommitLog log = topicManager.getLog(tp);
        long baseOffset = -1;

        for (int i = 0; i < req.records().size(); i++) {
            ProduceRequest.ProduceRecord rec = req.records().get(i);
            long offset = log.append(rec.timestamp(), rec.key(), rec.value());
            if (i == 0) baseOffset = offset;
        }

        if (replicaManager != null && partitionRegistry != null) {
            var info = partitionRegistry.get(tp);
            if (info != null) {
                replicaManager.advanceHighWatermark(tp, info, log.nextOffset());
            }
        }

        return new ProduceResponse(ErrorCode.NONE, baseOffset).serialize();
    }

    private ByteBuffer handleFetch(ByteBuffer body) {
        FetchRequest req = FetchRequest.deserialize(body);

        if (!topicManager.topicExists(req.topicName())) {
            return new FetchResponse(ErrorCode.UNKNOWN_TOPIC, List.of()).serialize();
        }

        int partitionCount = topicManager.partitionCount(req.topicName());
        if (req.partition() < 0 || req.partition() >= partitionCount) {
            return new FetchResponse(ErrorCode.INVALID_PARTITION, List.of()).serialize();
        }

        TopicPartition tp = new TopicPartition(req.topicName(), req.partition());
        CommitLog log = topicManager.getLog(tp);

        long maxReadOffset = log.nextOffset();
        if (replicaManager != null) {
            maxReadOffset = Math.min(maxReadOffset, replicaManager.highWatermark(tp));
        }

        if (req.fetchOffset() >= maxReadOffset) {
            return new FetchResponse(ErrorCode.NONE, List.of()).serialize();
        }

        if (req.fetchOffset() < log.oldestOffset()) {
            return new FetchResponse(ErrorCode.OFFSET_OUT_OF_RANGE, List.of()).serialize();
        }

        List<FetchResponse.FetchedRecord> records = new ArrayList<>();
        long offset = req.fetchOffset();
        int maxRecords = Math.max(1, req.maxRecords());

        while (records.size() < maxRecords && offset < maxReadOffset) {
            try {
                Record rec = log.read(offset);
                records.add(new FetchResponse.FetchedRecord(
                        rec.offset(), rec.timestamp(), rec.key(), rec.value()));
                offset++;
            } catch (IllegalArgumentException e) {
                break;
            }
        }

        return new FetchResponse(ErrorCode.NONE, records).serialize();
    }

    private ByteBuffer handleMetadata(ByteBuffer body) {
        MetadataRequest req = MetadataRequest.deserialize(body);

        if (!req.topicName().isEmpty()) {
            if (!topicManager.topicExists(req.topicName())) {
                return new MetadataResponse(ErrorCode.UNKNOWN_TOPIC, List.of()).serialize();
            }
            var topic = buildTopicMetadata(req.topicName());
            return new MetadataResponse(ErrorCode.NONE, List.of(topic)).serialize();
        }

        List<MetadataResponse.TopicMetadata> topics = new ArrayList<>();
        topicManager.allTopics().forEach((name, count) ->
                topics.add(buildTopicMetadata(name)));
        return new MetadataResponse(ErrorCode.NONE, topics).serialize();
    }

    private MetadataResponse.TopicMetadata buildTopicMetadata(String topicName) {
        int count = topicManager.partitionCount(topicName);
        List<MetadataResponse.PartitionMetadata> partitions = new ArrayList<>(count);
        for (int p = 0; p < count; p++) {
            com.streamforge.broker.replication.PartitionInfo info =
                    partitionRegistry != null ? partitionRegistry.get(new TopicPartition(topicName, p)) : null;
            if (info != null) {
                partitions.add(new MetadataResponse.PartitionMetadata(
                        p, info.leader(), info.replicas(), info.isr(), info.leaderEpoch()));
            } else {
                partitions.add(new MetadataResponse.PartitionMetadata(
                        p, -1, List.of(), List.of(), 0));
            }
        }
        return new MetadataResponse.TopicMetadata(topicName, partitions);
    }

    private ByteBuffer handleJoinGroup(ByteBuffer body) {
        ConsumerGroupManager cgm = consumerGroupManager;
        if (cgm == null) return errorResponse(ErrorCode.INVALID_REQUEST);

        JoinGroupRequest req = JoinGroupRequest.deserialize(body);
        ConsumerGroupManager.JoinResult result = cgm.joinGroup(
                req.groupId(), req.memberId(), req.subscribedTopics());

        return new JoinGroupResponse(result.errorCode(), result.generationId(),
                result.memberId(), result.leaderId(), result.members()).serialize();
    }

    private ByteBuffer handleSyncGroup(ByteBuffer body) {
        ConsumerGroupManager cgm = consumerGroupManager;
        if (cgm == null) return errorResponse(ErrorCode.INVALID_REQUEST);

        SyncGroupRequest req = SyncGroupRequest.deserialize(body);
        List<ConsumerGroupManager.MemberAssignment> assignments = req.assignments().stream()
                .map(a -> new ConsumerGroupManager.MemberAssignment(
                        a.memberId(),
                        a.partitions().stream()
                                .map(p -> new ConsumerGroupManager.TopicPartitionEntry(p.topic(), p.partition()))
                                .toList()))
                .toList();

        ConsumerGroupManager.SyncResult result = cgm.syncGroup(
                req.groupId(), req.memberId(), req.generationId(), assignments);

        List<SyncGroupResponse.TopicPartitionAssignment> responseAssignments = result.assignments().stream()
                .map(e -> new SyncGroupResponse.TopicPartitionAssignment(e.topic(), e.partition()))
                .toList();

        return new SyncGroupResponse(result.errorCode(), responseAssignments).serialize();
    }

    private ByteBuffer handleLeaveGroup(ByteBuffer body) {
        ConsumerGroupManager cgm = consumerGroupManager;
        if (cgm == null) return errorResponse(ErrorCode.INVALID_REQUEST);

        LeaveGroupRequest req = LeaveGroupRequest.deserialize(body);
        ErrorCode error = cgm.leaveGroup(req.groupId(), req.memberId());
        return new LeaveGroupResponse(error).serialize();
    }

    private ByteBuffer handleOffsetCommit(ByteBuffer body) {
        ConsumerGroupManager cgm = consumerGroupManager;
        if (cgm == null) return errorResponse(ErrorCode.INVALID_REQUEST);

        OffsetCommitRequest req = OffsetCommitRequest.deserialize(body);
        List<ConsumerGroupManager.OffsetEntry> offsets = req.offsets().stream()
                .map(o -> new ConsumerGroupManager.OffsetEntry(o.topic(), o.partition(), o.offset()))
                .toList();

        ErrorCode error = cgm.commitOffsets(req.groupId(), req.memberId(), req.generationId(), offsets);
        return new OffsetCommitResponse(error).serialize();
    }

    private ByteBuffer handleOffsetFetch(ByteBuffer body) {
        ConsumerGroupManager cgm = consumerGroupManager;
        if (cgm == null) return errorResponse(ErrorCode.INVALID_REQUEST);

        OffsetFetchRequest req = OffsetFetchRequest.deserialize(body);
        List<ConsumerGroupManager.TopicPartitionEntry> partitions = req.partitions().stream()
                .map(p -> new ConsumerGroupManager.TopicPartitionEntry(p.topic(), p.partition()))
                .toList();

        ConsumerGroupManager.OffsetFetchResult result = cgm.fetchOffsets(req.groupId(), partitions);

        List<OffsetFetchResponse.PartitionOffset> responseOffsets = result.offsets().stream()
                .map(o -> new OffsetFetchResponse.PartitionOffset(o.topic(), o.partition(), o.offset()))
                .toList();

        return new OffsetFetchResponse(result.errorCode(), responseOffsets).serialize();
    }

    private ByteBuffer errorResponse(ErrorCode error) {
        ByteBuffer buf = ByteBuffer.allocate(2);
        buf.putShort(error.code());
        buf.flip();
        return buf;
    }

    private ByteBuffer assembleResponse(int correlationId, ByteBuffer responseBody) {
        ByteBuffer result = ByteBuffer.allocate(ResponseHeader.SIZE_BYTES + responseBody.remaining());
        new ResponseHeader(correlationId).writeTo(result);
        result.put(responseBody);
        result.flip();
        return result;
    }
}

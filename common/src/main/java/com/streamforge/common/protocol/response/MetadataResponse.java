package com.streamforge.common.protocol.response;

import com.streamforge.common.errors.ErrorCode;
import com.streamforge.common.protocol.ProtocolBuffer;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

public final class MetadataResponse {

    private final ErrorCode errorCode;
    private final List<TopicMetadata> topics;

    public MetadataResponse(ErrorCode errorCode, List<TopicMetadata> topics) {
        this.errorCode = errorCode;
        this.topics = List.copyOf(topics);
    }

    public ErrorCode errorCode() { return errorCode; }
    public List<TopicMetadata> topics() { return topics; }

    public ByteBuffer serialize() {
        int size = 2 + 4;
        for (TopicMetadata t : topics) {
            size += ProtocolBuffer.stringSize(t.topicName()) + 4;
            for (PartitionMetadata p : t.partitions()) {
                size += 4 + 4 + 4 + 4;
                size += p.replicas().size() * 4;
                size += 4;
                size += p.isr().size() * 4;
            }
        }
        ByteBuffer buf = ByteBuffer.allocate(size);
        buf.putShort(errorCode.code());
        buf.putInt(topics.size());
        for (TopicMetadata t : topics) {
            ProtocolBuffer.writeString(buf, t.topicName());
            buf.putInt(t.partitions().size());
            for (PartitionMetadata p : t.partitions()) {
                buf.putInt(p.partition());
                buf.putInt(p.leader());
                buf.putInt(p.leaderEpoch());
                buf.putInt(p.replicas().size());
                for (int r : p.replicas()) buf.putInt(r);
                buf.putInt(p.isr().size());
                for (int i : p.isr()) buf.putInt(i);
            }
        }
        buf.flip();
        return buf;
    }

    public static MetadataResponse deserialize(ByteBuffer buf) {
        short code = buf.getShort();
        int topicCount = buf.getInt();
        List<TopicMetadata> topics = new ArrayList<>(topicCount);
        for (int t = 0; t < topicCount; t++) {
            String name = ProtocolBuffer.readString(buf);
            int partitionCount = buf.getInt();
            List<PartitionMetadata> partitions = new ArrayList<>(partitionCount);
            for (int p = 0; p < partitionCount; p++) {
                int partition = buf.getInt();
                int leader = buf.getInt();
                int leaderEpoch = buf.getInt();
                int replicaCount = buf.getInt();
                List<Integer> replicas = new ArrayList<>(replicaCount);
                for (int r = 0; r < replicaCount; r++) replicas.add(buf.getInt());
                int isrCount = buf.getInt();
                List<Integer> isr = new ArrayList<>(isrCount);
                for (int i = 0; i < isrCount; i++) isr.add(buf.getInt());
                partitions.add(new PartitionMetadata(partition, leader, replicas, isr, leaderEpoch));
            }
            topics.add(new TopicMetadata(name, partitions));
        }
        return new MetadataResponse(ErrorCode.forCode(code), topics);
    }

    public record TopicMetadata(String topicName, List<PartitionMetadata> partitions) {
        public TopicMetadata {
            partitions = List.copyOf(partitions);
        }

        public int partitionCount() {
            return partitions.size();
        }
    }

    public record PartitionMetadata(
            int partition,
            int leader,
            List<Integer> replicas,
            List<Integer> isr,
            int leaderEpoch
    ) {
        public PartitionMetadata {
            replicas = List.copyOf(replicas);
            isr = List.copyOf(isr);
        }
    }
}

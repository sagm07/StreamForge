package com.streamforge.common.protocol.request;

import com.streamforge.common.protocol.ProtocolBuffer;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

public final class OffsetFetchRequest {

    private final String groupId;
    private final List<TopicPartitionKey> partitions;

    public OffsetFetchRequest(String groupId, List<TopicPartitionKey> partitions) {
        this.groupId = groupId;
        this.partitions = List.copyOf(partitions);
    }

    public String groupId() { return groupId; }
    public List<TopicPartitionKey> partitions() { return partitions; }

    public ByteBuffer serialize() {
        int size = ProtocolBuffer.stringSize(groupId) + 4;
        for (TopicPartitionKey tp : partitions) {
            size += ProtocolBuffer.stringSize(tp.topic()) + 4;
        }
        ByteBuffer buf = ByteBuffer.allocate(size);
        ProtocolBuffer.writeString(buf, groupId);
        buf.putInt(partitions.size());
        for (TopicPartitionKey tp : partitions) {
            ProtocolBuffer.writeString(buf, tp.topic());
            buf.putInt(tp.partition());
        }
        buf.flip();
        return buf;
    }

    public static OffsetFetchRequest deserialize(ByteBuffer buf) {
        String groupId = ProtocolBuffer.readString(buf);
        int count = buf.getInt();
        List<TopicPartitionKey> partitions = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            String topic = ProtocolBuffer.readString(buf);
            int partition = buf.getInt();
            partitions.add(new TopicPartitionKey(topic, partition));
        }
        return new OffsetFetchRequest(groupId, partitions);
    }

    public record TopicPartitionKey(String topic, int partition) {}
}

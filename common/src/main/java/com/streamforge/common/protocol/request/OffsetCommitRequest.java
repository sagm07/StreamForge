package com.streamforge.common.protocol.request;

import com.streamforge.common.protocol.ProtocolBuffer;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

public final class OffsetCommitRequest {

    private final String groupId;
    private final String memberId;
    private final int generationId;
    private final List<PartitionOffset> offsets;

    public OffsetCommitRequest(String groupId, String memberId, int generationId,
                               List<PartitionOffset> offsets) {
        this.groupId = groupId;
        this.memberId = memberId;
        this.generationId = generationId;
        this.offsets = List.copyOf(offsets);
    }

    public String groupId() { return groupId; }
    public String memberId() { return memberId; }
    public int generationId() { return generationId; }
    public List<PartitionOffset> offsets() { return offsets; }

    public ByteBuffer serialize() {
        int size = ProtocolBuffer.stringSize(groupId) + ProtocolBuffer.stringSize(memberId) + 4 + 4;
        for (PartitionOffset po : offsets) {
            size += ProtocolBuffer.stringSize(po.topic()) + 4 + 8;
        }
        ByteBuffer buf = ByteBuffer.allocate(size);
        ProtocolBuffer.writeString(buf, groupId);
        ProtocolBuffer.writeString(buf, memberId);
        buf.putInt(generationId);
        buf.putInt(offsets.size());
        for (PartitionOffset po : offsets) {
            ProtocolBuffer.writeString(buf, po.topic());
            buf.putInt(po.partition());
            buf.putLong(po.offset());
        }
        buf.flip();
        return buf;
    }

    public static OffsetCommitRequest deserialize(ByteBuffer buf) {
        String groupId = ProtocolBuffer.readString(buf);
        String memberId = ProtocolBuffer.readString(buf);
        int generationId = buf.getInt();
        int count = buf.getInt();
        List<PartitionOffset> offsets = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            String topic = ProtocolBuffer.readString(buf);
            int partition = buf.getInt();
            long offset = buf.getLong();
            offsets.add(new PartitionOffset(topic, partition, offset));
        }
        return new OffsetCommitRequest(groupId, memberId, generationId, offsets);
    }

    public record PartitionOffset(String topic, int partition, long offset) {}
}

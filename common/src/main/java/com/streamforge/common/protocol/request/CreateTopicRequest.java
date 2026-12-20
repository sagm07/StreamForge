package com.streamforge.common.protocol.request;

import com.streamforge.common.protocol.ProtocolBuffer;

import java.nio.ByteBuffer;

public final class CreateTopicRequest {

    private final String topicName;
    private final int partitionCount;

    public CreateTopicRequest(String topicName, int partitionCount) {
        this.topicName = topicName;
        this.partitionCount = partitionCount;
    }

    public String topicName() { return topicName; }
    public int partitionCount() { return partitionCount; }

    public ByteBuffer serialize() {
        int size = ProtocolBuffer.stringSize(topicName) + 4;
        ByteBuffer buf = ByteBuffer.allocate(size);
        ProtocolBuffer.writeString(buf, topicName);
        buf.putInt(partitionCount);
        buf.flip();
        return buf;
    }

    public static CreateTopicRequest deserialize(ByteBuffer buf) {
        String topic = ProtocolBuffer.readString(buf);
        int partitions = buf.getInt();
        return new CreateTopicRequest(topic, partitions);
    }
}

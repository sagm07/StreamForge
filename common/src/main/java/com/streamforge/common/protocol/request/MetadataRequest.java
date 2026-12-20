package com.streamforge.common.protocol.request;

import com.streamforge.common.protocol.ProtocolBuffer;

import java.nio.ByteBuffer;

public final class MetadataRequest {

    private final String topicName;

    public MetadataRequest(String topicName) {
        this.topicName = topicName;
    }

    public String topicName() { return topicName; }

    public ByteBuffer serialize() {
        int size = ProtocolBuffer.stringSize(topicName);
        ByteBuffer buf = ByteBuffer.allocate(size);
        ProtocolBuffer.writeString(buf, topicName);
        buf.flip();
        return buf;
    }

    public static MetadataRequest deserialize(ByteBuffer buf) {
        return new MetadataRequest(ProtocolBuffer.readString(buf));
    }
}

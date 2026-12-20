package com.streamforge.common.protocol.request;

import com.streamforge.common.protocol.ProtocolBuffer;

import java.nio.ByteBuffer;

public final class OffsetForLeaderEpochRequest {

    private final String topicName;
    private final int partition;
    private final int leaderEpoch;

    public OffsetForLeaderEpochRequest(String topicName, int partition, int leaderEpoch) {
        this.topicName = topicName;
        this.partition = partition;
        this.leaderEpoch = leaderEpoch;
    }

    public String topicName() { return topicName; }
    public int partition() { return partition; }
    public int leaderEpoch() { return leaderEpoch; }

    public ByteBuffer toBuffer() {
        int size = ProtocolBuffer.stringSize(topicName) + 4 + 4;
        ByteBuffer buf = ByteBuffer.allocate(size);
        ProtocolBuffer.writeString(buf, topicName);
        buf.putInt(partition);
        buf.putInt(leaderEpoch);
        buf.flip();
        return buf;
    }

    public static OffsetForLeaderEpochRequest fromBuffer(ByteBuffer buf) {
        String topicName = ProtocolBuffer.readString(buf);
        int partition = buf.getInt();
        int leaderEpoch = buf.getInt();
        return new OffsetForLeaderEpochRequest(topicName, partition, leaderEpoch);
    }
}

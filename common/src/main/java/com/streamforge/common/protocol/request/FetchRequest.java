package com.streamforge.common.protocol.request;

import com.streamforge.common.protocol.ProtocolBuffer;

import java.nio.ByteBuffer;

public final class FetchRequest {

    public static final int CLIENT_REPLICA_ID = -1;

    private final String topicName;
    private final int partition;
    private final long fetchOffset;
    private final int maxRecords;
    private final int replicaId;

    public FetchRequest(String topicName, int partition, long fetchOffset, int maxRecords) {
        this(topicName, partition, fetchOffset, maxRecords, CLIENT_REPLICA_ID);
    }

    public FetchRequest(String topicName, int partition, long fetchOffset, int maxRecords, int replicaId) {
        this.topicName = topicName;
        this.partition = partition;
        this.fetchOffset = fetchOffset;
        this.maxRecords = maxRecords;
        this.replicaId = replicaId;
    }

    public String topicName() { return topicName; }
    public int partition() { return partition; }
    public long fetchOffset() { return fetchOffset; }
    public int maxRecords() { return maxRecords; }
    public int replicaId() { return replicaId; }
    public boolean isReplicaFetch() { return replicaId >= 0; }

    public ByteBuffer serialize() {
        int size = ProtocolBuffer.stringSize(topicName) + 4 + 8 + 4 + 4;
        ByteBuffer buf = ByteBuffer.allocate(size);
        ProtocolBuffer.writeString(buf, topicName);
        buf.putInt(partition);
        buf.putLong(fetchOffset);
        buf.putInt(maxRecords);
        buf.putInt(replicaId);
        buf.flip();
        return buf;
    }

    public static FetchRequest deserialize(ByteBuffer buf) {
        String topic = ProtocolBuffer.readString(buf);
        int partition = buf.getInt();
        long offset = buf.getLong();
        int maxRecords = buf.getInt();
        int replicaId = buf.hasRemaining() ? buf.getInt() : CLIENT_REPLICA_ID;
        return new FetchRequest(topic, partition, offset, maxRecords, replicaId);
    }
}

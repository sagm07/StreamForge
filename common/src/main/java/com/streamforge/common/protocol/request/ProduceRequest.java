package com.streamforge.common.protocol.request;

import com.streamforge.common.protocol.ProtocolBuffer;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

public final class ProduceRequest {

    private final String topicName;
    private final int partition;
    private final List<ProduceRecord> records;

    public ProduceRequest(String topicName, int partition, List<ProduceRecord> records) {
        this.topicName = topicName;
        this.partition = partition;
        this.records = List.copyOf(records);
    }

    public String topicName() { return topicName; }
    public int partition() { return partition; }
    public List<ProduceRecord> records() { return records; }

    public ByteBuffer serialize() {
        int size = ProtocolBuffer.stringSize(topicName) + 4 + 4;
        for (ProduceRecord r : records) {
            size += 8 + ProtocolBuffer.bytesSize(r.key()) + ProtocolBuffer.bytesSize(r.value());
        }
        ByteBuffer buf = ByteBuffer.allocate(size);
        ProtocolBuffer.writeString(buf, topicName);
        buf.putInt(partition);
        buf.putInt(records.size());
        for (ProduceRecord r : records) {
            buf.putLong(r.timestamp());
            ProtocolBuffer.writeBytes(buf, r.key());
            ProtocolBuffer.writeBytes(buf, r.value());
        }
        buf.flip();
        return buf;
    }

    public static ProduceRequest deserialize(ByteBuffer buf) {
        String topic = ProtocolBuffer.readString(buf);
        int partition = buf.getInt();
        int count = buf.getInt();
        List<ProduceRecord> records = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            long timestamp = buf.getLong();
            byte[] key = ProtocolBuffer.readBytes(buf);
            byte[] value = ProtocolBuffer.readBytes(buf);
            records.add(new ProduceRecord(timestamp, key, value));
        }
        return new ProduceRequest(topic, partition, records);
    }

    public record ProduceRecord(long timestamp, byte[] key, byte[] value) {
    }
}

package com.streamforge.common.protocol.response;

import com.streamforge.common.errors.ErrorCode;
import com.streamforge.common.protocol.ProtocolBuffer;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

public final class OffsetFetchResponse {

    private final ErrorCode errorCode;
    private final List<PartitionOffset> offsets;

    public OffsetFetchResponse(ErrorCode errorCode, List<PartitionOffset> offsets) {
        this.errorCode = errorCode;
        this.offsets = List.copyOf(offsets);
    }

    public ErrorCode errorCode() { return errorCode; }
    public List<PartitionOffset> offsets() { return offsets; }

    public ByteBuffer serialize() {
        int size = 2 + 4;
        for (PartitionOffset po : offsets) {
            size += ProtocolBuffer.stringSize(po.topic()) + 4 + 8;
        }
        ByteBuffer buf = ByteBuffer.allocate(size);
        buf.putShort(errorCode.code());
        buf.putInt(offsets.size());
        for (PartitionOffset po : offsets) {
            ProtocolBuffer.writeString(buf, po.topic());
            buf.putInt(po.partition());
            buf.putLong(po.offset());
        }
        buf.flip();
        return buf;
    }

    public static OffsetFetchResponse deserialize(ByteBuffer buf) {
        ErrorCode error = ErrorCode.forCode(buf.getShort());
        int count = buf.getInt();
        List<PartitionOffset> offsets = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            String topic = ProtocolBuffer.readString(buf);
            int partition = buf.getInt();
            long offset = buf.getLong();
            offsets.add(new PartitionOffset(topic, partition, offset));
        }
        return new OffsetFetchResponse(error, offsets);
    }

    public record PartitionOffset(String topic, int partition, long offset) {}
}

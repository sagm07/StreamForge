package com.streamforge.common.protocol.response;

import com.streamforge.common.errors.ErrorCode;
import com.streamforge.common.protocol.ProtocolBuffer;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

public final class FetchResponse {

    private final ErrorCode errorCode;
    private final List<FetchedRecord> records;

    public FetchResponse(ErrorCode errorCode, List<FetchedRecord> records) {
        this.errorCode = errorCode;
        this.records = List.copyOf(records);
    }

    public ErrorCode errorCode() { return errorCode; }
    public List<FetchedRecord> records() { return records; }

    public ByteBuffer serialize() {
        int size = 2 + 4;
        for (FetchedRecord r : records) {
            size += 8 + 8 + ProtocolBuffer.bytesSize(r.key()) + ProtocolBuffer.bytesSize(r.value());
        }
        ByteBuffer buf = ByteBuffer.allocate(size);
        buf.putShort(errorCode.code());
        buf.putInt(records.size());
        for (FetchedRecord r : records) {
            buf.putLong(r.offset());
            buf.putLong(r.timestamp());
            ProtocolBuffer.writeBytes(buf, r.key());
            ProtocolBuffer.writeBytes(buf, r.value());
        }
        buf.flip();
        return buf;
    }

    public static FetchResponse deserialize(ByteBuffer buf) {
        short code = buf.getShort();
        int count = buf.getInt();
        List<FetchedRecord> records = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            long offset = buf.getLong();
            long timestamp = buf.getLong();
            byte[] key = ProtocolBuffer.readBytes(buf);
            byte[] value = ProtocolBuffer.readBytes(buf);
            records.add(new FetchedRecord(offset, timestamp, key, value));
        }
        return new FetchResponse(ErrorCode.forCode(code), records);
    }

    public record FetchedRecord(long offset, long timestamp, byte[] key, byte[] value) {
    }
}

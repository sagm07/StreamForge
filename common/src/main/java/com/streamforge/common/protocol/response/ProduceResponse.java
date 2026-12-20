package com.streamforge.common.protocol.response;

import com.streamforge.common.errors.ErrorCode;

import java.nio.ByteBuffer;

public final class ProduceResponse {

    private final ErrorCode errorCode;
    private final long baseOffset;

    public ProduceResponse(ErrorCode errorCode, long baseOffset) {
        this.errorCode = errorCode;
        this.baseOffset = baseOffset;
    }

    public ErrorCode errorCode() { return errorCode; }
    public long baseOffset() { return baseOffset; }

    public ByteBuffer serialize() {
        ByteBuffer buf = ByteBuffer.allocate(2 + 8);
        buf.putShort(errorCode.code());
        buf.putLong(baseOffset);
        buf.flip();
        return buf;
    }

    public static ProduceResponse deserialize(ByteBuffer buf) {
        short code = buf.getShort();
        long offset = buf.getLong();
        return new ProduceResponse(ErrorCode.forCode(code), offset);
    }
}

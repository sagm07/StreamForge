package com.streamforge.common.protocol.response;

import com.streamforge.common.errors.ErrorCode;

import java.nio.ByteBuffer;

public final class OffsetForLeaderEpochResponse {

    private final ErrorCode errorCode;
    private final long endOffset;

    public OffsetForLeaderEpochResponse(ErrorCode errorCode, long endOffset) {
        this.errorCode = errorCode;
        this.endOffset = endOffset;
    }

    public ErrorCode errorCode() { return errorCode; }
    public long endOffset() { return endOffset; }

    public ByteBuffer toBuffer() {
        ByteBuffer buf = ByteBuffer.allocate(2 + 8);
        buf.putShort(errorCode.code());
        buf.putLong(endOffset);
        buf.flip();
        return buf;
    }

    public static OffsetForLeaderEpochResponse fromBuffer(ByteBuffer buf) {
        ErrorCode errorCode = ErrorCode.forCode(buf.getShort());
        long endOffset = buf.getLong();
        return new OffsetForLeaderEpochResponse(errorCode, endOffset);
    }
}

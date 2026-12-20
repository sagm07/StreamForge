package com.streamforge.common.protocol.response;

import com.streamforge.common.errors.ErrorCode;

import java.nio.ByteBuffer;

public final class OffsetCommitResponse {

    private final ErrorCode errorCode;

    public OffsetCommitResponse(ErrorCode errorCode) {
        this.errorCode = errorCode;
    }

    public ErrorCode errorCode() { return errorCode; }

    public ByteBuffer serialize() {
        ByteBuffer buf = ByteBuffer.allocate(2);
        buf.putShort(errorCode.code());
        buf.flip();
        return buf;
    }

    public static OffsetCommitResponse deserialize(ByteBuffer buf) {
        return new OffsetCommitResponse(ErrorCode.forCode(buf.getShort()));
    }
}

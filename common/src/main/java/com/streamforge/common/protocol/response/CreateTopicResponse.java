package com.streamforge.common.protocol.response;

import com.streamforge.common.errors.ErrorCode;

import java.nio.ByteBuffer;

public final class CreateTopicResponse {

    private final ErrorCode errorCode;

    public CreateTopicResponse(ErrorCode errorCode) {
        this.errorCode = errorCode;
    }

    public ErrorCode errorCode() { return errorCode; }

    public ByteBuffer serialize() {
        ByteBuffer buf = ByteBuffer.allocate(2);
        buf.putShort(errorCode.code());
        buf.flip();
        return buf;
    }

    public static CreateTopicResponse deserialize(ByteBuffer buf) {
        short code = buf.getShort();
        return new CreateTopicResponse(ErrorCode.forCode(code));
    }
}

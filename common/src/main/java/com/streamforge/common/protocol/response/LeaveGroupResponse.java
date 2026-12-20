package com.streamforge.common.protocol.response;

import com.streamforge.common.errors.ErrorCode;

import java.nio.ByteBuffer;

public final class LeaveGroupResponse {

    private final ErrorCode errorCode;

    public LeaveGroupResponse(ErrorCode errorCode) {
        this.errorCode = errorCode;
    }

    public ErrorCode errorCode() { return errorCode; }

    public ByteBuffer serialize() {
        ByteBuffer buf = ByteBuffer.allocate(2);
        buf.putShort(errorCode.code());
        buf.flip();
        return buf;
    }

    public static LeaveGroupResponse deserialize(ByteBuffer buf) {
        return new LeaveGroupResponse(ErrorCode.forCode(buf.getShort()));
    }
}

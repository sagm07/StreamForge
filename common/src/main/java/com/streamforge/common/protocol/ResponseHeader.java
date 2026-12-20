package com.streamforge.common.protocol;

import java.nio.ByteBuffer;

public final class ResponseHeader {

    public static final int SIZE_BYTES = 4;

    private final int correlationId;

    public ResponseHeader(int correlationId) {
        this.correlationId = correlationId;
    }

    public int correlationId() {
        return correlationId;
    }

    public void writeTo(ByteBuffer buf) {
        buf.putInt(correlationId);
    }

    public static ResponseHeader readFrom(ByteBuffer buf) {
        return new ResponseHeader(buf.getInt());
    }
}

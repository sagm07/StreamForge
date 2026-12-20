package com.streamforge.common.protocol;

import java.nio.ByteBuffer;

public final class RequestHeader {

    public static final int SIZE_BYTES = 2 + 2 + 4;

    private final ApiKeys apiKey;
    private final short apiVersion;
    private final int correlationId;

    public RequestHeader(ApiKeys apiKey, short apiVersion, int correlationId) {
        this.apiKey = apiKey;
        this.apiVersion = apiVersion;
        this.correlationId = correlationId;
    }

    public ApiKeys apiKey() {
        return apiKey;
    }

    public short apiVersion() {
        return apiVersion;
    }

    public int correlationId() {
        return correlationId;
    }

    public void writeTo(ByteBuffer buf) {
        buf.putShort(apiKey.id());
        buf.putShort(apiVersion);
        buf.putInt(correlationId);
    }

    public static RequestHeader readFrom(ByteBuffer buf) {
        short apiKeyId = buf.getShort();
        short apiVersion = buf.getShort();
        int correlationId = buf.getInt();
        return new RequestHeader(ApiKeys.forId(apiKeyId), apiVersion, correlationId);
    }
}

package com.streamforge.common.protocol;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static org.assertj.core.api.Assertions.*;

class ProtocolHeaderTest {

    @Test
    void apiKeysRoundTrip() {
        for (ApiKeys key : ApiKeys.values()) {
            assertThat(ApiKeys.forId(key.id())).isEqualTo(key);
        }
    }

    @Test
    void apiKeysRejectsUnknownId() {
        assertThatThrownBy(() -> ApiKeys.forId((short) 999))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ApiKeys.forId((short) -5))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void requestHeaderRoundTrip() {
        RequestHeader original = new RequestHeader(ApiKeys.PRODUCE, (short) 1, 42);
        ByteBuffer buf = ByteBuffer.allocate(RequestHeader.SIZE_BYTES);
        original.writeTo(buf);
        buf.flip();

        RequestHeader decoded = RequestHeader.readFrom(buf);
        assertThat(decoded.apiKey()).isEqualTo(ApiKeys.PRODUCE);
        assertThat(decoded.apiVersion()).isEqualTo((short) 1);
        assertThat(decoded.correlationId()).isEqualTo(42);
    }

    @Test
    void responseHeaderRoundTrip() {
        ResponseHeader original = new ResponseHeader(99);
        ByteBuffer buf = ByteBuffer.allocate(ResponseHeader.SIZE_BYTES);
        original.writeTo(buf);
        buf.flip();

        ResponseHeader decoded = ResponseHeader.readFrom(buf);
        assertThat(decoded.correlationId()).isEqualTo(99);
    }

    @Test
    void allApiKeysHaveUniqueIds() {
        short[] ids = new short[ApiKeys.values().length];
        int i = 0;
        for (ApiKeys key : ApiKeys.values()) {
            ids[i++] = key.id();
        }
        assertThat(ids).doesNotHaveDuplicates();
    }

    @Test
    void requestHeaderForAllApiKeys() {
        for (ApiKeys key : ApiKeys.values()) {
            RequestHeader h = new RequestHeader(key, (short) 0, 1);
            ByteBuffer buf = ByteBuffer.allocate(RequestHeader.SIZE_BYTES);
            h.writeTo(buf);
            buf.flip();
            RequestHeader decoded = RequestHeader.readFrom(buf);
            assertThat(decoded.apiKey()).isEqualTo(key);
        }
    }
}

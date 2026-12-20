package com.streamforge.network.codec;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static org.assertj.core.api.Assertions.*;

class FrameCodecTest {

    @Test
    void encodeAndDecode() {
        ByteBuffer payload = ByteBuffer.wrap("hello".getBytes());
        ByteBuffer frame = FrameCodec.encode(payload);

        assertThat(frame.remaining()).isEqualTo(4 + 5);

        ByteBuffer decoded = FrameCodec.tryDecode(frame);
        assertThat(decoded).isNotNull();
        byte[] bytes = new byte[decoded.remaining()];
        decoded.get(bytes);
        assertThat(new String(bytes)).isEqualTo("hello");
    }

    @Test
    void tryDecodeReturnsNullWhenNotEnoughBytesForLength() {
        ByteBuffer buf = ByteBuffer.allocate(2);
        buf.putShort((short) 0);
        buf.flip();

        assertThat(FrameCodec.tryDecode(buf)).isNull();
        assertThat(buf.position()).isEqualTo(0);
    }

    @Test
    void tryDecodeReturnsNullWhenPayloadIncomplete() {
        ByteBuffer buf = ByteBuffer.allocate(10);
        buf.putInt(100);  // length field says 100 bytes
        buf.put((byte) 1);
        buf.put((byte) 2);
        buf.flip();

        assertThat(FrameCodec.tryDecode(buf)).isNull();
        assertThat(buf.position()).isEqualTo(0);
    }

    @Test
    void multipleFramesInOneBuffer() {
        ByteBuffer frame1 = FrameCodec.encode(ByteBuffer.wrap("aaa".getBytes()));
        ByteBuffer frame2 = FrameCodec.encode(ByteBuffer.wrap("bbb".getBytes()));

        ByteBuffer combined = ByteBuffer.allocate(frame1.remaining() + frame2.remaining());
        combined.put(frame1);
        combined.put(frame2);
        combined.flip();

        ByteBuffer d1 = FrameCodec.tryDecode(combined);
        ByteBuffer d2 = FrameCodec.tryDecode(combined);

        assertThat(d1).isNotNull();
        assertThat(d2).isNotNull();
        assertThat(toString(d1)).isEqualTo("aaa");
        assertThat(toString(d2)).isEqualTo("bbb");
        assertThat(combined.remaining()).isEqualTo(0);
    }

    @Test
    void frameFollowedByPartialFrame() {
        ByteBuffer frame1 = FrameCodec.encode(ByteBuffer.wrap("full".getBytes()));

        ByteBuffer combined = ByteBuffer.allocate(frame1.remaining() + 6);
        combined.put(frame1);
        combined.putInt(100);  // partial second frame: length says 100
        combined.put((byte) 'x');
        combined.put((byte) 'y');
        combined.flip();

        ByteBuffer d1 = FrameCodec.tryDecode(combined);
        assertThat(d1).isNotNull();
        assertThat(toString(d1)).isEqualTo("full");

        ByteBuffer d2 = FrameCodec.tryDecode(combined);
        assertThat(d2).isNull();
        // position should be restored to before the partial length field
        assertThat(combined.remaining()).isEqualTo(6);
    }

    @Test
    void rejectsNegativeFrameLength() {
        ByteBuffer buf = ByteBuffer.allocate(8);
        buf.putInt(-1);
        buf.putInt(0);
        buf.flip();

        assertThatThrownBy(() -> FrameCodec.tryDecode(buf))
                .isInstanceOf(MalformedFrameException.class);
    }

    @Test
    void rejectsZeroFrameLength() {
        ByteBuffer buf = ByteBuffer.allocate(4);
        buf.putInt(0);
        buf.flip();

        assertThatThrownBy(() -> FrameCodec.tryDecode(buf))
                .isInstanceOf(MalformedFrameException.class);
    }

    @Test
    void rejectsOversizedFrameLength() {
        ByteBuffer buf = ByteBuffer.allocate(8);
        buf.putInt(FrameCodec.MAX_FRAME_BYTES + 1);
        buf.putInt(0);
        buf.flip();

        assertThatThrownBy(() -> FrameCodec.tryDecode(buf))
                .isInstanceOf(MalformedFrameException.class);
    }

    @Test
    void emptyBuffer() {
        ByteBuffer buf = ByteBuffer.allocate(0);
        assertThat(FrameCodec.tryDecode(buf)).isNull();
    }

    @Test
    void largePayload() {
        byte[] data = new byte[64 * 1024];
        for (int i = 0; i < data.length; i++) data[i] = (byte) (i & 0xFF);

        ByteBuffer frame = FrameCodec.encode(ByteBuffer.wrap(data));
        ByteBuffer decoded = FrameCodec.tryDecode(frame);

        assertThat(decoded).isNotNull();
        byte[] result = new byte[decoded.remaining()];
        decoded.get(result);
        assertThat(result).isEqualTo(data);
    }

    private static String toString(ByteBuffer buf) {
        byte[] b = new byte[buf.remaining()];
        buf.get(b);
        return new String(b);
    }
}

package com.streamforge.network.codec;

import java.nio.ByteBuffer;

public final class FrameCodec {

    public static final int LENGTH_FIELD_BYTES = 4;
    public static final int MAX_FRAME_BYTES = 1024 * 1024;

    private FrameCodec() {
    }

    public static ByteBuffer encode(ByteBuffer payload) {
        int payloadSize = payload.remaining();
        ByteBuffer frame = ByteBuffer.allocate(LENGTH_FIELD_BYTES + payloadSize);
        frame.putInt(payloadSize);
        frame.put(payload);
        frame.flip();
        return frame;
    }

    public static ByteBuffer tryDecode(ByteBuffer buf) {
        if (buf.remaining() < LENGTH_FIELD_BYTES) {
            return null;
        }

        int savedPos = buf.position();
        int frameLength = buf.getInt();

        if (frameLength <= 0 || frameLength > MAX_FRAME_BYTES) {
            throw new MalformedFrameException(
                    "Invalid frame length: " + frameLength + " (max " + MAX_FRAME_BYTES + ")");
        }

        if (buf.remaining() < frameLength) {
            buf.position(savedPos);
            return null;
        }

        ByteBuffer payload = ByteBuffer.allocate(frameLength);
        int oldLimit = buf.limit();
        buf.limit(buf.position() + frameLength);
        payload.put(buf);
        buf.limit(oldLimit);
        payload.flip();
        return payload;
    }
}

package com.streamforge.common.protocol;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

public final class ProtocolBuffer {

    private ProtocolBuffer() {
    }

    public static void writeString(ByteBuffer buf, String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        buf.putShort((short) bytes.length);
        buf.put(bytes);
    }

    public static String readString(ByteBuffer buf) {
        int len = buf.getShort() & 0xFFFF;
        byte[] bytes = new byte[len];
        buf.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    public static int stringSize(String s) {
        return 2 + s.getBytes(StandardCharsets.UTF_8).length;
    }

    public static void writeBytes(ByteBuffer buf, byte[] data) {
        if (data == null) {
            buf.putInt(-1);
        } else {
            buf.putInt(data.length);
            buf.put(data);
        }
    }

    public static byte[] readBytes(ByteBuffer buf) {
        int len = buf.getInt();
        if (len == -1) return null;
        byte[] data = new byte[len];
        buf.get(data);
        return data;
    }

    public static int bytesSize(byte[] data) {
        return 4 + (data == null ? 0 : data.length);
    }
}

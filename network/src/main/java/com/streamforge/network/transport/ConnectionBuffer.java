package com.streamforge.network.transport;

import com.streamforge.network.codec.FrameCodec;

import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.Queue;

public final class ConnectionBuffer {

    private ByteBuffer readBuffer;
    private final Queue<ByteBuffer> writeQueue = new ArrayDeque<>();

    public ConnectionBuffer(int initialCapacity) {
        this.readBuffer = ByteBuffer.allocate(initialCapacity);
    }

    public ByteBuffer readBuffer() {
        return readBuffer;
    }

    public Queue<ByteBuffer> drainCompleteFrames() {
        Queue<ByteBuffer> frames = new ArrayDeque<>();
        readBuffer.flip();

        while (true) {
            ByteBuffer frame = FrameCodec.tryDecode(readBuffer);
            if (frame == null) break;
            frames.add(frame);
        }

        readBuffer.compact();
        return frames;
    }

    public void enqueueWrite(ByteBuffer frame) {
        writeQueue.add(frame);
    }

    public Queue<ByteBuffer> writeQueue() {
        return writeQueue;
    }

    public boolean hasQueuedWrites() {
        return !writeQueue.isEmpty();
    }

    public void ensureCapacity(int additional) {
        if (readBuffer.remaining() < additional) {
            int newCap = Math.max(readBuffer.capacity() * 2, readBuffer.position() + additional);
            ByteBuffer grown = ByteBuffer.allocate(newCap);
            readBuffer.flip();
            grown.put(readBuffer);
            readBuffer = grown;
        }
    }

    public void growToFrameIfNeeded() {
        if (readBuffer.position() >= FrameCodec.LENGTH_FIELD_BYTES) {
            int frameLength = readBuffer.getInt(0);
            if (frameLength > 0 && frameLength <= FrameCodec.MAX_FRAME_BYTES) {
                int totalNeeded = FrameCodec.LENGTH_FIELD_BYTES + frameLength;
                if (readBuffer.capacity() < totalNeeded) {
                    ByteBuffer grown = ByteBuffer.allocate(totalNeeded);
                    readBuffer.flip();
                    grown.put(readBuffer);
                    readBuffer = grown;
                }
            }
        }
    }
}

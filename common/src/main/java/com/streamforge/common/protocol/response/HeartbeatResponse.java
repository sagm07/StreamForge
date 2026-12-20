package com.streamforge.common.protocol.response;

import java.nio.ByteBuffer;

public final class HeartbeatResponse {

    private final long term;
    private final boolean accepted;

    public HeartbeatResponse(long term, boolean accepted) {
        this.term = term;
        this.accepted = accepted;
    }

    public long term() { return term; }
    public boolean accepted() { return accepted; }

    public ByteBuffer serialize() {
        ByteBuffer buf = ByteBuffer.allocate(8 + 1);
        buf.putLong(term);
        buf.put((byte) (accepted ? 1 : 0));
        buf.flip();
        return buf;
    }

    public static HeartbeatResponse deserialize(ByteBuffer buf) {
        long term = buf.getLong();
        boolean accepted = buf.get() != 0;
        return new HeartbeatResponse(term, accepted);
    }
}

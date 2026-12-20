package com.streamforge.common.protocol.response;

import java.nio.ByteBuffer;

public final class VoteResponse {

    private final long term;
    private final boolean voteGranted;

    public VoteResponse(long term, boolean voteGranted) {
        this.term = term;
        this.voteGranted = voteGranted;
    }

    public long term() { return term; }
    public boolean voteGranted() { return voteGranted; }

    public ByteBuffer serialize() {
        ByteBuffer buf = ByteBuffer.allocate(8 + 1);
        buf.putLong(term);
        buf.put((byte) (voteGranted ? 1 : 0));
        buf.flip();
        return buf;
    }

    public static VoteResponse deserialize(ByteBuffer buf) {
        long term = buf.getLong();
        boolean voteGranted = buf.get() != 0;
        return new VoteResponse(term, voteGranted);
    }
}

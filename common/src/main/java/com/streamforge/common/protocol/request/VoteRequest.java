package com.streamforge.common.protocol.request;

import java.nio.ByteBuffer;

public final class VoteRequest {

    private final int candidateId;
    private final long term;

    public VoteRequest(int candidateId, long term) {
        this.candidateId = candidateId;
        this.term = term;
    }

    public int candidateId() { return candidateId; }
    public long term() { return term; }

    public ByteBuffer serialize() {
        ByteBuffer buf = ByteBuffer.allocate(4 + 8);
        buf.putInt(candidateId);
        buf.putLong(term);
        buf.flip();
        return buf;
    }

    public static VoteRequest deserialize(ByteBuffer buf) {
        int candidateId = buf.getInt();
        long term = buf.getLong();
        return new VoteRequest(candidateId, term);
    }
}

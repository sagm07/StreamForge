package com.streamforge.common.protocol.request;

import com.streamforge.common.protocol.ProtocolBuffer;

import java.nio.ByteBuffer;

public final class LeaveGroupRequest {

    private final String groupId;
    private final String memberId;

    public LeaveGroupRequest(String groupId, String memberId) {
        this.groupId = groupId;
        this.memberId = memberId;
    }

    public String groupId() { return groupId; }
    public String memberId() { return memberId; }

    public ByteBuffer serialize() {
        int size = ProtocolBuffer.stringSize(groupId) + ProtocolBuffer.stringSize(memberId);
        ByteBuffer buf = ByteBuffer.allocate(size);
        ProtocolBuffer.writeString(buf, groupId);
        ProtocolBuffer.writeString(buf, memberId);
        buf.flip();
        return buf;
    }

    public static LeaveGroupRequest deserialize(ByteBuffer buf) {
        String groupId = ProtocolBuffer.readString(buf);
        String memberId = ProtocolBuffer.readString(buf);
        return new LeaveGroupRequest(groupId, memberId);
    }
}

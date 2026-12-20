package com.streamforge.common.protocol.response;

import com.streamforge.common.errors.ErrorCode;
import com.streamforge.common.protocol.ProtocolBuffer;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

public final class JoinGroupResponse {

    private final ErrorCode errorCode;
    private final int generationId;
    private final String memberId;
    private final String leaderId;
    private final List<String> members;

    public JoinGroupResponse(ErrorCode errorCode, int generationId, String memberId,
                             String leaderId, List<String> members) {
        this.errorCode = errorCode;
        this.generationId = generationId;
        this.memberId = memberId;
        this.leaderId = leaderId;
        this.members = List.copyOf(members);
    }

    public ErrorCode errorCode() { return errorCode; }
    public int generationId() { return generationId; }
    public String memberId() { return memberId; }
    public String leaderId() { return leaderId; }
    public List<String> members() { return members; }

    public ByteBuffer serialize() {
        int size = 2 + 4 + ProtocolBuffer.stringSize(memberId)
                + ProtocolBuffer.stringSize(leaderId) + 4;
        for (String m : members) {
            size += ProtocolBuffer.stringSize(m);
        }
        ByteBuffer buf = ByteBuffer.allocate(size);
        buf.putShort(errorCode.code());
        buf.putInt(generationId);
        ProtocolBuffer.writeString(buf, memberId);
        ProtocolBuffer.writeString(buf, leaderId);
        buf.putInt(members.size());
        for (String m : members) {
            ProtocolBuffer.writeString(buf, m);
        }
        buf.flip();
        return buf;
    }

    public static JoinGroupResponse deserialize(ByteBuffer buf) {
        ErrorCode error = ErrorCode.forCode(buf.getShort());
        int generationId = buf.getInt();
        String memberId = ProtocolBuffer.readString(buf);
        String leaderId = ProtocolBuffer.readString(buf);
        int count = buf.getInt();
        List<String> members = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            members.add(ProtocolBuffer.readString(buf));
        }
        return new JoinGroupResponse(error, generationId, memberId, leaderId, members);
    }
}

package com.streamforge.common.protocol.request;

import com.streamforge.common.protocol.ProtocolBuffer;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

public final class JoinGroupRequest {

    private final String groupId;
    private final String memberId;
    private final List<String> subscribedTopics;

    public JoinGroupRequest(String groupId, String memberId, List<String> subscribedTopics) {
        this.groupId = groupId;
        this.memberId = memberId;
        this.subscribedTopics = List.copyOf(subscribedTopics);
    }

    public String groupId() { return groupId; }
    public String memberId() { return memberId; }
    public List<String> subscribedTopics() { return subscribedTopics; }

    public ByteBuffer serialize() {
        int size = ProtocolBuffer.stringSize(groupId) + ProtocolBuffer.stringSize(memberId) + 4;
        for (String t : subscribedTopics) {
            size += ProtocolBuffer.stringSize(t);
        }
        ByteBuffer buf = ByteBuffer.allocate(size);
        ProtocolBuffer.writeString(buf, groupId);
        ProtocolBuffer.writeString(buf, memberId);
        buf.putInt(subscribedTopics.size());
        for (String t : subscribedTopics) {
            ProtocolBuffer.writeString(buf, t);
        }
        buf.flip();
        return buf;
    }

    public static JoinGroupRequest deserialize(ByteBuffer buf) {
        String groupId = ProtocolBuffer.readString(buf);
        String memberId = ProtocolBuffer.readString(buf);
        int count = buf.getInt();
        List<String> topics = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            topics.add(ProtocolBuffer.readString(buf));
        }
        return new JoinGroupRequest(groupId, memberId, topics);
    }
}

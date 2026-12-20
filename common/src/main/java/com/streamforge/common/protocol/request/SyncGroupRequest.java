package com.streamforge.common.protocol.request;

import com.streamforge.common.protocol.ProtocolBuffer;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

public final class SyncGroupRequest {

    private final String groupId;
    private final String memberId;
    private final int generationId;
    private final List<Assignment> assignments;

    public SyncGroupRequest(String groupId, String memberId, int generationId,
                            List<Assignment> assignments) {
        this.groupId = groupId;
        this.memberId = memberId;
        this.generationId = generationId;
        this.assignments = List.copyOf(assignments);
    }

    public String groupId() { return groupId; }
    public String memberId() { return memberId; }
    public int generationId() { return generationId; }
    public List<Assignment> assignments() { return assignments; }

    public ByteBuffer serialize() {
        int size = ProtocolBuffer.stringSize(groupId) + ProtocolBuffer.stringSize(memberId) + 4 + 4;
        for (Assignment a : assignments) {
            size += ProtocolBuffer.stringSize(a.memberId()) + 4;
            for (TopicPartitionAssignment tp : a.partitions()) {
                size += ProtocolBuffer.stringSize(tp.topic()) + 4;
            }
        }
        ByteBuffer buf = ByteBuffer.allocate(size);
        ProtocolBuffer.writeString(buf, groupId);
        ProtocolBuffer.writeString(buf, memberId);
        buf.putInt(generationId);
        buf.putInt(assignments.size());
        for (Assignment a : assignments) {
            ProtocolBuffer.writeString(buf, a.memberId());
            buf.putInt(a.partitions().size());
            for (TopicPartitionAssignment tp : a.partitions()) {
                ProtocolBuffer.writeString(buf, tp.topic());
                buf.putInt(tp.partition());
            }
        }
        buf.flip();
        return buf;
    }

    public static SyncGroupRequest deserialize(ByteBuffer buf) {
        String groupId = ProtocolBuffer.readString(buf);
        String memberId = ProtocolBuffer.readString(buf);
        int generationId = buf.getInt();
        int assignmentCount = buf.getInt();
        List<Assignment> assignments = new ArrayList<>(assignmentCount);
        for (int i = 0; i < assignmentCount; i++) {
            String member = ProtocolBuffer.readString(buf);
            int partCount = buf.getInt();
            List<TopicPartitionAssignment> parts = new ArrayList<>(partCount);
            for (int j = 0; j < partCount; j++) {
                String topic = ProtocolBuffer.readString(buf);
                int partition = buf.getInt();
                parts.add(new TopicPartitionAssignment(topic, partition));
            }
            assignments.add(new Assignment(member, parts));
        }
        return new SyncGroupRequest(groupId, memberId, generationId, assignments);
    }

    public record Assignment(String memberId, List<TopicPartitionAssignment> partitions) {
        public Assignment {
            partitions = List.copyOf(partitions);
        }
    }

    public record TopicPartitionAssignment(String topic, int partition) {}
}

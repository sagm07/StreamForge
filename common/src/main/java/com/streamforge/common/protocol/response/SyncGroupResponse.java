package com.streamforge.common.protocol.response;

import com.streamforge.common.errors.ErrorCode;
import com.streamforge.common.protocol.ProtocolBuffer;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

public final class SyncGroupResponse {

    private final ErrorCode errorCode;
    private final List<TopicPartitionAssignment> assignments;

    public SyncGroupResponse(ErrorCode errorCode, List<TopicPartitionAssignment> assignments) {
        this.errorCode = errorCode;
        this.assignments = List.copyOf(assignments);
    }

    public ErrorCode errorCode() { return errorCode; }
    public List<TopicPartitionAssignment> assignments() { return assignments; }

    public ByteBuffer serialize() {
        int size = 2 + 4;
        for (TopicPartitionAssignment tp : assignments) {
            size += ProtocolBuffer.stringSize(tp.topic()) + 4;
        }
        ByteBuffer buf = ByteBuffer.allocate(size);
        buf.putShort(errorCode.code());
        buf.putInt(assignments.size());
        for (TopicPartitionAssignment tp : assignments) {
            ProtocolBuffer.writeString(buf, tp.topic());
            buf.putInt(tp.partition());
        }
        buf.flip();
        return buf;
    }

    public static SyncGroupResponse deserialize(ByteBuffer buf) {
        ErrorCode error = ErrorCode.forCode(buf.getShort());
        int count = buf.getInt();
        List<TopicPartitionAssignment> assignments = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            String topic = ProtocolBuffer.readString(buf);
            int partition = buf.getInt();
            assignments.add(new TopicPartitionAssignment(topic, partition));
        }
        return new SyncGroupResponse(error, assignments);
    }

    public record TopicPartitionAssignment(String topic, int partition) {}
}

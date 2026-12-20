package com.streamforge.common.protocol.request;

import com.streamforge.common.protocol.ProtocolBuffer;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

public final class HeartbeatRequest {

    private final int controllerId;
    private final long term;
    private final long metadataVersion;
    private final List<PartitionAssignment> assignments;

    public HeartbeatRequest(int controllerId, long term) {
        this(controllerId, term, 0, List.of());
    }

    public HeartbeatRequest(int controllerId, long term,
                            long metadataVersion, List<PartitionAssignment> assignments) {
        this.controllerId = controllerId;
        this.term = term;
        this.metadataVersion = metadataVersion;
        this.assignments = List.copyOf(assignments);
    }

    public int controllerId() { return controllerId; }
    public long term() { return term; }
    public long metadataVersion() { return metadataVersion; }
    public List<PartitionAssignment> assignments() { return assignments; }

    public ByteBuffer serialize() {
        int size = 4 + 8 + 8 + 4;
        for (PartitionAssignment a : assignments) {
            size += ProtocolBuffer.stringSize(a.topic()) + 4 + 4 + 4;
            size += 4 + a.replicas().size() * 4;
            size += 4 + a.isr().size() * 4;
        }
        ByteBuffer buf = ByteBuffer.allocate(size);
        buf.putInt(controllerId);
        buf.putLong(term);
        buf.putLong(metadataVersion);
        buf.putInt(assignments.size());
        for (PartitionAssignment a : assignments) {
            ProtocolBuffer.writeString(buf, a.topic());
            buf.putInt(a.partition());
            buf.putInt(a.leader());
            buf.putInt(a.leaderEpoch());
            buf.putInt(a.replicas().size());
            for (int r : a.replicas()) buf.putInt(r);
            buf.putInt(a.isr().size());
            for (int i : a.isr()) buf.putInt(i);
        }
        buf.flip();
        return buf;
    }

    public static HeartbeatRequest deserialize(ByteBuffer buf) {
        int controllerId = buf.getInt();
        long term = buf.getLong();
        long metadataVersion = buf.getLong();
        int count = buf.getInt();
        List<PartitionAssignment> assignments = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            String topic = ProtocolBuffer.readString(buf);
            int partition = buf.getInt();
            int leader = buf.getInt();
            int leaderEpoch = buf.getInt();
            int replicaCount = buf.getInt();
            List<Integer> replicas = new ArrayList<>(replicaCount);
            for (int r = 0; r < replicaCount; r++) replicas.add(buf.getInt());
            int isrCount = buf.getInt();
            List<Integer> isr = new ArrayList<>(isrCount);
            for (int j = 0; j < isrCount; j++) isr.add(buf.getInt());
            assignments.add(new PartitionAssignment(topic, partition, leader, replicas, isr, leaderEpoch));
        }
        return new HeartbeatRequest(controllerId, term, metadataVersion, assignments);
    }

    public record PartitionAssignment(
            String topic,
            int partition,
            int leader,
            List<Integer> replicas,
            List<Integer> isr,
            int leaderEpoch
    ) {
        public PartitionAssignment {
            replicas = List.copyOf(replicas);
            isr = List.copyOf(isr);
        }
    }
}

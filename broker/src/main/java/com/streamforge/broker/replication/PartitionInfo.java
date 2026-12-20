package com.streamforge.broker.replication;

import java.util.List;

public record PartitionInfo(
        int leader,
        List<Integer> replicas,
        List<Integer> isr,
        int leaderEpoch
) {
    public PartitionInfo {
        replicas = List.copyOf(replicas);
        isr = List.copyOf(isr);
    }

    public boolean isLeader(int brokerId) {
        return leader == brokerId;
    }

    public boolean isReplica(int brokerId) {
        return replicas.contains(brokerId);
    }

    public boolean isInSync(int brokerId) {
        return isr.contains(brokerId);
    }

    public PartitionInfo withLeader(int newLeader, int newEpoch) {
        return new PartitionInfo(newLeader, replicas, isr, newEpoch);
    }

    public PartitionInfo withIsr(List<Integer> newIsr) {
        return new PartitionInfo(leader, replicas, newIsr, leaderEpoch);
    }
}

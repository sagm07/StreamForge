package com.streamforge.broker.replication;

import com.streamforge.broker.topic.TopicPartition;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public final class PartitionRegistry {

    private final ConcurrentHashMap<TopicPartition, PartitionInfo> partitions = new ConcurrentHashMap<>();
    private volatile int clusterSize;

    public PartitionRegistry(int clusterSize) {
        this.clusterSize = clusterSize;
    }

    public void setClusterSize(int clusterSize) {
        this.clusterSize = clusterSize;
    }

    public List<PartitionInfo> assignPartitions(String topic, int partitionCount, int replicationFactor) {
        int rf = Math.min(replicationFactor, clusterSize);
        List<PartitionInfo> assignments = new ArrayList<>(partitionCount);

        for (int p = 0; p < partitionCount; p++) {
            int leader = p % clusterSize;
            List<Integer> replicas = new ArrayList<>(rf);
            for (int r = 0; r < rf; r++) {
                replicas.add((leader + r) % clusterSize);
            }
            PartitionInfo info = new PartitionInfo(leader, replicas, replicas, 1);
            TopicPartition tp = new TopicPartition(topic, p);
            partitions.put(tp, info);
            assignments.add(info);
        }
        return assignments;
    }

    public PartitionInfo get(TopicPartition tp) {
        return partitions.get(tp);
    }

    public PartitionInfo put(TopicPartition tp, PartitionInfo info) {
        return partitions.put(tp, info);
    }

    public Map<TopicPartition, PartitionInfo> all() {
        return Collections.unmodifiableMap(partitions);
    }

    public List<PartitionInfo> partitionsForTopic(String topic, int partitionCount) {
        List<PartitionInfo> result = new ArrayList<>(partitionCount);
        for (int p = 0; p < partitionCount; p++) {
            PartitionInfo info = partitions.get(new TopicPartition(topic, p));
            if (info != null) result.add(info);
        }
        return result;
    }

    public PartitionInfo electNewLeader(TopicPartition tp) {
        PartitionInfo current = partitions.get(tp);
        if (current == null) return null;

        for (int brokerId : current.isr()) {
            if (brokerId != current.leader()) {
                PartitionInfo updated = current.withLeader(brokerId, current.leaderEpoch() + 1);
                partitions.put(tp, updated);
                return updated;
            }
        }
        return null;
    }

    public PartitionInfo updateIsr(TopicPartition tp, List<Integer> newIsr) {
        PartitionInfo current = partitions.get(tp);
        if (current == null) return null;
        PartitionInfo updated = current.withIsr(newIsr);
        partitions.put(tp, updated);
        return updated;
    }

    public List<TopicPartition> partitionsLedBy(int brokerId) {
        List<TopicPartition> result = new ArrayList<>();
        partitions.forEach((tp, info) -> {
            if (info.leader() == brokerId) {
                result.add(tp);
            }
        });
        return result;
    }

    public List<TopicPartition> partitionsWithReplica(int brokerId) {
        List<TopicPartition> result = new ArrayList<>();
        partitions.forEach((tp, info) -> {
            if (info.isReplica(brokerId)) {
                result.add(tp);
            }
        });
        return result;
    }
}

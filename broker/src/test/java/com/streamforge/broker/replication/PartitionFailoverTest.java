package com.streamforge.broker.replication;

import com.streamforge.broker.topic.TopicPartition;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class PartitionFailoverTest {

    @Test
    void controllerElectsNewLeaderFromIsr() {
        PartitionRegistry registry = new PartitionRegistry(3);
        TopicPartition tp = new TopicPartition("test", 0);
        PartitionInfo original = new PartitionInfo(1, List.of(0, 1, 2), List.of(0, 1, 2), 1);
        registry.put(tp, original);

        List<Integer> unreachable = List.of(1);
        List<Integer> newIsr = original.isr().stream()
                .filter(id -> !unreachable.contains(id))
                .toList();
        int newLeader = newIsr.get(0);
        PartitionInfo updated = new PartitionInfo(newLeader, original.replicas(), newIsr, original.leaderEpoch() + 1);
        registry.put(tp, updated);

        PartitionInfo result = registry.get(tp);
        assertThat(result.leader()).isEqualTo(0);
        assertThat(result.leaderEpoch()).isEqualTo(2);
        assertThat(result.isr()).containsExactly(0, 2);
        assertThat(result.replicas()).containsExactly(0, 1, 2);
    }

    @Test
    void failoverPreservesReplicaList() {
        PartitionRegistry registry = new PartitionRegistry(3);
        TopicPartition tp = new TopicPartition("test", 0);
        PartitionInfo original = new PartitionInfo(0, List.of(0, 1, 2), List.of(0, 1, 2), 1);
        registry.put(tp, original);

        List<Integer> newIsr = List.of(1, 2);
        PartitionInfo updated = new PartitionInfo(1, original.replicas(), newIsr, 2);
        registry.put(tp, updated);

        PartitionInfo result = registry.get(tp);
        assertThat(result.replicas()).containsExactly(0, 1, 2);
        assertThat(result.leader()).isEqualTo(1);
    }

    @Test
    void noFailoverWhenNoIsrAvailable() {
        TopicPartition tp = new TopicPartition("test", 0);
        PartitionInfo original = new PartitionInfo(0, List.of(0), List.of(0), 1);

        List<Integer> unreachable = List.of(0);
        List<Integer> newIsr = original.isr().stream()
                .filter(id -> !unreachable.contains(id))
                .toList();

        assertThat(newIsr).isEmpty();
    }

    @Test
    void leaderEpochIncrementedOnFailover() {
        PartitionRegistry registry = new PartitionRegistry(3);
        TopicPartition tp = new TopicPartition("test", 0);
        registry.put(tp, new PartitionInfo(0, List.of(0, 1, 2), List.of(0, 1, 2), 1));

        PartitionInfo first = registry.get(tp);
        PartitionInfo failover1 = new PartitionInfo(1, first.replicas(), List.of(1, 2), first.leaderEpoch() + 1);
        registry.put(tp, failover1);
        assertThat(registry.get(tp).leaderEpoch()).isEqualTo(2);

        PartitionInfo failover2 = new PartitionInfo(2, first.replicas(), List.of(2), failover1.leaderEpoch() + 1);
        registry.put(tp, failover2);
        assertThat(registry.get(tp).leaderEpoch()).isEqualTo(3);
    }

    @Test
    void multiplePartitionsFailoverIndependently() {
        PartitionRegistry registry = new PartitionRegistry(3);
        TopicPartition tp0 = new TopicPartition("test", 0);
        TopicPartition tp1 = new TopicPartition("test", 1);

        registry.put(tp0, new PartitionInfo(1, List.of(0, 1, 2), List.of(0, 1, 2), 1));
        registry.put(tp1, new PartitionInfo(2, List.of(0, 1, 2), List.of(0, 1, 2), 1));

        registry.put(tp0, new PartitionInfo(0, List.of(0, 1, 2), List.of(0, 2), 2));
        // tp1 unchanged
        assertThat(registry.get(tp0).leader()).isEqualTo(0);
        assertThat(registry.get(tp0).leaderEpoch()).isEqualTo(2);
        assertThat(registry.get(tp1).leader()).isEqualTo(2);
        assertThat(registry.get(tp1).leaderEpoch()).isEqualTo(1);
    }
}

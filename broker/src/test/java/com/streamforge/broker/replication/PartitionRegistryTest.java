package com.streamforge.broker.replication;

import com.streamforge.broker.topic.TopicPartition;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class PartitionRegistryTest {

    @Test
    void assignsPartitionsRoundRobin() {
        PartitionRegistry registry = new PartitionRegistry(3);
        List<PartitionInfo> assignments = registry.assignPartitions("test", 3, 3);

        assertThat(assignments).hasSize(3);
        assertThat(assignments.get(0).leader()).isEqualTo(0);
        assertThat(assignments.get(1).leader()).isEqualTo(1);
        assertThat(assignments.get(2).leader()).isEqualTo(2);
    }

    @Test
    void replicasIncludeAllBrokersWithReplicationFactor3() {
        PartitionRegistry registry = new PartitionRegistry(3);
        List<PartitionInfo> assignments = registry.assignPartitions("test", 1, 3);

        assertThat(assignments.get(0).replicas()).containsExactly(0, 1, 2);
        assertThat(assignments.get(0).isr()).containsExactly(0, 1, 2);
    }

    @Test
    void replicasWrapAroundForLaterPartitions() {
        PartitionRegistry registry = new PartitionRegistry(3);
        List<PartitionInfo> assignments = registry.assignPartitions("test", 1, 3);
        // Partition 0 starts at broker 0 -> replicas [0,1,2]
        assertThat(assignments.get(0).replicas()).containsExactly(0, 1, 2);

        assignments = registry.assignPartitions("test2", 3, 3);
        // Partition 1 starts at broker 1 -> replicas [1,2,0]
        assertThat(assignments.get(1).replicas()).containsExactly(1, 2, 0);
    }

    @Test
    void replicationFactorCappedAtClusterSize() {
        PartitionRegistry registry = new PartitionRegistry(2);
        List<PartitionInfo> assignments = registry.assignPartitions("test", 1, 5);

        assertThat(assignments.get(0).replicas()).hasSize(2);
    }

    @Test
    void initialLeaderEpochIsOne() {
        PartitionRegistry registry = new PartitionRegistry(3);
        List<PartitionInfo> assignments = registry.assignPartitions("test", 2, 3);

        assertThat(assignments.get(0).leaderEpoch()).isEqualTo(1);
        assertThat(assignments.get(1).leaderEpoch()).isEqualTo(1);
    }

    @Test
    void getReturnsStoredPartitionInfo() {
        PartitionRegistry registry = new PartitionRegistry(3);
        registry.assignPartitions("test", 2, 3);

        PartitionInfo p0 = registry.get(new TopicPartition("test", 0));
        assertThat(p0).isNotNull();
        assertThat(p0.leader()).isEqualTo(0);

        PartitionInfo p1 = registry.get(new TopicPartition("test", 1));
        assertThat(p1).isNotNull();
        assertThat(p1.leader()).isEqualTo(1);
    }

    @Test
    void getReturnsNullForUnknownPartition() {
        PartitionRegistry registry = new PartitionRegistry(3);
        assertThat(registry.get(new TopicPartition("none", 0))).isNull();
    }

    @Test
    void electNewLeaderPicksIsrFollower() {
        PartitionRegistry registry = new PartitionRegistry(3);
        registry.assignPartitions("test", 1, 3);

        TopicPartition tp = new TopicPartition("test", 0);
        PartitionInfo original = registry.get(tp);
        assertThat(original.leader()).isEqualTo(0);
        assertThat(original.leaderEpoch()).isEqualTo(1);

        PartitionInfo updated = registry.electNewLeader(tp);
        assertThat(updated).isNotNull();
        assertThat(updated.leader()).isNotEqualTo(0);
        assertThat(updated.leaderEpoch()).isEqualTo(2);
        assertThat(updated.isr()).isEqualTo(original.isr());
    }

    @Test
    void electNewLeaderReturnsNullWhenNoAlternate() {
        PartitionRegistry registry = new PartitionRegistry(1);
        registry.assignPartitions("test", 1, 1);

        TopicPartition tp = new TopicPartition("test", 0);
        assertThat(registry.electNewLeader(tp)).isNull();
    }

    @Test
    void updateIsrNarrowsInSyncSet() {
        PartitionRegistry registry = new PartitionRegistry(3);
        registry.assignPartitions("test", 1, 3);

        TopicPartition tp = new TopicPartition("test", 0);
        PartitionInfo updated = registry.updateIsr(tp, List.of(0, 1));

        assertThat(updated.isr()).containsExactly(0, 1);
        assertThat(updated.replicas()).containsExactly(0, 1, 2);
    }

    @Test
    void partitionsLedByReturnCorrectPartitions() {
        PartitionRegistry registry = new PartitionRegistry(3);
        registry.assignPartitions("test", 6, 3);

        List<TopicPartition> ledBy0 = registry.partitionsLedBy(0);
        assertThat(ledBy0).hasSize(2);
        assertThat(ledBy0).allMatch(tp -> registry.get(tp).leader() == 0);
    }

    @Test
    void partitionsWithReplicaReturnsAll() {
        PartitionRegistry registry = new PartitionRegistry(3);
        registry.assignPartitions("test", 3, 3);

        // With RF=3 and 3 brokers, every broker hosts every partition
        assertThat(registry.partitionsWithReplica(0)).hasSize(3);
        assertThat(registry.partitionsWithReplica(1)).hasSize(3);
        assertThat(registry.partitionsWithReplica(2)).hasSize(3);
    }

    @Test
    void partitionsForTopicReturnsInOrder() {
        PartitionRegistry registry = new PartitionRegistry(3);
        registry.assignPartitions("test", 3, 3);

        List<PartitionInfo> infos = registry.partitionsForTopic("test", 3);
        assertThat(infos).hasSize(3);
        assertThat(infos.get(0).leader()).isEqualTo(0);
        assertThat(infos.get(1).leader()).isEqualTo(1);
        assertThat(infos.get(2).leader()).isEqualTo(2);
    }

    @Test
    void isLeaderAndIsReplicaChecks() {
        PartitionInfo info = new PartitionInfo(1, List.of(1, 2, 0), List.of(1, 2, 0), 1);
        assertThat(info.isLeader(1)).isTrue();
        assertThat(info.isLeader(0)).isFalse();
        assertThat(info.isReplica(0)).isTrue();
        assertThat(info.isReplica(5)).isFalse();
        assertThat(info.isInSync(2)).isTrue();
    }
}

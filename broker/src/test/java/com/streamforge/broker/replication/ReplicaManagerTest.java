package com.streamforge.broker.replication;

import com.streamforge.broker.topic.TopicPartition;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ReplicaManagerTest {

    private static final TopicPartition TP = new TopicPartition("test", 0);

    @Test
    void highWatermarkStartsAtZero() {
        ReplicaManager rm = new ReplicaManager(0);
        assertThat(rm.highWatermark(TP)).isEqualTo(0);
    }

    @Test
    void singleReplicaIsrAdvancesHwToLeo() {
        ReplicaManager rm = new ReplicaManager(0);
        PartitionInfo info = new PartitionInfo(0, List.of(0), List.of(0), 1);

        long hw = rm.advanceHighWatermark(TP, info, 5);
        assertThat(hw).isEqualTo(5);
    }

    @Test
    void hwAdvancesToMinIsrFetchOffset() {
        ReplicaManager rm = new ReplicaManager(0);
        PartitionInfo info = new PartitionInfo(0, List.of(0, 1, 2), List.of(0, 1, 2), 1);

        rm.updateReplicaFetchPosition(TP, 1, 3);
        rm.updateReplicaFetchPosition(TP, 2, 5);

        long hw = rm.advanceHighWatermark(TP, info, 10);
        assertThat(hw).isEqualTo(3);
    }

    @Test
    void hwDoesNotRegress() {
        ReplicaManager rm = new ReplicaManager(0);
        PartitionInfo info = new PartitionInfo(0, List.of(0, 1), List.of(0, 1), 1);

        rm.updateReplicaFetchPosition(TP, 1, 5);
        rm.advanceHighWatermark(TP, info, 5);
        assertThat(rm.highWatermark(TP)).isEqualTo(5);

        rm.updateReplicaFetchPosition(TP, 1, 3);
        rm.advanceHighWatermark(TP, info, 5);
        assertThat(rm.highWatermark(TP)).isEqualTo(5);
    }

    @Test
    void replicaCaughtUpWhenAtLeo() {
        ReplicaManager rm = new ReplicaManager(0);
        rm.updateReplicaFetchPosition(TP, 1, 10);
        assertThat(rm.isReplicaCaughtUp(TP, 1, 10)).isTrue();
        assertThat(rm.isReplicaCaughtUp(TP, 1, 11)).isFalse();
    }

    @Test
    void unknownReplicaIsNotCaughtUp() {
        ReplicaManager rm = new ReplicaManager(0);
        assertThat(rm.isReplicaCaughtUp(TP, 1, 5)).isFalse();
    }

    @Test
    void nonLeaderDoesNotAdvanceHw() {
        ReplicaManager rm = new ReplicaManager(1);
        PartitionInfo info = new PartitionInfo(0, List.of(0, 1), List.of(0, 1), 1);

        rm.updateReplicaFetchPosition(TP, 0, 10);
        long hw = rm.advanceHighWatermark(TP, info, 10);
        assertThat(hw).isEqualTo(0);
    }

    @Test
    void hwAdvancesAsReplicasCatchUp() {
        ReplicaManager rm = new ReplicaManager(0);
        PartitionInfo info = new PartitionInfo(0, List.of(0, 1, 2), List.of(0, 1, 2), 1);

        rm.updateReplicaFetchPosition(TP, 1, 2);
        rm.updateReplicaFetchPosition(TP, 2, 0);
        assertThat(rm.advanceHighWatermark(TP, info, 5)).isEqualTo(0);

        rm.updateReplicaFetchPosition(TP, 2, 2);
        assertThat(rm.advanceHighWatermark(TP, info, 5)).isEqualTo(2);

        rm.updateReplicaFetchPosition(TP, 1, 5);
        rm.updateReplicaFetchPosition(TP, 2, 5);
        assertThat(rm.advanceHighWatermark(TP, info, 5)).isEqualTo(5);
    }
}

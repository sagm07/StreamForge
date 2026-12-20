package com.streamforge.broker.replication;

import com.streamforge.broker.topic.TopicPartition;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

public final class ReplicaManager {

    private static final long REPLICA_LAG_TIME_MAX_MS = 10_000;

    private final int brokerId;
    private final ConcurrentHashMap<TopicPartition, Long> highWatermarks = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<ReplicaKey, ReplicaState> replicaStates = new ConcurrentHashMap<>();

    public ReplicaManager(int brokerId) {
        this.brokerId = brokerId;
    }

    public void updateReplicaFetchPosition(TopicPartition tp, int replicaId, long fetchOffset) {
        ReplicaKey key = new ReplicaKey(tp, replicaId);
        replicaStates.put(key, new ReplicaState(fetchOffset, System.currentTimeMillis()));
    }

    public long advanceHighWatermark(TopicPartition tp, PartitionInfo info, long leaderLeo) {
        if (!info.isLeader(brokerId)) return highWatermark(tp);

        long minOffset = leaderLeo;

        for (int replicaId : info.isr()) {
            if (replicaId == brokerId) continue;
            ReplicaKey key = new ReplicaKey(tp, replicaId);
            ReplicaState state = replicaStates.get(key);
            long replicaOffset = state != null ? state.fetchOffset() : 0;
            minOffset = Math.min(minOffset, replicaOffset);
        }

        long currentHw = highWatermark(tp);
        long newHw = Math.max(currentHw, minOffset);
        highWatermarks.put(tp, newHw);
        return newHw;
    }

    public long highWatermark(TopicPartition tp) {
        return highWatermarks.getOrDefault(tp, 0L);
    }

    public List<Integer> checkLaggingReplicas(TopicPartition tp, PartitionInfo info, long leaderLeo) {
        long now = System.currentTimeMillis();
        return info.isr().stream()
                .filter(id -> id != brokerId)
                .filter(id -> {
                    ReplicaState state = replicaStates.get(new ReplicaKey(tp, id));
                    if (state == null) return true;
                    boolean caughtUp = state.fetchOffset() >= leaderLeo;
                    if (caughtUp) return false;
                    return (now - state.lastFetchTimeMs()) > REPLICA_LAG_TIME_MAX_MS;
                })
                .toList();
    }

    public boolean isReplicaCaughtUp(TopicPartition tp, int replicaId, long leaderLeo) {
        ReplicaState state = replicaStates.get(new ReplicaKey(tp, replicaId));
        return state != null && state.fetchOffset() >= leaderLeo;
    }

    private record ReplicaKey(TopicPartition tp, int replicaId) {}

    private record ReplicaState(long fetchOffset, long lastFetchTimeMs) {}
}

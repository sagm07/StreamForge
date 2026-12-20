package com.streamforge.broker.topic;

import com.streamforge.storage.log.CommitLog;

import java.io.Closeable;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;

public final class TopicManager implements Closeable {

    private final Path dataDir;
    private final int maxSegmentBytes;
    private final int indexIntervalBytes;

    private final ConcurrentHashMap<String, Integer> topicPartitionCounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<TopicPartition, CommitLog> logs = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<TopicPartition, ConcurrentSkipListMap<Integer, Long>> epochStartOffsets =
            new ConcurrentHashMap<>();

    public TopicManager(Path dataDir, int maxSegmentBytes, int indexIntervalBytes) {
        this.dataDir = dataDir;
        this.maxSegmentBytes = maxSegmentBytes;
        this.indexIntervalBytes = indexIntervalBytes;
    }

    public boolean createTopic(String topic, int partitionCount) {
        if (topicPartitionCounts.putIfAbsent(topic, partitionCount) != null) {
            return false;
        }
        for (int i = 0; i < partitionCount; i++) {
            TopicPartition tp = new TopicPartition(topic, i);
            Path logDir = dataDir.resolve(topic).resolve("partition-" + i);
            logs.put(tp, new CommitLog(logDir, maxSegmentBytes, indexIntervalBytes));
            recordLeaderEpoch(tp, 1, 0);
        }
        return true;
    }

    public void recordLeaderEpoch(TopicPartition tp, int epoch, long startOffset) {
        epochStartOffsets.computeIfAbsent(tp, k -> new ConcurrentSkipListMap<>())
                .put(epoch, startOffset);
    }

    public long endOffsetForEpoch(TopicPartition tp, int epoch) {
        var cache = epochStartOffsets.get(tp);
        if (cache == null) return -1;
        Map.Entry<Integer, Long> higher = cache.higherEntry(epoch);
        return higher != null ? higher.getValue() : -1;
    }

    public boolean topicExists(String topic) {
        return topicPartitionCounts.containsKey(topic);
    }

    public int partitionCount(String topic) {
        Integer count = topicPartitionCounts.get(topic);
        return count == null ? -1 : count;
    }

    public CommitLog getLog(TopicPartition tp) {
        return logs.get(tp);
    }

    public Set<String> topicNames() {
        return Collections.unmodifiableSet(topicPartitionCounts.keySet());
    }

    public Map<String, Integer> allTopics() {
        return Collections.unmodifiableMap(topicPartitionCounts);
    }

    @Override
    public void close() {
        for (CommitLog log : logs.values()) {
            log.close();
        }
    }
}

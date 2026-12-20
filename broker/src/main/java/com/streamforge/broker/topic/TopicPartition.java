package com.streamforge.broker.topic;

import java.util.Objects;

public final class TopicPartition {

    private final String topic;
    private final int partition;

    public TopicPartition(String topic, int partition) {
        this.topic = Objects.requireNonNull(topic);
        this.partition = partition;
    }

    public String topic() { return topic; }
    public int partition() { return partition; }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof TopicPartition tp)) return false;
        return partition == tp.partition && topic.equals(tp.topic);
    }

    @Override
    public int hashCode() {
        return 31 * topic.hashCode() + partition;
    }

    @Override
    public String toString() {
        return topic + "-" + partition;
    }
}

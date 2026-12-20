package com.streamforge.broker.consumer;

import com.streamforge.broker.topic.TopicPartition;
import com.streamforge.common.errors.ErrorCode;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

public final class ConsumerGroupManager {

    private final ConcurrentHashMap<String, ConsumerGroup> groups = new ConcurrentHashMap<>();

    public ConsumerGroupManager() {}

    public JoinResult joinGroup(String groupId, String memberId, List<String> subscribedTopics) {
        ConsumerGroup group = groups.computeIfAbsent(groupId, k -> new ConsumerGroup());

        synchronized (group) {
            String assignedMemberId = memberId.isEmpty() ? group.generateMemberId() : memberId;

            group.addMember(assignedMemberId, subscribedTopics);
            group.incrementGeneration();

            String leaderId = group.leader();

            return new JoinResult(
                    ErrorCode.NONE,
                    group.generation(),
                    assignedMemberId,
                    leaderId,
                    group.memberIds()
            );
        }
    }

    public SyncResult syncGroup(String groupId, String memberId, int generationId,
                                List<MemberAssignment> assignments) {
        ConsumerGroup group = groups.get(groupId);
        if (group == null) {
            return new SyncResult(ErrorCode.UNKNOWN_GROUP, List.of());
        }

        synchronized (group) {
            if (group.generation() != generationId) {
                return new SyncResult(ErrorCode.GROUP_REBALANCING, List.of());
            }

            if (!assignments.isEmpty()) {
                group.setAssignments(assignments);
            }

            List<TopicPartitionEntry> myAssignment = group.assignmentFor(memberId);
            if (myAssignment == null) {
                return new SyncResult(ErrorCode.UNKNOWN_GROUP, List.of());
            }

            return new SyncResult(ErrorCode.NONE, myAssignment);
        }
    }

    public ErrorCode leaveGroup(String groupId, String memberId) {
        ConsumerGroup group = groups.get(groupId);
        if (group == null) return ErrorCode.UNKNOWN_GROUP;

        synchronized (group) {
            boolean removed = group.removeMember(memberId);
            if (!removed) return ErrorCode.UNKNOWN_GROUP;

            if (group.isEmpty()) {
                groups.remove(groupId);
            } else {
                group.incrementGeneration();
            }
            return ErrorCode.NONE;
        }
    }

    public ErrorCode commitOffsets(String groupId, String memberId, int generationId,
                                   List<OffsetEntry> offsets) {
        ConsumerGroup group = groups.get(groupId);
        if (group == null) return ErrorCode.UNKNOWN_GROUP;

        synchronized (group) {
            if (group.generation() != generationId) return ErrorCode.GROUP_REBALANCING;
            if (!group.hasMember(memberId)) return ErrorCode.UNKNOWN_GROUP;

            for (OffsetEntry entry : offsets) {
                group.commitOffset(entry.topic(), entry.partition(), entry.offset());
            }
            return ErrorCode.NONE;
        }
    }

    public OffsetFetchResult fetchOffsets(String groupId, List<TopicPartitionEntry> partitions) {
        ConsumerGroup group = groups.get(groupId);
        if (group == null) {
            return new OffsetFetchResult(ErrorCode.UNKNOWN_GROUP, List.of());
        }

        synchronized (group) {
            List<OffsetEntry> result = new ArrayList<>();
            for (TopicPartitionEntry tp : partitions) {
                long offset = group.committedOffset(tp.topic(), tp.partition());
                result.add(new OffsetEntry(tp.topic(), tp.partition(), offset));
            }
            return new OffsetFetchResult(ErrorCode.NONE, result);
        }
    }

    public ConsumerGroup getGroup(String groupId) {
        return groups.get(groupId);
    }

    public record JoinResult(ErrorCode errorCode, int generationId, String memberId,
                             String leaderId, List<String> members) {}

    public record SyncResult(ErrorCode errorCode, List<TopicPartitionEntry> assignments) {}

    public record OffsetFetchResult(ErrorCode errorCode, List<OffsetEntry> offsets) {}

    public record MemberAssignment(String memberId, List<TopicPartitionEntry> partitions) {
        public MemberAssignment {
            partitions = List.copyOf(partitions);
        }
    }

    public record TopicPartitionEntry(String topic, int partition) {}

    public record OffsetEntry(String topic, int partition, long offset) {}

    static final class ConsumerGroup {

        private final AtomicInteger memberCounter = new AtomicInteger(0);
        private final ConcurrentHashMap<String, List<String>> members = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, List<TopicPartitionEntry>> assignmentMap = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<TopicPartition, Long> committedOffsets = new ConcurrentHashMap<>();
        private int generation = 0;

        String generateMemberId() {
            return "member-" + memberCounter.incrementAndGet();
        }

        void addMember(String memberId, List<String> topics) {
            members.put(memberId, List.copyOf(topics));
        }

        boolean removeMember(String memberId) {
            assignmentMap.remove(memberId);
            return members.remove(memberId) != null;
        }

        boolean hasMember(String memberId) {
            return members.containsKey(memberId);
        }

        boolean isEmpty() {
            return members.isEmpty();
        }

        void incrementGeneration() {
            generation++;
            assignmentMap.clear();
        }

        int generation() { return generation; }

        String leader() {
            return members.keySet().stream().sorted().findFirst().orElse("");
        }

        List<String> memberIds() {
            return members.keySet().stream().sorted().toList();
        }

        void setAssignments(List<MemberAssignment> assignments) {
            for (MemberAssignment a : assignments) {
                assignmentMap.put(a.memberId(), a.partitions());
            }
        }

        List<TopicPartitionEntry> assignmentFor(String memberId) {
            return assignmentMap.getOrDefault(memberId, List.of());
        }

        void commitOffset(String topic, int partition, long offset) {
            committedOffsets.put(new TopicPartition(topic, partition), offset);
        }

        long committedOffset(String topic, int partition) {
            return committedOffsets.getOrDefault(new TopicPartition(topic, partition), -1L);
        }

        Map<TopicPartition, Long> allCommittedOffsets() {
            return Collections.unmodifiableMap(committedOffsets);
        }

        int memberCount() {
            return members.size();
        }
    }
}

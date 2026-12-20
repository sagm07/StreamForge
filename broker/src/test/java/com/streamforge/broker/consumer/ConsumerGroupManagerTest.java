package com.streamforge.broker.consumer;

import com.streamforge.common.errors.ErrorCode;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ConsumerGroupManagerTest {

    private ConsumerGroupManager manager;

    @BeforeEach
    void setUp() {
        manager = new ConsumerGroupManager();
    }

    @Test
    void joinGroupAssignsMemberId() {
        var result = manager.joinGroup("group-1", "", List.of("topic-a"));
        assertThat(result.errorCode()).isEqualTo(ErrorCode.NONE);
        assertThat(result.memberId()).isNotEmpty();
        assertThat(result.generationId()).isEqualTo(1);
        assertThat(result.leaderId()).isEqualTo(result.memberId());
        assertThat(result.members()).containsExactly(result.memberId());
    }

    @Test
    void joinGroupWithExplicitMemberId() {
        var result = manager.joinGroup("group-1", "my-member", List.of("topic-a"));
        assertThat(result.errorCode()).isEqualTo(ErrorCode.NONE);
        assertThat(result.memberId()).isEqualTo("my-member");
    }

    @Test
    void secondMemberJoinBumpsGeneration() {
        var r1 = manager.joinGroup("group-1", "m1", List.of("topic-a"));
        var r2 = manager.joinGroup("group-1", "m2", List.of("topic-a"));

        assertThat(r2.generationId()).isEqualTo(2);
        assertThat(r2.members()).containsExactly("m1", "m2");
    }

    @Test
    void leaderIsLowestSortedMember() {
        manager.joinGroup("group-1", "m-beta", List.of("topic-a"));
        var r = manager.joinGroup("group-1", "m-alpha", List.of("topic-a"));
        assertThat(r.leaderId()).isEqualTo("m-alpha");
    }

    @Test
    void syncGroupStoresAndReturnsAssignments() {
        manager.joinGroup("group-1", "m1", List.of("topic-a"));
        var joinResult = manager.joinGroup("group-1", "m2", List.of("topic-a"));

        var assignments = List.of(
                new ConsumerGroupManager.MemberAssignment("m1",
                        List.of(new ConsumerGroupManager.TopicPartitionEntry("topic-a", 0))),
                new ConsumerGroupManager.MemberAssignment("m2",
                        List.of(new ConsumerGroupManager.TopicPartitionEntry("topic-a", 1)))
        );

        var syncM1 = manager.syncGroup("group-1", "m1", joinResult.generationId(), assignments);
        assertThat(syncM1.errorCode()).isEqualTo(ErrorCode.NONE);
        assertThat(syncM1.assignments()).hasSize(1);
        assertThat(syncM1.assignments().get(0).topic()).isEqualTo("topic-a");
        assertThat(syncM1.assignments().get(0).partition()).isEqualTo(0);

        var syncM2 = manager.syncGroup("group-1", "m2", joinResult.generationId(), List.of());
        assertThat(syncM2.errorCode()).isEqualTo(ErrorCode.NONE);
        assertThat(syncM2.assignments()).hasSize(1);
        assertThat(syncM2.assignments().get(0).partition()).isEqualTo(1);
    }

    @Test
    void syncGroupRejectsStaleGeneration() {
        manager.joinGroup("group-1", "m1", List.of("topic-a"));
        manager.joinGroup("group-1", "m2", List.of("topic-a"));

        var result = manager.syncGroup("group-1", "m1", 999, List.of());
        assertThat(result.errorCode()).isEqualTo(ErrorCode.GROUP_REBALANCING);
    }

    @Test
    void syncGroupRejectsUnknownGroup() {
        var result = manager.syncGroup("no-such-group", "m1", 1, List.of());
        assertThat(result.errorCode()).isEqualTo(ErrorCode.UNKNOWN_GROUP);
    }

    @Test
    void leaveGroupRemovesMember() {
        manager.joinGroup("group-1", "m1", List.of("topic-a"));
        manager.joinGroup("group-1", "m2", List.of("topic-a"));

        ErrorCode error = manager.leaveGroup("group-1", "m1");
        assertThat(error).isEqualTo(ErrorCode.NONE);

        var group = manager.getGroup("group-1");
        assertThat(group.memberCount()).isEqualTo(1);
    }

    @Test
    void leaveGroupRemovesEmptyGroup() {
        manager.joinGroup("group-1", "m1", List.of("topic-a"));
        manager.leaveGroup("group-1", "m1");

        assertThat(manager.getGroup("group-1")).isNull();
    }

    @Test
    void leaveUnknownGroupReturnsError() {
        assertThat(manager.leaveGroup("no-such", "m1")).isEqualTo(ErrorCode.UNKNOWN_GROUP);
    }

    @Test
    void commitAndFetchOffsets() {
        var join = manager.joinGroup("group-1", "m1", List.of("topic-a"));

        var offsets = List.of(
                new ConsumerGroupManager.OffsetEntry("topic-a", 0, 42),
                new ConsumerGroupManager.OffsetEntry("topic-a", 1, 100)
        );
        ErrorCode commitResult = manager.commitOffsets("group-1", "m1", join.generationId(), offsets);
        assertThat(commitResult).isEqualTo(ErrorCode.NONE);

        var fetchResult = manager.fetchOffsets("group-1", List.of(
                new ConsumerGroupManager.TopicPartitionEntry("topic-a", 0),
                new ConsumerGroupManager.TopicPartitionEntry("topic-a", 1),
                new ConsumerGroupManager.TopicPartitionEntry("topic-a", 2)
        ));
        assertThat(fetchResult.errorCode()).isEqualTo(ErrorCode.NONE);
        assertThat(fetchResult.offsets()).hasSize(3);
        assertThat(fetchResult.offsets().get(0).offset()).isEqualTo(42);
        assertThat(fetchResult.offsets().get(1).offset()).isEqualTo(100);
        assertThat(fetchResult.offsets().get(2).offset()).isEqualTo(-1);
    }

    @Test
    void commitOffsetsRejectsStaleGeneration() {
        manager.joinGroup("group-1", "m1", List.of("topic-a"));
        var error = manager.commitOffsets("group-1", "m1", 999,
                List.of(new ConsumerGroupManager.OffsetEntry("topic-a", 0, 10)));
        assertThat(error).isEqualTo(ErrorCode.GROUP_REBALANCING);
    }

    @Test
    void commitOffsetsRejectsUnknownMember() {
        var join = manager.joinGroup("group-1", "m1", List.of("topic-a"));
        var error = manager.commitOffsets("group-1", "unknown", join.generationId(),
                List.of(new ConsumerGroupManager.OffsetEntry("topic-a", 0, 10)));
        assertThat(error).isEqualTo(ErrorCode.UNKNOWN_GROUP);
    }

    @Test
    void fetchOffsetsForUnknownGroup() {
        var result = manager.fetchOffsets("no-such", List.of(
                new ConsumerGroupManager.TopicPartitionEntry("topic-a", 0)));
        assertThat(result.errorCode()).isEqualTo(ErrorCode.UNKNOWN_GROUP);
    }
}

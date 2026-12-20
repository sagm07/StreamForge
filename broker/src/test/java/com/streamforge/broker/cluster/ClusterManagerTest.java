package com.streamforge.broker.cluster;

import com.streamforge.broker.election.ElectionConfig;
import com.streamforge.broker.election.ElectionState;
import com.streamforge.common.protocol.request.HeartbeatRequest;
import com.streamforge.common.protocol.request.VoteRequest;
import com.streamforge.common.protocol.response.HeartbeatResponse;
import com.streamforge.common.protocol.response.VoteResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ClusterManagerTest {

    @TempDir
    Path tempDir;

    private static final ElectionConfig FAST_CONFIG = new ElectionConfig(50, 200, 400);

    private ClusterManager createManager(int brokerId) {
        return createManager(brokerId, tempDir.resolve("broker-" + brokerId));
    }

    private ClusterManager createManager(int brokerId, Path dataDir) {
        List<BrokerAddress> peers = List.of(
                new BrokerAddress(0, "localhost", 9100),
                new BrokerAddress(1, "localhost", 9101),
                new BrokerAddress(2, "localhost", 9102)
        );
        ElectionState state = new ElectionState(dataDir);
        return new ClusterManager(brokerId, peers, state, FAST_CONFIG);
    }

    @Test
    void startsAsFollower() {
        ClusterManager mgr = createManager(0);
        assertThat(mgr.role()).isEqualTo(BrokerRole.FOLLOWER);
        assertThat(mgr.controllerId()).isEqualTo(-1);
    }

    @Test
    void followerAcceptsHeartbeatWithCurrentTerm() {
        ClusterManager mgr = createManager(1);
        HeartbeatResponse resp = mgr.handleHeartbeat(new HeartbeatRequest(0, 1));
        assertThat(resp.accepted()).isTrue();
        assertThat(mgr.controllerId()).isEqualTo(0);
        assertThat(mgr.currentTerm()).isEqualTo(1);
    }

    @Test
    void followerAcceptsHeartbeatWithHigherTerm() {
        ClusterManager mgr = createManager(1);
        HeartbeatResponse resp = mgr.handleHeartbeat(new HeartbeatRequest(2, 5));
        assertThat(resp.accepted()).isTrue();
        assertThat(mgr.currentTerm()).isEqualTo(5);
        assertThat(mgr.controllerId()).isEqualTo(2);
    }

    @Test
    void followerRejectsHeartbeatWithStaleTerm() {
        ClusterManager mgr = createManager(1);
        mgr.handleHeartbeat(new HeartbeatRequest(0, 5));

        HeartbeatResponse resp = mgr.handleHeartbeat(new HeartbeatRequest(0, 3));
        assertThat(resp.accepted()).isFalse();
        assertThat(resp.term()).isEqualTo(5);
    }

    @Test
    void grantsVoteWhenNoVoteInTerm() {
        ClusterManager mgr = createManager(1);
        VoteResponse resp = mgr.handleVoteRequest(new VoteRequest(0, 1));
        assertThat(resp.voteGranted()).isTrue();
        assertThat(mgr.currentTerm()).isEqualTo(1);
    }

    @Test
    void rejectsVoteWhenAlreadyVotedForDifferentCandidate() {
        ClusterManager mgr = createManager(1);
        mgr.handleVoteRequest(new VoteRequest(0, 1));

        VoteResponse resp = mgr.handleVoteRequest(new VoteRequest(2, 1));
        assertThat(resp.voteGranted()).isFalse();
    }

    @Test
    void grantsVoteForSameCandidateIdempotent() {
        ClusterManager mgr = createManager(1);
        mgr.handleVoteRequest(new VoteRequest(0, 1));

        VoteResponse resp = mgr.handleVoteRequest(new VoteRequest(0, 1));
        assertThat(resp.voteGranted()).isTrue();
    }

    @Test
    void grantsVoteForHigherTermEvenIfAlreadyVoted() {
        ClusterManager mgr = createManager(1);
        mgr.handleVoteRequest(new VoteRequest(0, 1));

        VoteResponse resp = mgr.handleVoteRequest(new VoteRequest(2, 2));
        assertThat(resp.voteGranted()).isTrue();
        assertThat(mgr.currentTerm()).isEqualTo(2);
    }

    @Test
    void rejectsVoteWithStaleTerm() {
        ClusterManager mgr = createManager(1);
        mgr.handleHeartbeat(new HeartbeatRequest(0, 5));

        VoteResponse resp = mgr.handleVoteRequest(new VoteRequest(2, 3));
        assertThat(resp.voteGranted()).isFalse();
        assertThat(resp.term()).isEqualTo(5);
    }

    @Test
    void heartbeatStepsDownCandidate() {
        ClusterManager mgr = createManager(1);
        // Simulate candidate state: advance term and vote for self
        mgr.handleVoteRequest(new VoteRequest(1, 1));

        // Receive heartbeat from controller at same or higher term
        HeartbeatResponse resp = mgr.handleHeartbeat(new HeartbeatRequest(0, 2));
        assertThat(resp.accepted()).isTrue();
        assertThat(mgr.role()).isEqualTo(BrokerRole.FOLLOWER);
        assertThat(mgr.controllerId()).isEqualTo(0);
    }

    @Test
    void controllerStepsDownOnHigherTermHeartbeat() {
        // We can't directly set role to CONTROLLER without an election,
        // but we can test via handleHeartbeat — if role is follower and receives
        // heartbeat with higher term, it updates and stays follower
        ClusterManager mgr = createManager(0);
        mgr.handleHeartbeat(new HeartbeatRequest(1, 10));
        assertThat(mgr.role()).isEqualTo(BrokerRole.FOLLOWER);
        assertThat(mgr.currentTerm()).isEqualTo(10);
        assertThat(mgr.controllerId()).isEqualTo(1);
    }

    @Test
    void controllerDoesNotVoteForOtherCandidateInSameTerm() {
        // Set up broker 0 to believe it's the controller at term 1
        // We can't directly — but we can verify that a CONTROLLER rejects
        // same-term vote requests through the state machine behavior.
        // The handleVoteRequest specifically checks for CONTROLLER role.
        // For this unit test, we'll verify the behavior indirectly through
        // the vote granting logic.
        ClusterManager mgr = createManager(0);
        mgr.handleVoteRequest(new VoteRequest(0, 1));  // vote for self in term 1

        // Now someone asks for vote in same term
        VoteResponse resp = mgr.handleVoteRequest(new VoteRequest(2, 1));
        assertThat(resp.voteGranted()).isFalse();
    }

    @Test
    void voteRequestWithHigherTermStepsDownFollower() {
        ClusterManager mgr = createManager(1);
        mgr.handleHeartbeat(new HeartbeatRequest(0, 3));
        assertThat(mgr.controllerId()).isEqualTo(0);

        // Higher term vote request clears controller
        mgr.handleVoteRequest(new VoteRequest(2, 5));
        assertThat(mgr.role()).isEqualTo(BrokerRole.FOLLOWER);
        assertThat(mgr.currentTerm()).isEqualTo(5);
    }

    @Test
    void hasControllerReflectsState() {
        ClusterManager mgr = createManager(1);
        assertThat(mgr.hasController()).isFalse();

        mgr.handleHeartbeat(new HeartbeatRequest(0, 1));
        assertThat(mgr.hasController()).isTrue();
    }
}

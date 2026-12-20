package com.streamforge.broker.election;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ElectionStateTest {

    @TempDir
    Path tempDir;

    @Test
    void startsAtTermZeroWithNoVote() {
        ElectionState state = new ElectionState(tempDir);
        assertThat(state.currentTerm()).isEqualTo(0);
        assertThat(state.votedFor()).isEqualTo(-1);
    }

    @Test
    void advanceTermResetsVote() {
        ElectionState state = new ElectionState(tempDir);
        state.castVote(1, 2);
        assertThat(state.votedFor()).isEqualTo(2);

        state.advanceTerm(2);
        assertThat(state.currentTerm()).isEqualTo(2);
        assertThat(state.votedFor()).isEqualTo(-1);
    }

    @Test
    void advanceTermRejectsRegression() {
        ElectionState state = new ElectionState(tempDir);
        state.advanceTerm(5);

        assertThatThrownBy(() -> state.advanceTerm(3))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> state.advanceTerm(5))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void castVoteGrantsWhenNoVoteInTerm() {
        ElectionState state = new ElectionState(tempDir);
        state.advanceTerm(1);
        assertThat(state.castVote(1, 2)).isTrue();
        assertThat(state.votedFor()).isEqualTo(2);
    }

    @Test
    void castVoteRejectsWhenAlreadyVotedForDifferentCandidate() {
        ElectionState state = new ElectionState(tempDir);
        state.advanceTerm(1);
        state.castVote(1, 2);
        assertThat(state.castVote(1, 3)).isFalse();
        assertThat(state.votedFor()).isEqualTo(2);
    }

    @Test
    void castVoteIdempotentForSameCandidate() {
        ElectionState state = new ElectionState(tempDir);
        state.advanceTerm(1);
        assertThat(state.castVote(1, 2)).isTrue();
        assertThat(state.castVote(1, 2)).isTrue();
        assertThat(state.votedFor()).isEqualTo(2);
    }

    @Test
    void castVoteAdvancesTermWhenHigher() {
        ElectionState state = new ElectionState(tempDir);
        assertThat(state.castVote(5, 1)).isTrue();
        assertThat(state.currentTerm()).isEqualTo(5);
        assertThat(state.votedFor()).isEqualTo(1);
    }

    @Test
    void castVoteRejectsLowerTerm() {
        ElectionState state = new ElectionState(tempDir);
        state.advanceTerm(5);
        assertThat(state.castVote(3, 1)).isFalse();
        assertThat(state.currentTerm()).isEqualTo(5);
    }

    @Test
    void setTermIfNewerAdvances() {
        ElectionState state = new ElectionState(tempDir);
        state.castVote(3, 1);
        state.setTermIfNewer(5);
        assertThat(state.currentTerm()).isEqualTo(5);
        assertThat(state.votedFor()).isEqualTo(-1);
    }

    @Test
    void setTermIfNewerIgnoresLowerTerm() {
        ElectionState state = new ElectionState(tempDir);
        state.advanceTerm(5);
        state.castVote(5, 2);
        state.setTermIfNewer(3);
        assertThat(state.currentTerm()).isEqualTo(5);
        assertThat(state.votedFor()).isEqualTo(2);
    }

    @Test
    void persistsAcrossInstances() {
        ElectionState state1 = new ElectionState(tempDir);
        state1.advanceTerm(7);
        state1.castVote(7, 2);

        ElectionState state2 = new ElectionState(tempDir);
        assertThat(state2.currentTerm()).isEqualTo(7);
        assertThat(state2.votedFor()).isEqualTo(2);
    }

    @Test
    void handlesMissingFile() {
        ElectionState state = new ElectionState(tempDir.resolve("nonexistent"));
        assertThat(state.currentTerm()).isEqualTo(0);
        assertThat(state.votedFor()).isEqualTo(-1);
    }

    @Test
    void handlesCorruptFile() throws Exception {
        Path dir = tempDir.resolve("corrupt");
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("election.state"), "garbage\n", StandardCharsets.UTF_8);

        ElectionState state = new ElectionState(dir);
        assertThat(state.currentTerm()).isEqualTo(0);
        assertThat(state.votedFor()).isEqualTo(-1);
    }

    @Test
    void handlesLeftoverTmpFile() throws Exception {
        Files.writeString(tempDir.resolve("election.state.tmp"), "stale", StandardCharsets.UTF_8);

        ElectionState state = new ElectionState(tempDir);
        state.advanceTerm(1);
        assertThat(state.currentTerm()).isEqualTo(1);

        ElectionState state2 = new ElectionState(tempDir);
        assertThat(state2.currentTerm()).isEqualTo(1);
    }

    @Test
    void restartDoesNotRegressTerm() {
        ElectionState state1 = new ElectionState(tempDir);
        state1.advanceTerm(10);

        ElectionState state2 = new ElectionState(tempDir);
        assertThat(state2.currentTerm()).isEqualTo(10);
        assertThatThrownBy(() -> state2.advanceTerm(5))
                .isInstanceOf(IllegalArgumentException.class);
    }
}

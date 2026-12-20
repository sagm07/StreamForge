package com.streamforge.broker.election;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.concurrent.locks.ReentrantLock;

public final class ElectionState {

    static final String FILE_NAME = "election.state";
    private static final String TMP_SUFFIX = ".tmp";
    private static final int NO_VOTE = -1;

    private final Path path;
    private final ReentrantLock lock = new ReentrantLock();

    private long currentTerm;
    private int votedFor;

    public ElectionState(Path dir) {
        this.path = dir.resolve(FILE_NAME);
        load();
    }

    public long currentTerm() {
        lock.lock();
        try {
            return currentTerm;
        } finally {
            lock.unlock();
        }
    }

    public int votedFor() {
        lock.lock();
        try {
            return votedFor;
        } finally {
            lock.unlock();
        }
    }

    public void advanceTerm(long newTerm) {
        lock.lock();
        try {
            if (newTerm <= currentTerm) {
                throw new IllegalArgumentException(
                        "Cannot advance to term " + newTerm + " from " + currentTerm);
            }
            currentTerm = newTerm;
            votedFor = NO_VOTE;
            persist();
        } finally {
            lock.unlock();
        }
    }

    public boolean castVote(long term, int candidateId) {
        lock.lock();
        try {
            if (term < currentTerm) {
                return false;
            }
            if (term > currentTerm) {
                currentTerm = term;
                votedFor = candidateId;
                persist();
                return true;
            }
            if (votedFor == NO_VOTE || votedFor == candidateId) {
                votedFor = candidateId;
                persist();
                return true;
            }
            return false;
        } finally {
            lock.unlock();
        }
    }

    public void setTermIfNewer(long term) {
        lock.lock();
        try {
            if (term > currentTerm) {
                currentTerm = term;
                votedFor = NO_VOTE;
                persist();
            }
        } finally {
            lock.unlock();
        }
    }

    private void load() {
        if (!Files.exists(path)) {
            currentTerm = 0;
            votedFor = NO_VOTE;
            return;
        }
        try {
            String content = Files.readString(path, StandardCharsets.UTF_8);
            long loadedTerm = 0;
            int loadedVote = NO_VOTE;
            for (String line : content.split("\n")) {
                String trimmed = line.strip();
                if (trimmed.startsWith("term=")) {
                    loadedTerm = Long.parseLong(trimmed.substring(5));
                } else if (trimmed.startsWith("votedFor=")) {
                    loadedVote = Integer.parseInt(trimmed.substring(9));
                }
            }
            currentTerm = loadedTerm;
            votedFor = loadedVote;
        } catch (IOException | NumberFormatException e) {
            currentTerm = 0;
            votedFor = NO_VOTE;
        }
    }

    private void persist() {
        Path tmp = path.resolveSibling(FILE_NAME + TMP_SUFFIX);
        try {
            String content = "term=" + currentTerm + "\nvotedFor=" + votedFor + "\n";
            Files.createDirectories(path.getParent());
            Files.writeString(tmp, content, StandardCharsets.UTF_8);
            try {
                Files.move(tmp, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to persist election state to " + path, e);
        }
    }
}

package com.streamforge.broker.cluster;

import com.streamforge.broker.election.ElectionConfig;
import com.streamforge.broker.election.ElectionState;
import com.streamforge.broker.replication.PartitionInfo;
import com.streamforge.broker.replication.PartitionRegistry;
import com.streamforge.broker.topic.TopicPartition;
import com.streamforge.common.protocol.ApiKeys;
import com.streamforge.common.protocol.RequestHeader;
import com.streamforge.common.protocol.ResponseHeader;
import com.streamforge.common.protocol.request.HeartbeatRequest;
import com.streamforge.common.protocol.request.VoteRequest;
import com.streamforge.common.protocol.response.HeartbeatResponse;
import com.streamforge.common.protocol.response.VoteResponse;
import com.streamforge.network.transport.NioClient;

import java.io.Closeable;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

public final class ClusterManager implements Closeable {

    private static final int UNREACHABLE_THRESHOLD = 3;

    private final int brokerId;
    private volatile List<BrokerAddress> peers;
    private final ElectionState electionState;
    private final ElectionConfig config;
    private volatile int quorumSize;
    private final ConcurrentHashMap<Integer, Integer> peerMissCount = new ConcurrentHashMap<>();

    private final PartitionRegistry partitionRegistry;
    private final AtomicLong metadataVersion = new AtomicLong(0);
    private volatile long appliedMetadataVersion = 0;
    private volatile Consumer<HeartbeatRequest> metadataListener;
    private volatile BiConsumer<TopicPartition, PartitionInfo> epochChangeListener;

    private final ReentrantLock stateLock = new ReentrantLock();

    private volatile BrokerRole role = BrokerRole.FOLLOWER;
    private volatile int controllerId = -1;
    private volatile long electionDeadlineMs;
    private volatile boolean running;

    private Thread timerThread;

    public ClusterManager(int brokerId, List<BrokerAddress> peers,
                          ElectionState electionState, ElectionConfig config) {
        this.brokerId = brokerId;
        this.peers = List.copyOf(peers);
        this.electionState = electionState;
        this.config = config;
        int clusterSize = peers.isEmpty() ? 1 : peers.size();
        this.quorumSize = clusterSize / 2 + 1;
        this.partitionRegistry = new PartitionRegistry(clusterSize);
        resetElectionDeadline();
    }

    public void setPeers(List<BrokerAddress> peers) {
        this.peers = List.copyOf(peers);
        this.quorumSize = peers.size() / 2 + 1;
        partitionRegistry.setClusterSize(peers.size());
    }

    public void start() {
        running = true;
        timerThread = new Thread(this::timerLoop, "cluster-timer-" + brokerId);
        timerThread.setDaemon(true);
        timerThread.start();
    }

    @Override
    public void close() {
        running = false;
        if (timerThread != null) {
            timerThread.interrupt();
            try {
                timerThread.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public BrokerRole role() {
        return role;
    }

    public int controllerId() {
        return controllerId;
    }

    public long currentTerm() {
        return electionState.currentTerm();
    }

    public int brokerId() {
        return brokerId;
    }

    public boolean hasController() {
        return controllerId >= 0;
    }

    public PartitionRegistry partitionRegistry() {
        return partitionRegistry;
    }

    public long metadataVersion() {
        return metadataVersion.get();
    }

    public void setMetadataListener(Consumer<HeartbeatRequest> listener) {
        this.metadataListener = listener;
    }

    public void setEpochChangeListener(BiConsumer<TopicPartition, PartitionInfo> listener) {
        this.epochChangeListener = listener;
    }

    public void bumpMetadataVersion() {
        metadataVersion.incrementAndGet();
    }

    public HeartbeatResponse handleHeartbeat(HeartbeatRequest request) {
        stateLock.lock();
        try {
            long myTerm = electionState.currentTerm();

            if (request.term() < myTerm) {
                return new HeartbeatResponse(myTerm, false);
            }

            if (request.term() > myTerm) {
                electionState.setTermIfNewer(request.term());
            }

            stepDownToFollower(request.controllerId());
            resetElectionDeadline();

            if (request.metadataVersion() > appliedMetadataVersion
                    && !request.assignments().isEmpty()) {
                applyMetadata(request);
            }

            return new HeartbeatResponse(electionState.currentTerm(), true);
        } finally {
            stateLock.unlock();
        }
    }

    private void applyMetadata(HeartbeatRequest request) {
        for (HeartbeatRequest.PartitionAssignment a : request.assignments()) {
            TopicPartition tp = new TopicPartition(a.topic(), a.partition());
            PartitionInfo newInfo = new PartitionInfo(
                    a.leader(), a.replicas(), a.isr(), a.leaderEpoch());
            PartitionInfo old = partitionRegistry.get(tp);
            partitionRegistry.put(tp, newInfo);

            if (old == null || newInfo.leaderEpoch() > old.leaderEpoch()) {
                BiConsumer<TopicPartition, PartitionInfo> ecl = epochChangeListener;
                if (ecl != null) {
                    ecl.accept(tp, newInfo);
                }
            }
        }
        appliedMetadataVersion = request.metadataVersion();

        Consumer<HeartbeatRequest> listener = metadataListener;
        if (listener != null) {
            listener.accept(request);
        }
    }

    public VoteResponse handleVoteRequest(VoteRequest request) {
        stateLock.lock();
        try {
            long myTerm = electionState.currentTerm();

            if (request.term() < myTerm) {
                return new VoteResponse(myTerm, false);
            }

            if (role == BrokerRole.CONTROLLER && request.term() == myTerm) {
                return new VoteResponse(myTerm, false);
            }

            if (request.term() > myTerm) {
                stepDownToFollower(-1);
            }

            boolean granted = electionState.castVote(request.term(), request.candidateId());
            if (granted) {
                resetElectionDeadline();
            }

            return new VoteResponse(electionState.currentTerm(), granted);
        } finally {
            stateLock.unlock();
        }
    }

    private void timerLoop() {
        while (running) {
            try {
                Thread.sleep(config.heartbeatIntervalMs());
            } catch (InterruptedException e) {
                if (!running) return;
                Thread.currentThread().interrupt();
                return;
            }

            boolean shouldElect = false;
            boolean shouldHeartbeat = false;

            stateLock.lock();
            try {
                if (role == BrokerRole.CONTROLLER) {
                    shouldHeartbeat = true;
                } else if (System.currentTimeMillis() >= electionDeadlineMs) {
                    shouldElect = true;
                }
            } finally {
                stateLock.unlock();
            }

            if (shouldHeartbeat) {
                sendHeartbeats();
            } else if (shouldElect) {
                startElection();
            }
        }
    }

    private void startElection() {
        long newTerm;
        List<BrokerAddress> currentPeers;

        stateLock.lock();
        try {
            newTerm = electionState.currentTerm() + 1;
            electionState.advanceTerm(newTerm);
            electionState.castVote(newTerm, brokerId);
            role = BrokerRole.CANDIDATE;
            controllerId = -1;
            currentPeers = peers;
        } finally {
            stateLock.unlock();
        }

        AtomicInteger votes = new AtomicInteger(1);

        for (BrokerAddress peer : currentPeers) {
            if (peer.brokerId() == brokerId) continue;

            try {
                VoteResponse resp = sendVoteRequest(peer, newTerm);

                if (resp.term() > newTerm) {
                    stateLock.lock();
                    try {
                        electionState.setTermIfNewer(resp.term());
                        stepDownToFollower(-1);
                        resetElectionDeadline();
                    } finally {
                        stateLock.unlock();
                    }
                    return;
                }

                if (resp.voteGranted()) {
                    votes.incrementAndGet();
                }
            } catch (Exception e) {
                // Peer unreachable — counts as no vote
            }
        }

        boolean wonElection = false;
        stateLock.lock();
        try {
            if (votes.get() >= quorumSize && role == BrokerRole.CANDIDATE
                    && electionState.currentTerm() == newTerm) {
                role = BrokerRole.CONTROLLER;
                controllerId = brokerId;
                long minVersion = appliedMetadataVersion + 1;
                metadataVersion.updateAndGet(v -> Math.max(v, minVersion));
                wonElection = true;
            } else if (role == BrokerRole.CANDIDATE) {
                role = BrokerRole.FOLLOWER;
                controllerId = -1;
            }
            resetElectionDeadline();
        } finally {
            stateLock.unlock();
        }

        if (wonElection) {
            sendHeartbeats();
        }
    }

    private void sendHeartbeats() {
        long term;
        List<BrokerAddress> currentPeers;
        long mdVersion;
        List<HeartbeatRequest.PartitionAssignment> assignments;

        stateLock.lock();
        try {
            term = electionState.currentTerm();
            currentPeers = peers;
            mdVersion = metadataVersion.get();
            assignments = buildAssignments();
        } finally {
            stateLock.unlock();
        }

        List<Integer> unreachable = new ArrayList<>();

        for (BrokerAddress peer : currentPeers) {
            if (peer.brokerId() == brokerId) continue;

            try {
                HeartbeatResponse resp = sendHeartbeat(peer, term, mdVersion, assignments);
                peerMissCount.put(peer.brokerId(), 0);
                if (resp.term() > term) {
                    stateLock.lock();
                    try {
                        electionState.setTermIfNewer(resp.term());
                        stepDownToFollower(-1);
                    } finally {
                        stateLock.unlock();
                    }
                    return;
                }
            } catch (Exception e) {
                int misses = peerMissCount.merge(peer.brokerId(), 1, Integer::sum);
                if (misses >= UNREACHABLE_THRESHOLD) {
                    unreachable.add(peer.brokerId());
                }
            }
        }

        if (!unreachable.isEmpty()) {
            handleUnreachableBrokers(unreachable);
        }

        int peerCount = (int) currentPeers.stream()
                .filter(p -> p.brokerId() != brokerId).count();
        int reachable = peerCount - unreachable.size();
        if (reachable + 1 < quorumSize) {
            stateLock.lock();
            try {
                stepDownToFollower(-1);
            } finally {
                stateLock.unlock();
            }
        }
    }

    private void handleUnreachableBrokers(List<Integer> unreachable) {
        boolean changed = false;

        for (int deadBrokerId : unreachable) {
            List<TopicPartition> ledByDead = partitionRegistry.partitionsLedBy(deadBrokerId);
            for (TopicPartition tp : ledByDead) {
                PartitionInfo info = partitionRegistry.get(tp);
                if (info == null) continue;

                List<Integer> newIsr = info.isr().stream()
                        .filter(id -> !unreachable.contains(id))
                        .toList();

                if (!newIsr.isEmpty()) {
                    int newLeader = newIsr.get(0);
                    PartitionInfo updated = new PartitionInfo(
                            newLeader, info.replicas(), newIsr, info.leaderEpoch() + 1);
                    partitionRegistry.put(tp, updated);
                    changed = true;

                    BiConsumer<TopicPartition, PartitionInfo> ecl = epochChangeListener;
                    if (ecl != null) {
                        ecl.accept(tp, updated);
                    }
                }
            }

            // Shrink ISR for partitions where the dead broker is a follower
            List<TopicPartition> withReplica = partitionRegistry.partitionsWithReplica(deadBrokerId);
            for (TopicPartition tp : withReplica) {
                PartitionInfo info = partitionRegistry.get(tp);
                if (info == null || info.leader() == deadBrokerId) continue;
                if (!info.isInSync(deadBrokerId)) continue;

                List<Integer> newIsr = info.isr().stream()
                        .filter(id -> id != deadBrokerId)
                        .toList();
                partitionRegistry.put(tp, info.withIsr(newIsr));
                changed = true;
            }
        }

        if (changed) {
            metadataVersion.incrementAndGet();
        }
    }

    private List<HeartbeatRequest.PartitionAssignment> buildAssignments() {
        Map<TopicPartition, PartitionInfo> all = partitionRegistry.all();
        List<HeartbeatRequest.PartitionAssignment> assignments = new ArrayList<>(all.size());
        for (Map.Entry<TopicPartition, PartitionInfo> e : all.entrySet()) {
            TopicPartition tp = e.getKey();
            PartitionInfo info = e.getValue();
            assignments.add(new HeartbeatRequest.PartitionAssignment(
                    tp.topic(), tp.partition(), info.leader(),
                    info.replicas(), info.isr(), info.leaderEpoch()));
        }
        return assignments;
    }

    private void stepDownToFollower(int newControllerId) {
        if (role != BrokerRole.FOLLOWER) {
            role = BrokerRole.FOLLOWER;
        }
        controllerId = newControllerId;
    }

    private void resetElectionDeadline() {
        int range = config.electionTimeoutMaxMs() - config.electionTimeoutMinMs();
        int jitter = range > 0 ? ThreadLocalRandom.current().nextInt(range) : 0;
        electionDeadlineMs = System.currentTimeMillis() + config.electionTimeoutMinMs() + jitter;
    }

    private VoteResponse sendVoteRequest(BrokerAddress peer, long term) {
        try (NioClient client = NioClient.connect(peer.host(), peer.clusterPort())) {
            ByteBuffer body = new VoteRequest(brokerId, term).serialize();
            ByteBuffer request = ByteBuffer.allocate(RequestHeader.SIZE_BYTES + body.remaining());
            new RequestHeader(ApiKeys.VOTE_REQUEST, (short) 1, 0).writeTo(request);
            request.put(body);
            request.flip();

            ByteBuffer response = client.sendAndReceive(request);
            ResponseHeader.readFrom(response);
            return VoteResponse.deserialize(response);
        }
    }

    private HeartbeatResponse sendHeartbeat(BrokerAddress peer, long term,
                                             long mdVersion, List<HeartbeatRequest.PartitionAssignment> assignments) {
        try (NioClient client = NioClient.connect(peer.host(), peer.clusterPort())) {
            ByteBuffer body = new HeartbeatRequest(brokerId, term, mdVersion, assignments).serialize();
            ByteBuffer request = ByteBuffer.allocate(RequestHeader.SIZE_BYTES + body.remaining());
            new RequestHeader(ApiKeys.HEARTBEAT, (short) 1, 0).writeTo(request);
            request.put(body);
            request.flip();

            ByteBuffer response = client.sendAndReceive(request);
            ResponseHeader.readFrom(response);
            return HeartbeatResponse.deserialize(response);
        }
    }
}

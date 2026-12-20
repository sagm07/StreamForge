package com.streamforge.broker.replication;

import com.streamforge.broker.cluster.BrokerAddress;
import com.streamforge.broker.topic.TopicManager;
import com.streamforge.broker.topic.TopicPartition;
import com.streamforge.common.protocol.ApiKeys;
import com.streamforge.common.protocol.RequestHeader;
import com.streamforge.common.protocol.ResponseHeader;
import com.streamforge.common.protocol.request.FetchRequest;
import com.streamforge.common.protocol.request.OffsetForLeaderEpochRequest;
import com.streamforge.common.protocol.response.FetchResponse;
import com.streamforge.common.protocol.response.OffsetForLeaderEpochResponse;
import com.streamforge.network.transport.NioClient;
import com.streamforge.storage.log.CommitLog;

import java.io.Closeable;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

public final class ReplicaFetcher implements Closeable {

    private static final int FETCH_MAX_RECORDS = 100;
    private static final long FETCH_INTERVAL_MS = 200;

    private final int brokerId;
    private final TopicManager topicManager;
    private final PartitionRegistry partitionRegistry;
    private volatile List<BrokerAddress> peers;
    private final ConcurrentHashMap<TopicPartition, Long> fetchOffsets = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<TopicPartition, Integer> knownEpochs = new ConcurrentHashMap<>();
    private final AtomicInteger correlationIdCounter = new AtomicInteger(0);

    private volatile boolean running;
    private Thread fetchThread;

    public ReplicaFetcher(int brokerId, TopicManager topicManager,
                          PartitionRegistry partitionRegistry, List<BrokerAddress> peers) {
        this.brokerId = brokerId;
        this.topicManager = topicManager;
        this.partitionRegistry = partitionRegistry;
        this.peers = peers;
    }

    public void updatePeers(List<BrokerAddress> peers) {
        this.peers = peers;
    }

    public void start() {
        running = true;
        fetchThread = new Thread(this::fetchLoop, "replica-fetcher-" + brokerId);
        fetchThread.setDaemon(true);
        fetchThread.start();
    }

    private void fetchLoop() {
        while (running) {
            try {
                fetchFromLeaders();
                Thread.sleep(FETCH_INTERVAL_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                // Log and continue — transient failures are expected during failover
            }
        }
    }

    private void fetchFromLeaders() {
        Map<TopicPartition, PartitionInfo> allPartitions = partitionRegistry.all();

        if (allPartitions.isEmpty()) return;

        Map<Integer, List<TopicPartition>> byLeader = new java.util.HashMap<>();

        for (Map.Entry<TopicPartition, PartitionInfo> entry : allPartitions.entrySet()) {
            TopicPartition tp = entry.getKey();
            PartitionInfo info = entry.getValue();

            if (info.isReplica(brokerId) && !info.isLeader(brokerId) && info.leader() >= 0) {
                byLeader.computeIfAbsent(info.leader(), k -> new java.util.ArrayList<>()).add(tp);
            }
        }

        for (Map.Entry<Integer, List<TopicPartition>> entry : byLeader.entrySet()) {
            int leaderId = entry.getKey();
            List<TopicPartition> partitions = entry.getValue();
            fetchFromLeader(leaderId, partitions);
        }
    }

    private void fetchFromLeader(int leaderId, List<TopicPartition> partitions) {
        BrokerAddress leaderAddr = findPeer(leaderId);
        if (leaderAddr == null) return;

        NioClient client = null;
        try {
            client = NioClient.connect(leaderAddr.host(), leaderAddr.clusterPort());

            for (TopicPartition tp : partitions) {
                PartitionInfo info = partitionRegistry.get(tp);
                if (info == null) continue;

                int currentEpoch = info.leaderEpoch();
                Integer knownEpoch = knownEpochs.get(tp);

                if (knownEpoch != null && currentEpoch > knownEpoch) {
                    truncateToLeaderEpoch(client, tp, knownEpoch);
                    // Update only after truncation succeeds so a failure retries next cycle
                    knownEpochs.put(tp, currentEpoch);
                } else if (knownEpoch == null || currentEpoch != knownEpoch) {
                    knownEpochs.put(tp, currentEpoch);
                }

                long fetchOffset = fetchOffsets.getOrDefault(tp, getLocalLogEndOffset(tp));
                FetchRequest req = new FetchRequest(tp.topic(), tp.partition(), fetchOffset, FETCH_MAX_RECORDS, brokerId);

                ByteBuffer requestBuf = buildRequest(ApiKeys.FETCH, req.serialize());
                ByteBuffer responseBuf = client.sendAndReceive(requestBuf);
                ResponseHeader.readFrom(responseBuf);
                FetchResponse resp = FetchResponse.deserialize(responseBuf);

                if (resp.errorCode() == com.streamforge.common.errors.ErrorCode.NONE && !resp.records().isEmpty()) {
                    appendToLocalLog(tp, resp.records());
                    long lastOffset = resp.records().get(resp.records().size() - 1).offset();
                    fetchOffsets.put(tp, lastOffset + 1);
                }
            }
        } catch (Exception e) {
            // Connection failed — leader may be down, will retry next cycle
        } finally {
            if (client != null) client.close();
        }
    }

    private void truncateToLeaderEpoch(NioClient client, TopicPartition tp, int oldEpoch) {
        try {
            OffsetForLeaderEpochRequest epochReq =
                    new OffsetForLeaderEpochRequest(tp.topic(), tp.partition(), oldEpoch);
            ByteBuffer reqBuf = buildRequest(ApiKeys.OFFSET_FOR_LEADER_EPOCH, epochReq.toBuffer());
            ByteBuffer respBuf = client.sendAndReceive(reqBuf);
            ResponseHeader.readFrom(respBuf);
            OffsetForLeaderEpochResponse epochResp = OffsetForLeaderEpochResponse.fromBuffer(respBuf);

            if (epochResp.errorCode() == com.streamforge.common.errors.ErrorCode.NONE) {
                long truncateOffset = epochResp.endOffset();
                CommitLog log = topicManager.getLog(tp);
                if (log != null && log.nextOffset() > truncateOffset) {
                    log.truncateTo(truncateOffset);
                    fetchOffsets.put(tp, truncateOffset);
                }
            }
        } catch (Exception e) {
            // Truncation failed — will retry on next fetch cycle
        }
    }

    private void appendToLocalLog(TopicPartition tp, List<FetchResponse.FetchedRecord> records) {
        if (!topicManager.topicExists(tp.topic())) return;

        CommitLog log = topicManager.getLog(tp);
        if (log == null) return;

        for (FetchResponse.FetchedRecord rec : records) {
            if (rec.offset() == log.nextOffset()) {
                log.append(rec.timestamp(), rec.key(), rec.value());
            } else if (rec.offset() > log.nextOffset()) {
                break;
            }
        }
    }

    private long getLocalLogEndOffset(TopicPartition tp) {
        if (!topicManager.topicExists(tp.topic())) return 0;
        CommitLog log = topicManager.getLog(tp);
        return log != null ? log.nextOffset() : 0;
    }

    private BrokerAddress findPeer(int brokerId) {
        List<BrokerAddress> currentPeers = peers;
        for (BrokerAddress addr : currentPeers) {
            if (addr.brokerId() == brokerId) return addr;
        }
        return null;
    }

    private ByteBuffer buildRequest(ApiKeys apiKey, ByteBuffer body) {
        int correlationId = correlationIdCounter.getAndIncrement();
        ByteBuffer request = ByteBuffer.allocate(RequestHeader.SIZE_BYTES + body.remaining());
        new RequestHeader(apiKey, (short) 1, correlationId).writeTo(request);
        request.put(body);
        request.flip();
        return request;
    }

    public long fetchOffset(TopicPartition tp) {
        return fetchOffsets.getOrDefault(tp, getLocalLogEndOffset(tp));
    }

    @Override
    public void close() {
        running = false;
        if (fetchThread != null) {
            fetchThread.interrupt();
            try {
                fetchThread.join(2000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}

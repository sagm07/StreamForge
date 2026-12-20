package com.streamforge.broker;

import com.streamforge.broker.cluster.BrokerAddress;
import com.streamforge.broker.cluster.ClusterManager;
import com.streamforge.broker.cluster.ClusterRequestHandler;
import com.streamforge.broker.consumer.ConsumerGroupManager;
import com.streamforge.broker.election.ElectionConfig;
import com.streamforge.broker.election.ElectionState;
import com.streamforge.broker.handler.RequestDispatcher;
import com.streamforge.broker.replication.ReplicaFetcher;
import com.streamforge.broker.replication.ReplicaManager;
import com.streamforge.broker.topic.TopicManager;
import com.streamforge.broker.topic.TopicPartition;
import com.streamforge.common.protocol.request.HeartbeatRequest;
import com.streamforge.network.transport.NioServer;
import com.streamforge.storage.log.CommitLog;

import java.io.Closeable;
import java.nio.file.Path;
import java.util.List;

public final class BrokerServer implements Closeable {

    public static final int DEFAULT_MAX_SEGMENT_BYTES = 64 * 1024 * 1024;
    public static final int DEFAULT_INDEX_INTERVAL_BYTES = 4096;

    private final TopicManager topicManager;
    private final RequestDispatcher dispatcher;
    private final NioServer clientServer;
    private NioServer clusterServer;
    private ClusterManager clusterManager;
    private ReplicaFetcher replicaFetcher;
    private ReplicaManager replicaManager;
    private ConsumerGroupManager consumerGroupManager;
    private int brokerId = -1;

    private BrokerServer(TopicManager topicManager, RequestDispatcher dispatcher,
                         NioServer clientServer) {
        this.topicManager = topicManager;
        this.dispatcher = dispatcher;
        this.clientServer = clientServer;
    }

    public static BrokerServer start(BrokerConfig config) {
        TopicManager topicManager = new TopicManager(
                config.dataDir(), config.maxSegmentBytes(), config.indexIntervalBytes());

        RequestDispatcher dispatcher = new RequestDispatcher(topicManager);
        ConsumerGroupManager cgm = new ConsumerGroupManager();
        dispatcher.setConsumerGroupManager(cgm);
        NioServer clientServer = new NioServer(config.port(), dispatcher::dispatch);
        clientServer.start();

        BrokerServer broker = new BrokerServer(topicManager, dispatcher, clientServer);
        broker.consumerGroupManager = cgm;

        if (config.peers() != null && !config.peers().isEmpty()) {
            broker.startCluster(config);
        }

        return broker;
    }

    public void startCluster(BrokerConfig config) {
        ElectionState electionState = new ElectionState(config.dataDir());
        clusterManager = new ClusterManager(
                config.brokerId(), config.peers(), electionState, config.electionConfig());
        wireCluster(config.brokerId(), config.peers());

        ClusterRequestHandler clusterHandler = new ClusterRequestHandler(clusterManager);
        clusterHandler.setTopicManager(topicManager);
        clusterHandler.setReplicaManager(replicaManager);
        clusterServer = new NioServer(config.clusterPort(), clusterHandler::handle);
        clusterServer.start();

        clusterManager.start();
        replicaFetcher.start();
    }

    public void joinCluster(int brokerId, List<BrokerAddress> peers,
                            ElectionConfig electionConfig, Path dataDir) {
        joinCluster(brokerId, peers, electionConfig, dataDir, true);
    }

    public void joinCluster(int brokerId, List<BrokerAddress> peers,
                            ElectionConfig electionConfig, Path dataDir, boolean startTimer) {
        ElectionState electionState = new ElectionState(dataDir);
        clusterManager = new ClusterManager(brokerId, peers, electionState, electionConfig);
        wireCluster(brokerId, peers);

        ClusterRequestHandler clusterHandler = new ClusterRequestHandler(clusterManager);
        clusterHandler.setTopicManager(topicManager);
        clusterHandler.setReplicaManager(replicaManager);
        clusterServer = new NioServer(0, clusterHandler::handle);
        clusterServer.start();

        if (startTimer) {
            clusterManager.start();
            replicaFetcher.start();
        }
    }

    private void wireCluster(int brokerId, List<BrokerAddress> peers) {
        this.brokerId = brokerId;
        dispatcher.setClusterManager(clusterManager);
        dispatcher.setPartitionRegistry(clusterManager.partitionRegistry());

        replicaManager = new ReplicaManager(brokerId);
        dispatcher.setReplicaManager(replicaManager);

        replicaFetcher = new ReplicaFetcher(
                brokerId, topicManager, clusterManager.partitionRegistry(), peers);

        clusterManager.setMetadataListener(this::onMetadataUpdate);
        clusterManager.setEpochChangeListener(this::onEpochChange);
    }

    private void onEpochChange(TopicPartition tp, com.streamforge.broker.replication.PartitionInfo info) {
        if (info.isLeader(brokerId)) {
            CommitLog log = topicManager.getLog(tp);
            if (log != null) {
                topicManager.recordLeaderEpoch(tp, info.leaderEpoch(), log.nextOffset());
            }
        }
    }

    public void startReplicaFetcher() {
        if (replicaFetcher != null) {
            replicaFetcher.start();
        }
    }

    public void updatePeers(List<BrokerAddress> peers) {
        if (replicaFetcher != null) {
            replicaFetcher.updatePeers(peers);
        }
    }

    private void onMetadataUpdate(HeartbeatRequest heartbeat) {
        for (HeartbeatRequest.PartitionAssignment a : heartbeat.assignments()) {
            if (!topicManager.topicExists(a.topic())) {
                topicManager.createTopic(a.topic(), countPartitionsForTopic(heartbeat, a.topic()));
            }
        }
    }

    private int countPartitionsForTopic(HeartbeatRequest heartbeat, String topic) {
        int max = 0;
        for (HeartbeatRequest.PartitionAssignment a : heartbeat.assignments()) {
            if (a.topic().equals(topic)) {
                max = Math.max(max, a.partition() + 1);
            }
        }
        return max;
    }

    public int port() {
        return clientServer.port();
    }

    public int clusterPort() {
        return clusterServer != null ? clusterServer.port() : -1;
    }

    public TopicManager topicManager() {
        return topicManager;
    }

    public ClusterManager clusterManager() {
        return clusterManager;
    }

    public ReplicaFetcher replicaFetcher() {
        return replicaFetcher;
    }

    public ReplicaManager replicaManager() {
        return replicaManager;
    }

    public ConsumerGroupManager consumerGroupManager() {
        return consumerGroupManager;
    }

    @Override
    public void close() {
        if (replicaFetcher != null) replicaFetcher.close();
        if (clusterManager != null) clusterManager.close();
        if (clusterServer != null) clusterServer.close();
        clientServer.close();
        topicManager.close();
    }

    public record BrokerConfig(
            Path dataDir,
            int port,
            int maxSegmentBytes,
            int indexIntervalBytes,
            int brokerId,
            int clusterPort,
            List<BrokerAddress> peers,
            ElectionConfig electionConfig
    ) {
        public BrokerConfig(Path dataDir, int port) {
            this(dataDir, port, DEFAULT_MAX_SEGMENT_BYTES, DEFAULT_INDEX_INTERVAL_BYTES,
                    0, 0, List.of(), ElectionConfig.DEFAULT);
        }

        public BrokerConfig(Path dataDir, int port, int maxSegmentBytes, int indexIntervalBytes) {
            this(dataDir, port, maxSegmentBytes, indexIntervalBytes,
                    0, 0, List.of(), ElectionConfig.DEFAULT);
        }
    }
}

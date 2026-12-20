package com.streamforge.broker;

import com.streamforge.broker.cluster.BrokerAddress;
import com.streamforge.broker.election.ElectionConfig;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

public final class Main {

    public static void main(String[] args) {
        int brokerId = intEnv("BROKER_ID", 0);
        int clientPort = intEnv("CLIENT_PORT", 9090);
        int clusterPort = intEnv("CLUSTER_PORT", 9190);
        String dataDir = env("DATA_DIR", "/data/streamforge");
        String peersStr = env("PEERS", "");

        List<BrokerAddress> peers = parsePeers(peersStr);

        int heartbeatMs = intEnv("HEARTBEAT_INTERVAL_MS", 500);
        int electionMinMs = intEnv("ELECTION_TIMEOUT_MIN_MS", 1500);
        int electionMaxMs = intEnv("ELECTION_TIMEOUT_MAX_MS", 3000);
        ElectionConfig electionConfig = new ElectionConfig(heartbeatMs, electionMinMs, electionMaxMs);

        BrokerServer.BrokerConfig config = new BrokerServer.BrokerConfig(
                Path.of(dataDir), clientPort,
                BrokerServer.DEFAULT_MAX_SEGMENT_BYTES, BrokerServer.DEFAULT_INDEX_INTERVAL_BYTES,
                brokerId, clusterPort, peers, electionConfig
        );

        BrokerServer server = BrokerServer.start(config);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutting down broker " + brokerId);
            server.close();
        }));

        System.out.println("StreamForge broker " + brokerId + " started on port " + clientPort
                + " (cluster port " + clusterPort + ")");

        try {
            Thread.currentThread().join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    static List<BrokerAddress> parsePeers(String peersStr) {
        if (peersStr == null || peersStr.isBlank()) return List.of();
        List<BrokerAddress> peers = new ArrayList<>();
        for (String entry : peersStr.split(",")) {
            String[] parts = entry.trim().split(":");
            if (parts.length == 3) {
                int id = Integer.parseInt(parts[0]);
                String host = parts[1];
                int port = Integer.parseInt(parts[2]);
                peers.add(new BrokerAddress(id, host, port));
            }
        }
        return peers;
    }

    private static String env(String key, String defaultValue) {
        String val = System.getenv(key);
        return val != null ? val : defaultValue;
    }

    private static int intEnv(String key, int defaultValue) {
        String val = System.getenv(key);
        return val != null ? Integer.parseInt(val) : defaultValue;
    }
}

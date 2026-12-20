package com.streamforge.broker.cluster;

public record BrokerAddress(int brokerId, String host, int clusterPort) {

    @Override
    public String toString() {
        return "broker-" + brokerId + "@" + host + ":" + clusterPort;
    }
}

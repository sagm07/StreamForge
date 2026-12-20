# Docker Deployment (Planned — M7)

## Overview

Deploy three StreamForge brokers in Docker containers with a Docker Compose configuration for local development and demonstration.

## Planned Architecture

```
┌─────────────────────────────────────────────────────┐
│ Docker Network: streamforge-net                      │
│                                                      │
│  ┌──────────┐   ┌──────────┐   ┌──────────┐        │
│  │ broker-0  │   │ broker-1  │   │ broker-2  │        │
│  │ :9090     │   │ :9091     │   │ :9092     │        │
│  │ :9190     │   │ :9191     │   │ :9192     │        │
│  └──────────┘   └──────────┘   └──────────┘        │
│       │               │               │              │
│  data-0/          data-1/          data-2/           │
│  (volume)         (volume)         (volume)          │
└─────────────────────────────────────────────────────┘
```

- Ports 9090–9092: Client ports (mapped to host).
- Ports 9190–9192: Cluster ports (internal network only).
- Named volumes for persistent data directories.

## Implementation Plan

### 1. Main Class

Create `com.streamforge.broker.Main` as the entry point:
- Parse command-line arguments or environment variables for broker configuration.
- Required config: broker ID, client port, cluster port, data directory, peer list.
- Start `BrokerServer` with the parsed config.
- Register shutdown hook for graceful close.

### 2. Dockerfile

```dockerfile
FROM eclipse-temurin:21-jre-alpine
COPY broker/build/libs/broker-*.jar /app/streamforge.jar
COPY common/build/libs/common-*.jar /app/lib/
COPY storage/build/libs/storage-*.jar /app/lib/
COPY network/build/libs/network-*.jar /app/lib/
ENTRYPOINT ["java", "-cp", "/app/*:/app/lib/*", "com.streamforge.broker.Main"]
```

Alternative: use Gradle `application` plugin to produce a fat JAR or distribution.

### 3. Docker Compose

```yaml
services:
  broker-0:
    build: .
    environment:
      BROKER_ID: 0
      CLIENT_PORT: 9090
      CLUSTER_PORT: 9190
      PEERS: "0:broker-0:9190,1:broker-1:9191,2:broker-2:9192"
    ports:
      - "9090:9090"
    volumes:
      - data-0:/data
    networks:
      - streamforge-net

  broker-1:
    # ... similar with BROKER_ID=1

  broker-2:
    # ... similar with BROKER_ID=2

volumes:
  data-0:
  data-1:
  data-2:

networks:
  streamforge-net:
    driver: bridge
```

### 4. Health Check

Add a simple health endpoint or use TCP check on the client port:
```yaml
healthcheck:
  test: ["CMD", "java", "-cp", "/app/*:/app/lib/*", "com.streamforge.client.HealthCheck", "localhost", "9090"]
  interval: 5s
  timeout: 3s
  retries: 3
```

## Prerequisites

- `Main` class with CLI argument parsing (not yet implemented).
- Fat JAR or classpath-based packaging (not yet configured in Gradle).
- Gradle `jar` tasks for each module producing standalone artifacts.

## Acceptance Criteria

1. `docker compose up` starts 3 brokers that elect a controller within 2 seconds.
2. A client can connect to any broker's client port and produce/fetch records.
3. Killing one broker container triggers failover; the remaining cluster continues serving.
4. `docker compose down && docker compose up` recovers from persistent volumes.

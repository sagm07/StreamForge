# Network Protocol Specification

## Transport Layer

All communication uses TCP with length-prefixed framing.

### Frame Format

```
┌──────────────────┬────────────────────────┐
│ Length (4 bytes)  │ Payload (variable)     │
└──────────────────┴────────────────────────┘
```

- **Length**: Signed 32-bit integer. Must be > 0 and ≤ 1,048,576 (1 MiB).
- **Payload**: Raw bytes containing a request or response.

Implementation: `FrameCodec.encode()` / `FrameCodec.tryDecode()`.

### Request Header

```
┌──────────────┬──────────────┬────────────────────┐
│ ApiKey (2B)  │ Version (2B) │ CorrelationId (4B) │
└──────────────┴──────────────┴────────────────────┘
```

Total: 8 bytes. The correlation ID is echoed in the response for request-response matching.

### Response Header

```
┌────────────────────┐
│ CorrelationId (4B) │
└────────────────────┘
```

Total: 4 bytes.

## API Keys

| ID | Name | Port | Direction | Status |
|----|------|------|-----------|--------|
| 0 | PRODUCE | Client | Client → Broker | **Implemented** |
| 1 | FETCH | Both | Client → Broker / Follower → Leader | **Implemented** |
| 2 | METADATA | Client | Client → Broker | **Implemented** |
| 3 | CREATE_TOPIC | Client | Client → Controller | **Implemented** |
| 4 | HEARTBEAT | Cluster | Controller → Follower | **Implemented** |
| 5 | VOTE_REQUEST | Cluster | Candidate → Peer | **Implemented** |
| 6 | VOTE_RESPONSE | Cluster | Peer → Candidate | **Implemented** |
| 7 | CONTROLLER_ANNOUNCE | Cluster | Reserved | Not used |
| 8 | OFFSET_COMMIT | Client | Client → Broker | **Planned (M6)** |
| 9 | OFFSET_FETCH | Client | Client → Broker | **Planned (M6)** |
| 10 | JOIN_GROUP | Client | Client → Broker | **Planned (M6)** |
| 11 | SYNC_GROUP | Client | Client → Broker | **Planned (M6)** |
| 12 | LEAVE_GROUP | Client | Client → Broker | **Planned (M6)** |
| 13 | OFFSET_FOR_LEADER_EPOCH | Cluster | Follower → Leader | **Implemented** |

## Request/Response Formats

### PRODUCE (ApiKey 0)

**Request:**
```
topicName: string (2B length + UTF-8)
partition: int32
recordCount: int32
records[]:
  timestamp: int64
  keyLength: int32 (-1 = null)
  key: bytes
  valueLength: int32 (-1 = null)
  value: bytes
```

**Response:**
```
errorCode: int16
baseOffset: int64
```

Requires controller availability. Returns NOT_LEADER if this broker is not the partition leader.

### FETCH (ApiKey 1)

**Request:**
```
topicName: string
partition: int32
fetchOffset: int64
maxRecords: int32
replicaId: int32 (-1 for client fetches)
```

**Response:**
```
errorCode: int16
recordCount: int32
records[]:
  offset: int64
  timestamp: int64
  keyLength: int32
  key: bytes
  valueLength: int32
  value: bytes
```

Client fetches are bounded by the high watermark. Replica fetches (replicaId ≥ 0) read up to LEO and update replica tracking on the leader.

On the cluster port, a FETCH to a non-leader returns NOT_LEADER.

### METADATA (ApiKey 2)

**Request:**
```
topicName: string (empty = all topics)
```

**Response:**
```
errorCode: int16
topicCount: int32
topics[]:
  topicName: string
  partitionCount: int32
  partitions[]:
    partitionId: int32
    leader: int32
    replicaCount: int32
    replicas[]: int32
    isrCount: int32
    isr[]: int32
    leaderEpoch: int32
```

### CREATE_TOPIC (ApiKey 3)

**Request:**
```
topicName: string
partitionCount: int32
```

**Response:**
```
errorCode: int16
```

Requires controller. Assigns partitions with round-robin leader distribution and replication factor capped at cluster size.

### HEARTBEAT (ApiKey 4)

**Request:**
```
controllerId: int32
term: int64
metadataVersion: int64
assignmentCount: int32
assignments[]:
  topic: string
  partition: int32
  leader: int32
  replicaCount: int32
  replicas[]: int32
  isrCount: int32
  isr[]: int32
  leaderEpoch: int32
```

**Response:**
```
term: int64
success: boolean
```

### VOTE_REQUEST (ApiKey 5)

**Request:**
```
candidateId: int32
term: int64
```

**Response:**
```
term: int64
voteGranted: boolean
```

### OFFSET_FOR_LEADER_EPOCH (ApiKey 13)

**Request:**
```
topicName: string
partition: int32
leaderEpoch: int32
```

**Response:**
```
errorCode: int16
endOffset: int64
```

Returns the start offset of the next epoch after the requested epoch. Used by followers to determine the truncation point after a leader change.

## Error Codes

| Code | Name | Meaning |
|------|------|---------|
| 0 | NONE | Success |
| -1 | UNKNOWN | Unexpected server error |
| 1 | UNKNOWN_TOPIC | Topic does not exist |
| 2 | INVALID_PARTITION | Partition does not exist |
| 3 | NO_LEADER | No leader for partition |
| 4 | NOT_LEADER | Broker is not the leader |
| 5 | ELECTION_IN_PROGRESS | Controller election in progress |
| 6 | FENCED_LEADER | Leader epoch is stale |
| 7 | NOT_ENOUGH_REPLICAS | Not enough in-sync replicas |
| 8 | NO_CONTROLLER | No controller available |
| 9 | INVALID_REQUEST | Malformed request |
| 10 | UNKNOWN_GROUP | Consumer group does not exist |
| 11 | GROUP_REBALANCING | Consumer group is rebalancing |
| 12 | OFFSET_OUT_OF_RANGE | Requested offset out of range |
| 13 | CORRUPT_MESSAGE | Message failed integrity check |
| 14 | TOPIC_ALREADY_EXISTS | Topic already exists |

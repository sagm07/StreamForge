package com.streamforge.common.protocol;

public enum ApiKeys {

    PRODUCE(0),
    FETCH(1),
    METADATA(2),
    CREATE_TOPIC(3),
    HEARTBEAT(4),
    VOTE_REQUEST(5),
    VOTE_RESPONSE(6),
    CONTROLLER_ANNOUNCE(7),
    OFFSET_COMMIT(8),
    OFFSET_FETCH(9),
    JOIN_GROUP(10),
    SYNC_GROUP(11),
    LEAVE_GROUP(12),
    OFFSET_FOR_LEADER_EPOCH(13);

    private final short id;

    ApiKeys(int id) {
        this.id = (short) id;
    }

    public short id() {
        return id;
    }

    private static final ApiKeys[] BY_ID;

    static {
        int max = 0;
        for (ApiKeys key : values()) {
            max = Math.max(max, key.id);
        }
        BY_ID = new ApiKeys[max + 1];
        for (ApiKeys key : values()) {
            BY_ID[key.id] = key;
        }
    }

    public static ApiKeys forId(short id) {
        if (id < 0 || id >= BY_ID.length || BY_ID[id] == null) {
            throw new IllegalArgumentException("Unknown API key: " + id);
        }
        return BY_ID[id];
    }
}

package com.streamforge.common.errors;

public enum ErrorCode {

    NONE(0, "No error"),
    UNKNOWN(-1, "Unexpected server error"),
    UNKNOWN_TOPIC(1, "Topic does not exist"),
    INVALID_PARTITION(2, "Partition does not exist"),
    NO_LEADER(3, "No leader for partition"),
    NOT_LEADER(4, "Broker is not the leader for partition"),
    ELECTION_IN_PROGRESS(5, "Controller election in progress"),
    FENCED_LEADER(6, "Leader epoch is stale"),
    NOT_ENOUGH_REPLICAS(7, "Not enough in-sync replicas"),
    NO_CONTROLLER(8, "No controller available"),
    INVALID_REQUEST(9, "Malformed request"),
    UNKNOWN_GROUP(10, "Consumer group does not exist"),
    GROUP_REBALANCING(11, "Consumer group is rebalancing"),
    OFFSET_OUT_OF_RANGE(12, "Requested offset out of range"),
    CORRUPT_MESSAGE(13, "Message failed integrity check"),
    TOPIC_ALREADY_EXISTS(14, "Topic already exists");

    private final short code;
    private final String message;

    ErrorCode(int code, String message) {
        this.code = (short) code;
        this.message = message;
    }

    public short code() {
        return code;
    }

    public String message() {
        return message;
    }

    private static final ErrorCode[] BY_CODE;
    private static final int OFFSET = 1;

    static {
        BY_CODE = new ErrorCode[values().length + OFFSET];
        for (ErrorCode ec : values()) {
            BY_CODE[ec.code + OFFSET] = ec;
        }
    }

    public static ErrorCode forCode(short code) {
        int idx = code + OFFSET;
        if (idx < 0 || idx >= BY_CODE.length || BY_CODE[idx] == null) {
            return UNKNOWN;
        }
        return BY_CODE[idx];
    }
}

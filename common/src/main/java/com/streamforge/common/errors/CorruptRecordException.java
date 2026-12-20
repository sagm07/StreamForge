package com.streamforge.common.errors;

public class CorruptRecordException extends RuntimeException {

    public enum Type {
        TRUNCATED_HEADER,
        TRUNCATED_PAYLOAD,
        INVALID_SIZE,
        CRC_MISMATCH,
        INVALID_FIELD
    }

    private final Type type;

    public CorruptRecordException(Type type, String message) {
        super(message);
        this.type = type;
    }

    public Type type() {
        return type;
    }

    public boolean isTruncation() {
        return type == Type.TRUNCATED_HEADER || type == Type.TRUNCATED_PAYLOAD;
    }
}

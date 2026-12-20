package com.streamforge.common.record;

import java.util.Arrays;

/**
 * Immutable message record. Offset is assigned by the log at append time.
 */
public final class Record {

    private final long offset;
    private final long timestamp;
    private final byte[] key;
    private final byte[] value;

    public Record(long offset, long timestamp, byte[] key, byte[] value) {
        if (offset < 0) {
            throw new IllegalArgumentException("offset must be >= 0, got " + offset);
        }
        if (timestamp < 0) {
            throw new IllegalArgumentException("timestamp must be >= 0, got " + timestamp);
        }
        this.offset = offset;
        this.timestamp = timestamp;
        this.key = key == null ? null : key.clone();
        this.value = value == null ? null : value.clone();
    }

    public long offset() {
        return offset;
    }

    public long timestamp() {
        return timestamp;
    }

    public byte[] key() {
        return key == null ? null : key.clone();
    }

    public byte[] value() {
        return value == null ? null : value.clone();
    }

    public int keySize() {
        return key == null ? -1 : key.length;
    }

    public int valueSize() {
        return value == null ? -1 : value.length;
    }

    public boolean hasKey() {
        return key != null;
    }

    public boolean hasValue() {
        return value != null;
    }

    byte[] rawKey() {
        return key;
    }

    byte[] rawValue() {
        return value;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof Record r)) return false;
        return offset == r.offset
                && timestamp == r.timestamp
                && Arrays.equals(key, r.key)
                && Arrays.equals(value, r.value);
    }

    @Override
    public int hashCode() {
        int h = Long.hashCode(offset);
        h = 31 * h + Long.hashCode(timestamp);
        h = 31 * h + Arrays.hashCode(key);
        h = 31 * h + Arrays.hashCode(value);
        return h;
    }

    @Override
    public String toString() {
        return "Record{offset=" + offset
                + ", timestamp=" + timestamp
                + ", keySize=" + keySize()
                + ", valueSize=" + valueSize() + "}";
    }
}

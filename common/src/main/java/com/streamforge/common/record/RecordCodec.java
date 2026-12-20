package com.streamforge.common.record;

import com.streamforge.common.errors.CorruptRecordException;
import com.streamforge.common.errors.CorruptRecordException.Type;

import java.nio.ByteBuffer;
import java.util.zip.CRC32;

public final class RecordCodec {

    public static final int OFFSET_BYTES = 8;
    public static final int SIZE_BYTES = 4;
    public static final int HEADER_BYTES = OFFSET_BYTES + SIZE_BYTES;

    public static final int CRC_BYTES = 4;
    public static final int TIMESTAMP_BYTES = 8;
    public static final int LENGTH_FIELD_BYTES = 4;

    public static final int MIN_PAYLOAD_BYTES =
            CRC_BYTES + TIMESTAMP_BYTES + LENGTH_FIELD_BYTES + LENGTH_FIELD_BYTES;

    public static final int MIN_RECORD_BYTES = HEADER_BYTES + MIN_PAYLOAD_BYTES;

    public static final int MAX_RECORD_BYTES = 1024 * 1024;

    private RecordCodec() {
    }

    public static int sizeOf(Record record) {
        int keyLen = record.hasKey() ? record.rawKey().length : 0;
        int valueLen = record.hasValue() ? record.rawValue().length : 0;
        return HEADER_BYTES + CRC_BYTES + TIMESTAMP_BYTES
                + LENGTH_FIELD_BYTES + keyLen
                + LENGTH_FIELD_BYTES + valueLen;
    }

    public static void write(Record record, ByteBuffer buf) {
        int payloadSize = sizeOf(record) - HEADER_BYTES;

        buf.putLong(record.offset());
        buf.putInt(payloadSize);

        int crcPos = buf.position();
        buf.putInt(0);

        int crcDataStart = buf.position();
        buf.putLong(record.timestamp());
        writeField(buf, record.rawKey());
        writeField(buf, record.rawValue());
        int crcDataEnd = buf.position();

        int crc = crc32(buf, crcDataStart, crcDataEnd - crcDataStart);
        buf.putInt(crcPos, crc);
    }

    public static Record read(ByteBuffer buf) {
        if (buf.remaining() < HEADER_BYTES) {
            throw new CorruptRecordException(Type.TRUNCATED_HEADER,
                    "Need " + HEADER_BYTES + " header bytes, only " + buf.remaining() + " available");
        }

        int recordStart = buf.position();
        long offset = buf.getLong();
        int payloadSize = buf.getInt();

        if (payloadSize < MIN_PAYLOAD_BYTES || payloadSize > MAX_RECORD_BYTES - HEADER_BYTES) {
            buf.position(recordStart);
            throw new CorruptRecordException(Type.INVALID_SIZE,
                    "Invalid payload size " + payloadSize + " at offset " + offset);
        }

        if (buf.remaining() < payloadSize) {
            buf.position(recordStart);
            throw new CorruptRecordException(Type.TRUNCATED_PAYLOAD,
                    "Payload declares " + payloadSize + " bytes at offset " + offset
                            + ", only " + buf.remaining() + " available");
        }

        int storedCrc = buf.getInt();

        int crcDataStart = buf.position();
        int crcDataLen = payloadSize - CRC_BYTES;
        int computedCrc = crc32(buf, crcDataStart, crcDataLen);

        if (storedCrc != computedCrc) {
            buf.position(recordStart);
            throw new CorruptRecordException(Type.CRC_MISMATCH,
                    "CRC mismatch at offset " + offset
                            + ": stored=0x" + Integer.toHexString(storedCrc)
                            + ", computed=0x" + Integer.toHexString(computedCrc));
        }

        long timestamp = buf.getLong();
        byte[] key = readField(buf, offset);
        byte[] value = readField(buf, offset);

        return new Record(offset, timestamp, key, value);
    }

    private static void writeField(ByteBuffer buf, byte[] data) {
        if (data == null) {
            buf.putInt(-1);
        } else {
            buf.putInt(data.length);
            buf.put(data);
        }
    }

    private static byte[] readField(ByteBuffer buf, long recordOffset) {
        int len = buf.getInt();
        if (len == -1) {
            return null;
        }
        if (len < 0) {
            throw new CorruptRecordException(Type.INVALID_FIELD,
                    "Negative field length " + len + " at record offset " + recordOffset);
        }
        if (len > buf.remaining()) {
            throw new CorruptRecordException(Type.INVALID_FIELD,
                    "Field length " + len + " exceeds remaining " + buf.remaining()
                            + " bytes at record offset " + recordOffset);
        }
        byte[] data = new byte[len];
        buf.get(data);
        return data;
    }

    static int crc32(ByteBuffer buf, int start, int length) {
        CRC32 crc = new CRC32();
        ByteBuffer slice = buf.duplicate();
        slice.position(start).limit(start + length);
        crc.update(slice);
        return (int) crc.getValue();
    }
}

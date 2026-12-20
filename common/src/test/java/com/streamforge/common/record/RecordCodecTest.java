package com.streamforge.common.record;

import com.streamforge.common.errors.CorruptRecordException;
import com.streamforge.common.errors.CorruptRecordException.Type;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static org.assertj.core.api.Assertions.*;

class RecordCodecTest {

    // --- Round-trip tests ---

    @Test
    void roundTripWithKeyAndValue() {
        Record original = new Record(42, 1_700_000_000L, "key".getBytes(), "value".getBytes());
        Record decoded = writeAndRead(original);
        assertThat(decoded).isEqualTo(original);
    }

    @Test
    void roundTripWithNullKey() {
        Record original = new Record(0, 500L, null, "data".getBytes());
        Record decoded = writeAndRead(original);
        assertThat(decoded).isEqualTo(original);
    }

    @Test
    void roundTripWithNullValue() {
        Record original = new Record(10, 999L, "k".getBytes(), null);
        Record decoded = writeAndRead(original);
        assertThat(decoded).isEqualTo(original);
    }

    @Test
    void roundTripWithBothNull() {
        Record original = new Record(0, 0, null, null);
        Record decoded = writeAndRead(original);
        assertThat(decoded).isEqualTo(original);
    }

    @Test
    void roundTripWithEmptyKeyAndValue() {
        Record original = new Record(7, 100L, new byte[0], new byte[0]);
        Record decoded = writeAndRead(original);
        assertThat(decoded).isEqualTo(original);
    }

    @Test
    void roundTripWithLargePayload() {
        byte[] key = new byte[1024];
        byte[] value = new byte[64 * 1024];
        for (int i = 0; i < key.length; i++) key[i] = (byte) (i & 0xFF);
        for (int i = 0; i < value.length; i++) value[i] = (byte) ((i * 7) & 0xFF);
        Record original = new Record(999, 123456789L, key, value);
        Record decoded = writeAndRead(original);
        assertThat(decoded).isEqualTo(original);
    }

    // --- Size calculation ---

    @Test
    void sizeOfMinimalRecord() {
        Record r = new Record(0, 0, null, null);
        assertThat(RecordCodec.sizeOf(r)).isEqualTo(RecordCodec.MIN_RECORD_BYTES);
    }

    @Test
    void sizeOfIncludesKeyAndValueLength() {
        Record r = new Record(0, 0, new byte[10], new byte[20]);
        int expected = RecordCodec.MIN_RECORD_BYTES + 10 + 20;
        assertThat(RecordCodec.sizeOf(r)).isEqualTo(expected);
    }

    @Test
    void writeConsumesSizeOfBytes() {
        Record r = new Record(0, 0, "hello".getBytes(), "world".getBytes());
        int expectedSize = RecordCodec.sizeOf(r);
        ByteBuffer buf = ByteBuffer.allocate(expectedSize + 100);
        RecordCodec.write(r, buf);
        assertThat(buf.position()).isEqualTo(expectedSize);
    }

    // --- Multiple records in sequence ---

    @Test
    void multipleRecordsInSameBuffer() {
        Record r1 = new Record(0, 100L, "a".getBytes(), "1".getBytes());
        Record r2 = new Record(1, 200L, null, "2".getBytes());
        Record r3 = new Record(2, 300L, "c".getBytes(), null);

        int totalSize = RecordCodec.sizeOf(r1) + RecordCodec.sizeOf(r2) + RecordCodec.sizeOf(r3);
        ByteBuffer buf = ByteBuffer.allocate(totalSize);
        RecordCodec.write(r1, buf);
        RecordCodec.write(r2, buf);
        RecordCodec.write(r3, buf);

        buf.flip();
        assertThat(RecordCodec.read(buf)).isEqualTo(r1);
        assertThat(RecordCodec.read(buf)).isEqualTo(r2);
        assertThat(RecordCodec.read(buf)).isEqualTo(r3);
        assertThat(buf.remaining()).isEqualTo(0);
    }

    // --- CRC validation ---

    @Test
    void detectsSingleBitFlipInValue() {
        Record r = new Record(0, 100L, "key".getBytes(), "value".getBytes());
        ByteBuffer buf = ByteBuffer.allocate(RecordCodec.sizeOf(r));
        RecordCodec.write(r, buf);

        // Flip one bit in the last byte (part of value)
        int lastByte = buf.position() - 1;
        buf.put(lastByte, (byte) (buf.get(lastByte) ^ 0x01));

        buf.flip();
        assertThatThrownBy(() -> RecordCodec.read(buf))
                .isInstanceOf(CorruptRecordException.class)
                .satisfies(e -> assertThat(((CorruptRecordException) e).type()).isEqualTo(Type.CRC_MISMATCH));
    }

    @Test
    void detectsBitFlipInTimestamp() {
        Record r = new Record(5, 999_999L, null, "data".getBytes());
        ByteBuffer buf = ByteBuffer.allocate(RecordCodec.sizeOf(r));
        RecordCodec.write(r, buf);

        // Flip a bit in the timestamp (bytes 16-23: after offset(8) + size(4) + crc(4))
        int timestampPos = RecordCodec.HEADER_BYTES + RecordCodec.CRC_BYTES;
        buf.put(timestampPos, (byte) (buf.get(timestampPos) ^ 0x80));

        buf.flip();
        assertThatThrownBy(() -> RecordCodec.read(buf))
                .isInstanceOf(CorruptRecordException.class)
                .satisfies(e -> assertThat(((CorruptRecordException) e).type()).isEqualTo(Type.CRC_MISMATCH));
    }

    @Test
    void crcDoesNotCoverOffsetField() {
        Record r = new Record(10, 100L, "k".getBytes(), "v".getBytes());
        ByteBuffer buf = ByteBuffer.allocate(RecordCodec.sizeOf(r));
        RecordCodec.write(r, buf);

        // Change the offset field (first 8 bytes)
        buf.putLong(0, 99);

        buf.flip();
        Record decoded = RecordCodec.read(buf);
        assertThat(decoded.offset()).isEqualTo(99);
        assertThat(decoded.timestamp()).isEqualTo(r.timestamp());
        assertThat(decoded.key()).isEqualTo(r.key());
        assertThat(decoded.value()).isEqualTo(r.value());
    }

    // --- Truncation detection ---

    @Test
    void detectsTruncatedHeader() {
        ByteBuffer buf = ByteBuffer.allocate(8);
        buf.putLong(0);
        buf.flip();

        assertThatThrownBy(() -> RecordCodec.read(buf))
                .isInstanceOf(CorruptRecordException.class)
                .satisfies(e -> {
                    CorruptRecordException ex = (CorruptRecordException) e;
                    assertThat(ex.type()).isEqualTo(Type.TRUNCATED_HEADER);
                    assertThat(ex.isTruncation()).isTrue();
                });
    }

    @Test
    void detectsTruncatedPayload() {
        Record r = new Record(0, 100L, "key".getBytes(), "value".getBytes());
        ByteBuffer full = ByteBuffer.allocate(RecordCodec.sizeOf(r));
        RecordCodec.write(r, full);

        // Truncate: give only header + half the payload
        int truncatedSize = RecordCodec.HEADER_BYTES + 5;
        ByteBuffer truncated = ByteBuffer.allocate(truncatedSize);
        full.flip();
        for (int i = 0; i < truncatedSize; i++) {
            truncated.put(full.get());
        }
        truncated.flip();

        assertThatThrownBy(() -> RecordCodec.read(truncated))
                .isInstanceOf(CorruptRecordException.class)
                .satisfies(e -> {
                    CorruptRecordException ex = (CorruptRecordException) e;
                    assertThat(ex.type()).isEqualTo(Type.TRUNCATED_PAYLOAD);
                    assertThat(ex.isTruncation()).isTrue();
                });
    }

    @Test
    void bufferPositionResetOnTruncation() {
        ByteBuffer buf = ByteBuffer.allocate(4);
        buf.putInt(0);
        buf.flip();
        int posBefore = buf.position();

        assertThatThrownBy(() -> RecordCodec.read(buf)).isInstanceOf(CorruptRecordException.class);
        assertThat(buf.position()).isEqualTo(posBefore);
    }

    @Test
    void bufferPositionResetOnCrcFailure() {
        Record r = new Record(0, 100L, null, "data".getBytes());
        ByteBuffer buf = ByteBuffer.allocate(RecordCodec.sizeOf(r));
        RecordCodec.write(r, buf);
        buf.put(buf.position() - 1, (byte) 0xFF);
        buf.flip();

        int posBefore = buf.position();
        assertThatThrownBy(() -> RecordCodec.read(buf)).isInstanceOf(CorruptRecordException.class);
        assertThat(buf.position()).isEqualTo(posBefore);
    }

    // --- Invalid size field ---

    @Test
    void detectsPayloadSizeBelowMinimum() {
        ByteBuffer buf = ByteBuffer.allocate(RecordCodec.HEADER_BYTES + 100);
        buf.putLong(0);         // offset
        buf.putInt(5);          // payload size below minimum of 20
        buf.position(0);
        buf.limit(buf.capacity());

        buf.flip();
        // Need to re-position after flip... let me redo
        buf.clear();
        buf.putLong(0);
        buf.putInt(5);
        // fill rest with zeros
        for (int i = 0; i < 100; i++) buf.put((byte) 0);
        buf.flip();

        assertThatThrownBy(() -> RecordCodec.read(buf))
                .isInstanceOf(CorruptRecordException.class)
                .satisfies(e -> assertThat(((CorruptRecordException) e).type()).isEqualTo(Type.INVALID_SIZE));
    }

    @Test
    void detectsNegativePayloadSize() {
        ByteBuffer buf = ByteBuffer.allocate(RecordCodec.HEADER_BYTES + 20);
        buf.putLong(0);
        buf.putInt(-1);
        while (buf.hasRemaining()) buf.put((byte) 0);
        buf.flip();

        assertThatThrownBy(() -> RecordCodec.read(buf))
                .isInstanceOf(CorruptRecordException.class)
                .satisfies(e -> assertThat(((CorruptRecordException) e).type()).isEqualTo(Type.INVALID_SIZE));
    }

    // --- Empty buffer ---

    @Test
    void emptyBufferThrowsTruncatedHeader() {
        ByteBuffer buf = ByteBuffer.allocate(0);
        assertThatThrownBy(() -> RecordCodec.read(buf))
                .isInstanceOf(CorruptRecordException.class)
                .satisfies(e -> assertThat(((CorruptRecordException) e).type()).isEqualTo(Type.TRUNCATED_HEADER));
    }

    // --- Helpers ---

    private static Record writeAndRead(Record record) {
        ByteBuffer buf = ByteBuffer.allocate(RecordCodec.sizeOf(record));
        RecordCodec.write(record, buf);
        buf.flip();
        return RecordCodec.read(buf);
    }
}

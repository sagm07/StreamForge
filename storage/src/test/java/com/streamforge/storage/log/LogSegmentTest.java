package com.streamforge.storage.log;

import com.streamforge.common.record.Record;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.*;

class LogSegmentTest {

    @TempDir
    Path tempDir;

    private LogSegment segment;

    @BeforeEach
    void setUp() {
        segment = new LogSegment(tempDir, 0, 64 * 1024, 4096);
    }

    @AfterEach
    void tearDown() {
        if (segment != null) segment.close();
    }

    @Test
    void appendAssignsMonotonicallyIncreasingOffsets() {
        long o1 = segment.append(100L, "k1".getBytes(), "v1".getBytes());
        long o2 = segment.append(200L, "k2".getBytes(), "v2".getBytes());
        long o3 = segment.append(300L, null, "v3".getBytes());

        assertThat(o1).isEqualTo(0);
        assertThat(o2).isEqualTo(1);
        assertThat(o3).isEqualTo(2);
        assertThat(segment.nextOffset()).isEqualTo(3);
    }

    @Test
    void readReturnsAppendedRecord() {
        segment.append(100L, "key".getBytes(), "value".getBytes());

        Record r = segment.read(0);
        assertThat(r.offset()).isEqualTo(0);
        assertThat(r.timestamp()).isEqualTo(100L);
        assertThat(r.key()).isEqualTo("key".getBytes());
        assertThat(r.value()).isEqualTo("value".getBytes());
    }

    @Test
    void readMultipleRecords() {
        segment.append(100L, "k0".getBytes(), "v0".getBytes());
        segment.append(200L, "k1".getBytes(), "v1".getBytes());
        segment.append(300L, "k2".getBytes(), "v2".getBytes());

        Record r0 = segment.read(0);
        Record r1 = segment.read(1);
        Record r2 = segment.read(2);

        assertThat(r0.timestamp()).isEqualTo(100L);
        assertThat(r1.timestamp()).isEqualTo(200L);
        assertThat(r2.timestamp()).isEqualTo(300L);
        assertThat(r0.key()).isEqualTo("k0".getBytes());
        assertThat(r1.key()).isEqualTo("k1".getBytes());
        assertThat(r2.key()).isEqualTo("k2".getBytes());
    }

    @Test
    void readWithNullKeyAndValue() {
        segment.append(100L, null, null);
        Record r = segment.read(0);
        assertThat(r.key()).isNull();
        assertThat(r.value()).isNull();
    }

    @Test
    void sizeGrowsWithAppends() {
        assertThat(segment.sizeBytes()).isEqualTo(0);
        segment.append(100L, "k".getBytes(), "v".getBytes());
        assertThat(segment.sizeBytes()).isGreaterThan(0);
    }

    @Test
    void isFullWhenSizeExceedsMax() {
        segment.close();
        segment = new LogSegment(tempDir, 0, 100, 50);

        assertThat(segment.isFull()).isFalse();
        while (!segment.isFull()) {
            segment.append(System.currentTimeMillis(), null, "data".getBytes());
        }
        assertThat(segment.isFull()).isTrue();
    }

    @Test
    void baseOffsetFromConstruction() {
        segment.close();
        segment = new LogSegment(tempDir.resolve("sub"), 500, 64 * 1024, 4096);
        assertThat(segment.baseOffset()).isEqualTo(500);

        long offset = segment.append(100L, null, "v".getBytes());
        assertThat(offset).isEqualTo(500);
        assertThat(segment.nextOffset()).isEqualTo(501);
    }

    @Test
    void readOutOfRangeThrows() {
        segment.append(100L, null, "v".getBytes());

        assertThatThrownBy(() -> segment.read(-1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> segment.read(1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void readEmptySegmentThrows() {
        assertThatThrownBy(() -> segment.read(0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void indexAcceleratesLookup() {
        // Use small index interval to force index entries
        segment.close();
        segment = new LogSegment(tempDir.resolve("indexed"), 0, 1024 * 1024, 64);

        for (int i = 0; i < 100; i++) {
            segment.append(System.currentTimeMillis(), null, ("payload-" + i).getBytes());
        }

        // Should be able to read any offset
        for (int i = 0; i < 100; i++) {
            Record r = segment.read(i);
            assertThat(r.offset()).isEqualTo(i);
            assertThat(new String(r.value())).isEqualTo("payload-" + i);
        }
    }

    @Test
    void formatFileNamePadsToTwentyDigits() {
        assertThat(LogSegment.formatFileName(0)).isEqualTo("00000000000000000000");
        assertThat(LogSegment.formatFileName(42)).isEqualTo("00000000000000000042");
        assertThat(LogSegment.formatFileName(123456789)).isEqualTo("00000000000123456789");
    }

    @Test
    void flushDoesNotThrow() {
        segment.append(100L, null, "data".getBytes());
        assertThatCode(() -> segment.flush()).doesNotThrowAnyException();
    }
}

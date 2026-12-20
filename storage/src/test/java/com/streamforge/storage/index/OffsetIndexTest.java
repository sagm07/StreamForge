package com.streamforge.storage.index;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import static org.assertj.core.api.Assertions.*;

class OffsetIndexTest {

    @TempDir
    Path tempDir;

    private OffsetIndex index;

    @BeforeEach
    void setUp() {
        index = new OffsetIndex(tempDir.resolve("00000000000000000000.index"), 0);
    }

    @AfterEach
    void tearDown() {
        if (index != null) index.close();
    }

    @Test
    void emptyIndexReturnsZeroForAnyLookup() {
        assertThat(index.entries()).isEqualTo(0);
        assertThat(index.lookup(0)).isEqualTo(0);
        assertThat(index.lookup(999)).isEqualTo(0);
    }

    @Test
    void appendAndLookupSingleEntry() {
        index.append(0, 0);
        assertThat(index.entries()).isEqualTo(1);
        assertThat(index.lookup(0)).isEqualTo(0);
    }

    @Test
    void lookupReturnsNearestLowerEntry() {
        index.append(0, 0);
        index.append(10, 500);
        index.append(20, 1200);
        index.append(30, 2000);

        assertThat(index.lookup(0)).isEqualTo(0);
        assertThat(index.lookup(5)).isEqualTo(0);
        assertThat(index.lookup(10)).isEqualTo(500);
        assertThat(index.lookup(15)).isEqualTo(500);
        assertThat(index.lookup(20)).isEqualTo(1200);
        assertThat(index.lookup(29)).isEqualTo(1200);
        assertThat(index.lookup(30)).isEqualTo(2000);
        assertThat(index.lookup(999)).isEqualTo(2000);
    }

    @Test
    void lookupBeforeFirstEntryReturnsZero() {
        index.close();
        index = new OffsetIndex(tempDir.resolve("base100.index"), 100);
        index.append(100, 0);
        index.append(110, 500);
        assertThat(index.lookup(99)).isEqualTo(0);
    }

    @Test
    void truncateRemovesEntries() {
        index.append(0, 0);
        index.append(10, 100);
        index.append(20, 200);

        index.truncateTo(2);
        assertThat(index.entries()).isEqualTo(2);
        assertThat(index.lookup(20)).isEqualTo(100);
    }

    @Test
    void truncateToZero() {
        index.append(0, 0);
        index.append(10, 100);

        index.truncateTo(0);
        assertThat(index.entries()).isEqualTo(0);
        assertThat(index.lookup(10)).isEqualTo(0);
    }

    @Test
    void persistsAcrossReopen() {
        index.append(0, 0);
        index.append(50, 4096);
        index.append(100, 8192);
        index.flush();
        Path indexPath = tempDir.resolve("00000000000000000000.index");
        index.close();

        index = new OffsetIndex(indexPath, 0);
        assertThat(index.entries()).isEqualTo(3);
        assertThat(index.lookup(50)).isEqualTo(4096);
        assertThat(index.lookup(75)).isEqualTo(4096);
        assertThat(index.lookup(100)).isEqualTo(8192);
    }

    @Test
    void recoversFromPartialTrailingEntry() throws IOException {
        index.append(0, 0);
        index.append(10, 100);
        index.flush();
        Path indexPath = tempDir.resolve("00000000000000000000.index");
        index.close();

        // Append 5 garbage bytes to simulate a partial write
        try (FileChannel ch = FileChannel.open(indexPath, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
            ch.write(ByteBuffer.wrap(new byte[]{1, 2, 3, 4, 5}));
        }

        index = new OffsetIndex(indexPath, 0);
        assertThat(index.entries()).isEqualTo(2);
        assertThat(index.lookup(10)).isEqualTo(100);
    }

    @Test
    void rejectsOffsetBelowBase() {
        index.close();
        index = new OffsetIndex(tempDir.resolve("base50.index"), 50);
        assertThatThrownBy(() -> index.append(49, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsNegativePosition() {
        assertThatThrownBy(() -> index.append(0, -1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsInvalidTruncation() {
        index.append(0, 0);
        assertThatThrownBy(() -> index.truncateTo(5))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> index.truncateTo(-1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void manyEntries() {
        for (int i = 0; i < 1000; i++) {
            index.append(i * 10, i * 100);
        }
        assertThat(index.entries()).isEqualTo(1000);
        assertThat(index.lookup(5000)).isEqualTo(50000);
        assertThat(index.lookup(5005)).isEqualTo(50000);
        assertThat(index.lookup(9990)).isEqualTo(99900);
    }
}

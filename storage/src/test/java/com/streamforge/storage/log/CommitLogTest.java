package com.streamforge.storage.log;

import com.streamforge.common.record.Record;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.*;

class CommitLogTest {

    @TempDir
    Path tempDir;

    private CommitLog log;

    @BeforeEach
    void setUp() {
        log = new CommitLog(tempDir, 64 * 1024, 4096);
    }

    @AfterEach
    void tearDown() {
        if (log != null) log.close();
    }

    // --- Basic append and read ---

    @Test
    void appendReturnsMonotonicallyIncreasingOffsets() {
        long o0 = log.append(100L, null, "v0".getBytes());
        long o1 = log.append(200L, null, "v1".getBytes());
        long o2 = log.append(300L, null, "v2".getBytes());

        assertThat(o0).isEqualTo(0);
        assertThat(o1).isEqualTo(1);
        assertThat(o2).isEqualTo(2);
        assertThat(log.nextOffset()).isEqualTo(3);
    }

    @Test
    void readReturnsCorrectRecord() {
        log.append(100L, "key".getBytes(), "value".getBytes());
        Record r = log.read(0);

        assertThat(r.offset()).isEqualTo(0);
        assertThat(r.timestamp()).isEqualTo(100L);
        assertThat(r.key()).isEqualTo("key".getBytes());
        assertThat(r.value()).isEqualTo("value".getBytes());
    }

    @Test
    void readMultipleRecordsPreservesOrder() {
        for (int i = 0; i < 100; i++) {
            log.append(i * 1000L, ("k" + i).getBytes(), ("v" + i).getBytes());
        }

        for (int i = 0; i < 100; i++) {
            Record r = log.read(i);
            assertThat(r.offset()).isEqualTo(i);
            assertThat(r.timestamp()).isEqualTo(i * 1000L);
            assertThat(new String(r.key())).isEqualTo("k" + i);
            assertThat(new String(r.value())).isEqualTo("v" + i);
        }
    }

    @Test
    void readNullKeyAndValue() {
        log.append(100L, null, null);
        Record r = log.read(0);
        assertThat(r.key()).isNull();
        assertThat(r.value()).isNull();
    }

    @Test
    void emptyLogHasZeroOffset() {
        assertThat(log.oldestOffset()).isEqualTo(0);
        assertThat(log.nextOffset()).isEqualTo(0);
    }

    @Test
    void readOutOfRangeThrows() {
        log.append(100L, null, "v".getBytes());
        assertThatThrownBy(() -> log.read(1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> log.read(-1)).isInstanceOf(IllegalArgumentException.class);
    }

    // --- Segment rolling ---

    @Test
    void segmentRollsWhenFull() {
        log.close();
        log = new CommitLog(tempDir, 200, 64);

        int count = 0;
        while (log.segmentCount() == 1) {
            log.append(System.currentTimeMillis(), null, "data".getBytes());
            count++;
            if (count > 1000) fail("Segment never rolled after " + count + " appends");
        }

        assertThat(log.segmentCount()).isEqualTo(2);
    }

    @Test
    void readAcrossSegments() {
        log.close();
        log = new CommitLog(tempDir, 200, 64);

        for (int i = 0; i < 50; i++) {
            log.append(i * 100L, null, ("payload-" + i).getBytes());
        }

        assertThat(log.segmentCount()).isGreaterThan(1);

        for (int i = 0; i < 50; i++) {
            Record r = log.read(i);
            assertThat(r.offset()).isEqualTo(i);
            assertThat(new String(r.value())).isEqualTo("payload-" + i);
        }
    }

    // --- Persistence and recovery ---

    @Test
    void recoverAfterCleanShutdown() {
        for (int i = 0; i < 20; i++) {
            log.append(i * 100L, ("k" + i).getBytes(), ("v" + i).getBytes());
        }
        log.flush();
        log.close();

        log = new CommitLog(tempDir, 64 * 1024, 4096);
        assertThat(log.nextOffset()).isEqualTo(20);

        for (int i = 0; i < 20; i++) {
            Record r = log.read(i);
            assertThat(r.offset()).isEqualTo(i);
            assertThat(new String(r.value())).isEqualTo("v" + i);
        }
    }

    @Test
    void recoverTruncatesPartialTrailingRecord() throws IOException {
        for (int i = 0; i < 10; i++) {
            log.append(i * 100L, null, ("v" + i).getBytes());
        }
        log.flush();
        log.close();

        // Append garbage bytes to simulate a partial write
        Path logFile = findLogFile(tempDir, 0);
        try (FileChannel ch = FileChannel.open(logFile, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
            ByteBuffer garbage = ByteBuffer.allocate(15);
            garbage.putLong(10);    // offset field
            garbage.putInt(999);    // size field (larger than what follows)
            garbage.put((byte) 0);
            garbage.put((byte) 0);
            garbage.put((byte) 0);
            garbage.flip();
            ch.write(garbage);
        }

        log = new CommitLog(tempDir, 64 * 1024, 4096);
        assertThat(log.nextOffset()).isEqualTo(10);

        for (int i = 0; i < 10; i++) {
            Record r = log.read(i);
            assertThat(r.offset()).isEqualTo(i);
        }
    }

    @Test
    void recoverFromEmptyLastSegment() {
        log.flush();
        log.close();

        log = new CommitLog(tempDir, 64 * 1024, 4096);
        assertThat(log.nextOffset()).isEqualTo(0);
    }

    @Test
    void recoverWithMissingCheckpoint() {
        for (int i = 0; i < 5; i++) {
            log.append(i * 100L, null, ("v" + i).getBytes());
        }
        log.close();

        // No flush was called, so no checkpoint file exists
        // Recovery should still scan and find all valid records
        log = new CommitLog(tempDir, 64 * 1024, 4096);
        assertThat(log.nextOffset()).isEqualTo(5);
    }

    @Test
    void recoverWithCorruptedCheckpointFile() throws IOException {
        for (int i = 0; i < 5; i++) {
            log.append(i * 100L, null, ("v" + i).getBytes());
        }
        log.flush();
        log.close();

        // Corrupt the checkpoint file
        Files.writeString(tempDir.resolve("recovery.checkpoint"), "not_a_number");

        log = new CommitLog(tempDir, 64 * 1024, 4096);
        assertThat(log.nextOffset()).isEqualTo(5);
    }

    @Test
    void recoverDetectsCorruptionInFlushedData() throws IOException {
        for (int i = 0; i < 10; i++) {
            log.append(i * 100L, null, ("value-" + i).getBytes());
        }
        log.flush();
        log.close();

        // Corrupt a byte in the middle of the segment (within flushed data)
        Path logFile = findLogFile(tempDir, 0);
        try (FileChannel ch = FileChannel.open(logFile, StandardOpenOption.WRITE)) {
            // Corrupt byte at position 50 (should be within the first few records)
            ByteBuffer corrupt = ByteBuffer.wrap(new byte[]{(byte) 0xFF});
            ch.write(corrupt, 50);
        }

        // Recovery should throw CorruptLogException because corruption is in flushed data
        assertThatThrownBy(() -> new CommitLog(tempDir, 64 * 1024, 4096))
                .isInstanceOf(CorruptLogException.class);
    }

    @Test
    void recoverAcrossMultipleSegments() {
        log.close();
        log = new CommitLog(tempDir, 200, 64);

        for (int i = 0; i < 50; i++) {
            log.append(i * 100L, null, ("v" + i).getBytes());
        }
        log.flush();
        log.close();

        log = new CommitLog(tempDir, 200, 64);
        assertThat(log.segmentCount()).isGreaterThan(1);

        for (int i = 0; i < 50; i++) {
            Record r = log.read(i);
            assertThat(r.offset()).isEqualTo(i);
            assertThat(new String(r.value())).isEqualTo("v" + i);
        }
    }

    // --- Concurrent appends ---

    @Test
    void concurrentAppendsProduceUniqueOffsets() throws Exception {
        int threadCount = 4;
        int appendsPerThread = 500;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        ConcurrentLinkedQueue<Long> allOffsets = new ConcurrentLinkedQueue<>();
        CountDownLatch startLatch = new CountDownLatch(1);

        List<Future<?>> futures = new ArrayList<>();
        for (int t = 0; t < threadCount; t++) {
            futures.add(executor.submit(() -> {
                try {
                    startLatch.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                for (int i = 0; i < appendsPerThread; i++) {
                    long offset = log.append(System.currentTimeMillis(), null, "data".getBytes());
                    allOffsets.add(offset);
                }
            }));
        }

        startLatch.countDown();
        for (Future<?> f : futures) f.get();
        executor.shutdown();

        List<Long> offsets = new ArrayList<>(allOffsets);
        Collections.sort(offsets);

        int totalExpected = threadCount * appendsPerThread;
        assertThat(offsets).hasSize(totalExpected);

        for (int i = 0; i < totalExpected; i++) {
            assertThat(offsets.get(i)).isEqualTo(i);
        }
    }

    @Test
    void concurrentAppendsAllReadable() throws Exception {
        int threadCount = 4;
        int appendsPerThread = 200;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch startLatch = new CountDownLatch(1);

        List<Future<?>> futures = new ArrayList<>();
        for (int t = 0; t < threadCount; t++) {
            final int threadId = t;
            futures.add(executor.submit(() -> {
                try {
                    startLatch.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                for (int i = 0; i < appendsPerThread; i++) {
                    String val = "t" + threadId + "-i" + i;
                    log.append(System.currentTimeMillis(), null, val.getBytes());
                }
            }));
        }

        startLatch.countDown();
        for (Future<?> f : futures) f.get();
        executor.shutdown();

        int total = threadCount * appendsPerThread;
        for (int i = 0; i < total; i++) {
            Record r = log.read(i);
            assertThat(r.offset()).isEqualTo(i);
            assertThat(r.value()).isNotNull();
        }
    }

    // --- Edge cases ---

    @Test
    void appendAfterRecovery() {
        log.append(100L, null, "before".getBytes());
        log.flush();
        log.close();

        log = new CommitLog(tempDir, 64 * 1024, 4096);
        long offset = log.append(200L, null, "after".getBytes());
        assertThat(offset).isEqualTo(1);

        Record r = log.read(1);
        assertThat(new String(r.value())).isEqualTo("after");
    }

    @Test
    void segmentCountStartsAtOne() {
        assertThat(log.segmentCount()).isEqualTo(1);
    }

    // --- Helpers ---

    private static Path findLogFile(Path dir, long baseOffset) throws IOException {
        String prefix = LogSegment.formatFileName(baseOffset);
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(dir, prefix + "*.log")) {
            for (Path p : stream) return p;
        }
        throw new IOException("No log file found for base offset " + baseOffset);
    }
}

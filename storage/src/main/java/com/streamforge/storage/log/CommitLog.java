package com.streamforge.storage.log;

import com.streamforge.common.errors.CorruptRecordException;
import com.streamforge.common.record.Record;
import com.streamforge.common.record.RecordCodec;
import com.streamforge.storage.checkpoint.RecoveryCheckpoint;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public final class CommitLog implements Closeable {

    private final Path dir;
    private final int maxSegmentBytes;
    private final int indexIntervalBytes;
    private final RecoveryCheckpoint checkpoint;
    private final ReadWriteLock lock = new ReentrantReadWriteLock();
    private final List<LogSegment> segments = new ArrayList<>();

    public CommitLog(Path dir, int maxSegmentBytes, int indexIntervalBytes) {
        this.dir = dir;
        this.maxSegmentBytes = maxSegmentBytes;
        this.indexIntervalBytes = indexIntervalBytes;
        this.checkpoint = new RecoveryCheckpoint(dir);

        try {
            Files.createDirectories(dir);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to create log directory " + dir, e);
        }

        List<Long> baseOffsets = discoverSegments();
        if (baseOffsets.isEmpty()) {
            segments.add(new LogSegment(dir, 0, maxSegmentBytes, indexIntervalBytes));
        } else {
            for (long base : baseOffsets) {
                segments.add(new LogSegment(dir, base, maxSegmentBytes, indexIntervalBytes));
            }
            // Set nextOffset for older segments: it equals the baseOffset of the next segment
            for (int i = 0; i < segments.size() - 1; i++) {
                LogSegment seg = segments.get(i);
                long nextBase = segments.get(i + 1).baseOffset();
                seg.setNextOffset(nextBase);
            }
            recoverLastSegment();
        }
    }

    public long append(long timestamp, byte[] key, byte[] value) {
        lock.writeLock().lock();
        try {
            LogSegment active = activeSegment();
            if (active.isFull()) {
                active = rollSegment();
            }
            return active.append(timestamp, key, value);
        } finally {
            lock.writeLock().unlock();
        }
    }

    public Record read(long offset) {
        lock.readLock().lock();
        try {
            LogSegment segment = findSegment(offset);
            return segment.read(offset);
        } finally {
            lock.readLock().unlock();
        }
    }

    public long oldestOffset() {
        lock.readLock().lock();
        try {
            return segments.getFirst().baseOffset();
        } finally {
            lock.readLock().unlock();
        }
    }

    public long nextOffset() {
        lock.readLock().lock();
        try {
            return activeSegment().nextOffset();
        } finally {
            lock.readLock().unlock();
        }
    }

    public int segmentCount() {
        lock.readLock().lock();
        try {
            return segments.size();
        } finally {
            lock.readLock().unlock();
        }
    }

    public void truncateTo(long targetOffset) {
        lock.writeLock().lock();
        try {
            if (targetOffset >= nextOffset() || targetOffset < 0) return;

            while (segments.size() > 1) {
                LogSegment last = segments.getLast();
                if (last.baseOffset() >= targetOffset) {
                    segments.removeLast();
                    last.close();
                    deleteSegmentFiles(last);
                } else {
                    break;
                }
            }

            LogSegment active = activeSegment();
            active.truncate(targetOffset);
            checkpoint.write(targetOffset > 0 ? targetOffset - 1 : -1);
        } finally {
            lock.writeLock().unlock();
        }
    }

    private void deleteSegmentFiles(LogSegment segment) {
        try {
            Files.deleteIfExists(dir.resolve(LogSegment.formatFileName(segment.baseOffset()) + LogSegment.LOG_SUFFIX));
            Files.deleteIfExists(dir.resolve(LogSegment.formatFileName(segment.baseOffset()) + LogSegment.INDEX_SUFFIX));
        } catch (IOException ignored) {
        }
    }

    public void flush() {
        lock.readLock().lock();
        try {
            activeSegment().flush();
            checkpoint.write(activeSegment().nextOffset() - 1);
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public void close() {
        lock.writeLock().lock();
        try {
            for (LogSegment seg : segments) {
                seg.close();
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    private LogSegment activeSegment() {
        return segments.getLast();
    }

    private LogSegment rollSegment() {
        LogSegment current = activeSegment();
        current.flush();
        long newBase = current.nextOffset();
        LogSegment next = new LogSegment(dir, newBase, maxSegmentBytes, indexIntervalBytes);
        segments.add(next);
        return next;
    }

    private LogSegment findSegment(long offset) {
        for (int i = segments.size() - 1; i >= 0; i--) {
            LogSegment seg = segments.get(i);
            if (offset >= seg.baseOffset()) {
                return seg;
            }
        }
        throw new IllegalArgumentException(
                "Offset " + offset + " before oldest offset " + segments.getFirst().baseOffset());
    }

    private List<Long> discoverSegments() {
        List<Long> offsets = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(dir, "*" + LogSegment.LOG_SUFFIX)) {
            for (Path path : stream) {
                String name = path.getFileName().toString();
                String offsetStr = name.substring(0, name.length() - LogSegment.LOG_SUFFIX.length());
                try {
                    offsets.add(Long.parseLong(offsetStr));
                } catch (NumberFormatException ignored) {
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to scan log directory " + dir, e);
        }
        offsets.sort(Comparator.naturalOrder());
        return offsets;
    }

    private void recoverLastSegment() {
        LogSegment segment = activeSegment();
        long checkpointOffset = checkpoint.read();
        int fileSize = segment.sizeBytes();

        if (fileSize == 0) {
            return;
        }

        ByteBuffer buf;
        try {
            buf = ByteBuffer.allocate(fileSize);
            int read = 0;
            while (read < fileSize) {
                int n = segment.logChannel().read(buf, read);
                if (n == -1) break;
                read += n;
            }
            buf.flip();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read segment for recovery", e);
        }

        int validBytes = 0;
        long lastValidOffset = segment.baseOffset() - 1;
        int bytesSinceIndex = 0;

        while (buf.hasRemaining()) {
            int posBeforeRead = buf.position();
            try {
                Record record = RecordCodec.read(buf);
                int recordBytes = buf.position() - posBeforeRead;
                lastValidOffset = record.offset();
                validBytes = buf.position();

                bytesSinceIndex += recordBytes;
                if (bytesSinceIndex >= indexIntervalBytes) {
                    bytesSinceIndex = 0;
                }
            } catch (CorruptRecordException e) {
                if (e.isTruncation()) {
                    break;
                }
                boolean pastCheckpoint = lastValidOffset >= checkpointOffset
                        || checkpointOffset == -1;
                if (pastCheckpoint) {
                    break;
                }
                throw new CorruptLogException(
                        "Corruption in flushed data at byte " + posBeforeRead
                                + " (checkpoint offset=" + checkpointOffset + "): " + e.getMessage());
            }
        }

        if (validBytes < fileSize) {
            try {
                segment.logChannel().truncate(validBytes);
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to truncate segment during recovery", e);
            }
        }

        segment.setSizeBytes(validBytes);
        segment.setNextOffset(lastValidOffset + 1);
        segment.setBytesSinceLastIndex(bytesSinceIndex);

        segment.index().truncateTo(0);
        rebuildIndex(segment);
    }

    private void rebuildIndex(LogSegment segment) {
        int fileSize = segment.sizeBytes();
        if (fileSize == 0) return;

        ByteBuffer buf;
        try {
            buf = ByteBuffer.allocate(fileSize);
            int read = 0;
            while (read < fileSize) {
                int n = segment.logChannel().read(buf, read);
                if (n == -1) break;
                read += n;
            }
            buf.flip();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read segment for index rebuild", e);
        }

        int bytesSinceIndex = 0;
        boolean first = true;
        while (buf.hasRemaining()) {
            int pos = buf.position();
            long offset = buf.getLong();
            int payloadSize = buf.getInt();

            if (first || bytesSinceIndex >= indexIntervalBytes) {
                segment.index().append(offset, pos);
                bytesSinceIndex = 0;
                first = false;
            }

            int recordSize = RecordCodec.HEADER_BYTES + payloadSize;
            bytesSinceIndex += recordSize;
            buf.position(pos + recordSize);
        }
    }
}

package com.streamforge.storage.log;

import com.streamforge.common.record.Record;
import com.streamforge.common.record.RecordCodec;
import com.streamforge.storage.index.OffsetIndex;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

public final class LogSegment implements Closeable {

    static final String LOG_SUFFIX = ".log";
    static final String INDEX_SUFFIX = ".index";
    private static final int FILE_NAME_WIDTH = 20;

    private final long baseOffset;
    private final int maxBytes;
    private final int indexIntervalBytes;
    private final FileChannel logChannel;
    private final OffsetIndex index;

    private long nextOffset;
    private int sizeBytes;
    private int bytesSinceLastIndex;

    public LogSegment(Path dir, long baseOffset, int maxBytes, int indexIntervalBytes) {
        this.baseOffset = baseOffset;
        this.maxBytes = maxBytes;
        this.indexIntervalBytes = indexIntervalBytes;

        try {
            Files.createDirectories(dir);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to create segment directory " + dir, e);
        }

        Path logPath = dir.resolve(formatFileName(baseOffset) + LOG_SUFFIX);
        Path indexPath = dir.resolve(formatFileName(baseOffset) + INDEX_SUFFIX);

        try {
            this.logChannel = FileChannel.open(logPath,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.READ,
                    StandardOpenOption.WRITE);
            this.sizeBytes = (int) logChannel.size();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to open segment log " + logPath, e);
        }

        this.index = new OffsetIndex(indexPath, baseOffset);
        this.nextOffset = baseOffset;
        this.bytesSinceLastIndex = 0;
    }

    public long append(long timestamp, byte[] key, byte[] value) {
        long offset = nextOffset;
        Record record = new Record(offset, timestamp, key, value);
        int recordSize = RecordCodec.sizeOf(record);

        ByteBuffer buf = ByteBuffer.allocate(recordSize);
        RecordCodec.write(record, buf);
        buf.flip();

        int filePosition = sizeBytes;
        try {
            int written = 0;
            while (buf.hasRemaining()) {
                written += logChannel.write(buf, filePosition + written);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to append record at offset " + offset, e);
        }

        if (bytesSinceLastIndex >= indexIntervalBytes) {
            index.append(offset, filePosition);
            bytesSinceLastIndex = 0;
        }

        sizeBytes += recordSize;
        bytesSinceLastIndex += recordSize;
        nextOffset = offset + 1;
        return offset;
    }

    public Record read(long targetOffset) {
        if (targetOffset < baseOffset || targetOffset >= nextOffset) {
            throw new IllegalArgumentException(
                    "Offset " + targetOffset + " outside range [" + baseOffset + ", " + nextOffset + ")");
        }

        int filePos = index.lookup(targetOffset);

        try {
            while (filePos < sizeBytes) {
                ByteBuffer header = ByteBuffer.allocate(RecordCodec.HEADER_BYTES);
                readFully(header, filePos);
                header.flip();

                long offset = header.getLong();
                int payloadSize = header.getInt();

                if (offset == targetOffset) {
                    ByteBuffer full = ByteBuffer.allocate(RecordCodec.HEADER_BYTES + payloadSize);
                    readFully(full, filePos);
                    full.flip();
                    return RecordCodec.read(full);
                }

                filePos += RecordCodec.HEADER_BYTES + payloadSize;
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read offset " + targetOffset, e);
        }

        throw new IllegalStateException(
                "Offset " + targetOffset + " not found in segment scan (base=" + baseOffset + ")");
    }

    public boolean isFull() {
        return sizeBytes >= maxBytes;
    }

    public long baseOffset() {
        return baseOffset;
    }

    public long nextOffset() {
        return nextOffset;
    }

    public int sizeBytes() {
        return sizeBytes;
    }

    void setNextOffset(long offset) {
        this.nextOffset = offset;
    }

    void setSizeBytes(int size) {
        this.sizeBytes = size;
    }

    void setBytesSinceLastIndex(int bytes) {
        this.bytesSinceLastIndex = bytes;
    }

    FileChannel logChannel() {
        return logChannel;
    }

    OffsetIndex index() {
        return index;
    }

    public void truncate(long targetOffset) {
        if (targetOffset <= baseOffset) {
            try {
                logChannel.truncate(0);
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to truncate segment " + baseOffset, e);
            }
            sizeBytes = 0;
            nextOffset = baseOffset;
            bytesSinceLastIndex = 0;
            index.truncateTo(0);
            return;
        }

        int position = index.lookup(targetOffset);
        ByteBuffer headerBuf = ByteBuffer.allocate(RecordCodec.HEADER_BYTES);
        try {
            while (position < sizeBytes) {
                headerBuf.clear();
                readFully(headerBuf, position);
                headerBuf.flip();
                long offset = headerBuf.getLong();
                if (offset >= targetOffset) break;
                int payloadSize = headerBuf.getInt();
                position += RecordCodec.HEADER_BYTES + payloadSize;
            }
            logChannel.truncate(position);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to truncate segment " + baseOffset, e);
        }

        sizeBytes = position;
        nextOffset = targetOffset;
        bytesSinceLastIndex = 0;
        index.truncateTo(0);
        rebuildIndex();
    }

    private void rebuildIndex() {
        int pos = 0;
        int bytesSince = 0;
        ByteBuffer headerBuf = ByteBuffer.allocate(RecordCodec.HEADER_BYTES);
        while (pos < sizeBytes) {
            try {
                headerBuf.clear();
                readFully(headerBuf, pos);
                headerBuf.flip();
                long offset = headerBuf.getLong();
                int payloadSize = headerBuf.getInt();
                int recordSize = RecordCodec.HEADER_BYTES + payloadSize;

                if (bytesSince >= indexIntervalBytes) {
                    index.append(offset, pos);
                    bytesSince = 0;
                }

                pos += recordSize;
                bytesSince += recordSize;
            } catch (IOException e) {
                break;
            }
        }
    }

    public void flush() {
        try {
            logChannel.force(false);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to flush segment " + baseOffset, e);
        }
        index.flush();
    }

    @Override
    public void close() {
        try {
            logChannel.close();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to close segment log " + baseOffset, e);
        }
        index.close();
    }

    static String formatFileName(long offset) {
        return String.format("%0" + FILE_NAME_WIDTH + "d", offset);
    }

    private void readFully(ByteBuffer buf, int position) throws IOException {
        int pos = position;
        while (buf.hasRemaining()) {
            int read = logChannel.read(buf, pos);
            if (read == -1) {
                throw new IOException("Unexpected end of file at position " + pos);
            }
            pos += read;
        }
    }
}

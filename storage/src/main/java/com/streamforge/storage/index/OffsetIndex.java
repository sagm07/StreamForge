package com.streamforge.storage.index;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

public final class OffsetIndex implements Closeable {

    static final int ENTRY_BYTES = 12;
    private static final int MAX_ENTRIES = 10 * 1024 * 1024 / ENTRY_BYTES;

    private final Path path;
    private final long baseOffset;
    private final FileChannel channel;
    private int entries;

    public OffsetIndex(Path path, long baseOffset) {
        this.path = path;
        this.baseOffset = baseOffset;
        try {
            this.channel = FileChannel.open(path,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.READ,
                    StandardOpenOption.WRITE);
            long fileSize = channel.size();
            if (fileSize % ENTRY_BYTES != 0) {
                channel.truncate(fileSize - (fileSize % ENTRY_BYTES));
                fileSize = channel.size();
            }
            this.entries = (int) (fileSize / ENTRY_BYTES);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to open index " + path, e);
        }
    }

    public void append(long offset, int position) {
        if (offset < baseOffset) {
            throw new IllegalArgumentException(
                    "Offset " + offset + " below base offset " + baseOffset);
        }
        if (position < 0) {
            throw new IllegalArgumentException("Negative file position: " + position);
        }
        if (entries >= MAX_ENTRIES) {
            throw new IllegalStateException("Index full: " + entries + " entries");
        }
        try {
            ByteBuffer buf = ByteBuffer.allocate(ENTRY_BYTES);
            buf.putLong(offset);
            buf.putInt(position);
            buf.flip();
            channel.write(buf, (long) entries * ENTRY_BYTES);
            entries++;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to append to index " + path, e);
        }
    }

    public int lookup(long targetOffset) {
        if (entries == 0) {
            return 0;
        }
        int lo = 0;
        int hi = entries - 1;
        int result = 0;

        while (lo <= hi) {
            int mid = lo + (hi - lo) / 2;
            long midOffset = readOffset(mid);
            if (midOffset <= targetOffset) {
                result = readPosition(mid);
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        return result;
    }

    public int entries() {
        return entries;
    }

    public long baseOffset() {
        return baseOffset;
    }

    public void truncateTo(int newEntryCount) {
        if (newEntryCount < 0 || newEntryCount > entries) {
            throw new IllegalArgumentException(
                    "Cannot truncate to " + newEntryCount + ", current entries: " + entries);
        }
        try {
            channel.truncate((long) newEntryCount * ENTRY_BYTES);
            entries = newEntryCount;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to truncate index " + path, e);
        }
    }

    public void flush() {
        try {
            channel.force(false);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to flush index " + path, e);
        }
    }

    @Override
    public void close() {
        try {
            channel.close();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to close index " + path, e);
        }
    }

    private long readOffset(int entryIndex) {
        try {
            ByteBuffer buf = ByteBuffer.allocate(8);
            channel.read(buf, (long) entryIndex * ENTRY_BYTES);
            buf.flip();
            return buf.getLong();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read index entry " + entryIndex, e);
        }
    }

    private int readPosition(int entryIndex) {
        try {
            ByteBuffer buf = ByteBuffer.allocate(4);
            channel.read(buf, (long) entryIndex * ENTRY_BYTES + 8);
            buf.flip();
            return buf.getInt();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read index entry " + entryIndex, e);
        }
    }
}

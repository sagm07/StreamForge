package com.streamforge.storage.checkpoint;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

public final class RecoveryCheckpoint {

    static final String FILE_NAME = "recovery.checkpoint";
    private static final String TMP_SUFFIX = ".tmp";

    private final Path path;

    public RecoveryCheckpoint(Path dir) {
        this.path = dir.resolve(FILE_NAME);
    }

    public void write(long offset) {
        Path tmp = path.resolveSibling(FILE_NAME + TMP_SUFFIX);
        try {
            Files.writeString(tmp, Long.toString(offset), StandardCharsets.UTF_8);
            try {
                Files.move(tmp, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to write checkpoint to " + path, e);
        }
    }

    public long read() {
        if (!Files.exists(path)) {
            return -1;
        }
        try {
            String content = Files.readString(path, StandardCharsets.UTF_8).strip();
            return Long.parseLong(content);
        } catch (IOException | NumberFormatException e) {
            return -1;
        }
    }
}

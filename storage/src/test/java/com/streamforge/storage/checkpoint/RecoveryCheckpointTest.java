package com.streamforge.storage.checkpoint;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.*;

class RecoveryCheckpointTest {

    @TempDir
    Path tempDir;

    @Test
    void readReturnsNegativeOneWhenNoCheckpoint() {
        RecoveryCheckpoint cp = new RecoveryCheckpoint(tempDir);
        assertThat(cp.read()).isEqualTo(-1);
    }

    @Test
    void writeAndRead() {
        RecoveryCheckpoint cp = new RecoveryCheckpoint(tempDir);
        cp.write(42);
        assertThat(cp.read()).isEqualTo(42);
    }

    @Test
    void overwritesPreviousValue() {
        RecoveryCheckpoint cp = new RecoveryCheckpoint(tempDir);
        cp.write(10);
        cp.write(20);
        cp.write(30);
        assertThat(cp.read()).isEqualTo(30);
    }

    @Test
    void persistsAcrossInstances() {
        new RecoveryCheckpoint(tempDir).write(999);
        long value = new RecoveryCheckpoint(tempDir).read();
        assertThat(value).isEqualTo(999);
    }

    @Test
    void handlesCorruptedFile() throws IOException {
        Files.writeString(tempDir.resolve("recovery.checkpoint"), "not_a_number");
        RecoveryCheckpoint cp = new RecoveryCheckpoint(tempDir);
        assertThat(cp.read()).isEqualTo(-1);
    }

    @Test
    void handlesEmptyFile() throws IOException {
        Files.writeString(tempDir.resolve("recovery.checkpoint"), "");
        RecoveryCheckpoint cp = new RecoveryCheckpoint(tempDir);
        assertThat(cp.read()).isEqualTo(-1);
    }

    @Test
    void writesZero() {
        RecoveryCheckpoint cp = new RecoveryCheckpoint(tempDir);
        cp.write(0);
        assertThat(cp.read()).isEqualTo(0);
    }

    @Test
    void writesLargeOffset() {
        RecoveryCheckpoint cp = new RecoveryCheckpoint(tempDir);
        cp.write(Long.MAX_VALUE);
        assertThat(cp.read()).isEqualTo(Long.MAX_VALUE);
    }
}

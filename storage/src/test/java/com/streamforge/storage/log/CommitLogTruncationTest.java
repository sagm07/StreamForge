package com.streamforge.storage.log;

import com.streamforge.common.record.Record;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class CommitLogTruncationTest {

    @TempDir
    Path tempDir;

    private CommitLog log;

    @BeforeEach
    void setUp() {
        log = new CommitLog(tempDir, 4096, 256);
    }

    @AfterEach
    void tearDown() {
        log.close();
    }

    @Test
    void truncateRemovesTrailingRecords() {
        for (int i = 0; i < 5; i++) {
            log.append(System.currentTimeMillis(), ("k" + i).getBytes(), ("v" + i).getBytes());
        }
        assertThat(log.nextOffset()).isEqualTo(5);

        log.truncateTo(3);
        assertThat(log.nextOffset()).isEqualTo(3);

        Record r0 = log.read(0);
        assertThat(new String(r0.key())).isEqualTo("k0");
        Record r2 = log.read(2);
        assertThat(new String(r2.key())).isEqualTo("k2");
    }

    @Test
    void truncateToZeroClearsAllRecords() {
        for (int i = 0; i < 3; i++) {
            log.append(System.currentTimeMillis(), ("k" + i).getBytes(), ("v" + i).getBytes());
        }
        log.truncateTo(0);
        assertThat(log.nextOffset()).isEqualTo(0);
    }

    @Test
    void truncateToCurrentOffsetIsNoop() {
        for (int i = 0; i < 3; i++) {
            log.append(System.currentTimeMillis(), ("k" + i).getBytes(), ("v" + i).getBytes());
        }
        log.truncateTo(3);
        assertThat(log.nextOffset()).isEqualTo(3);

        Record r2 = log.read(2);
        assertThat(new String(r2.key())).isEqualTo("k2");
    }

    @Test
    void truncateBeyondLeoIsNoop() {
        for (int i = 0; i < 3; i++) {
            log.append(System.currentTimeMillis(), ("k" + i).getBytes(), ("v" + i).getBytes());
        }
        log.truncateTo(100);
        assertThat(log.nextOffset()).isEqualTo(3);
    }

    @Test
    void canAppendAfterTruncation() {
        for (int i = 0; i < 5; i++) {
            log.append(System.currentTimeMillis(), ("k" + i).getBytes(), ("v" + i).getBytes());
        }
        log.truncateTo(2);
        assertThat(log.nextOffset()).isEqualTo(2);

        log.append(System.currentTimeMillis(), "new-key".getBytes(), "new-val".getBytes());
        assertThat(log.nextOffset()).isEqualTo(3);

        Record r = log.read(2);
        assertThat(new String(r.key())).isEqualTo("new-key");
    }

    @Test
    void truncateToZeroRecoveryStartsFresh() {
        for (int i = 0; i < 3; i++) {
            log.append(System.currentTimeMillis(), ("k" + i).getBytes(), ("v" + i).getBytes());
        }
        log.truncateTo(0);
        log.close();

        CommitLog recovered = new CommitLog(tempDir, 4096, 256);
        assertThat(recovered.nextOffset())
                .as("Recovery after truncate-to-zero must start at offset 0")
                .isEqualTo(0);
        recovered.close();
    }

    @Test
    void truncateToOneKeepsFirstRecord() {
        for (int i = 0; i < 5; i++) {
            log.append(System.currentTimeMillis(), ("k" + i).getBytes(), ("v" + i).getBytes());
        }
        log.truncateTo(1);
        assertThat(log.nextOffset()).isEqualTo(1);

        Record r = log.read(0);
        assertThat(new String(r.key())).isEqualTo("k0");
    }
}

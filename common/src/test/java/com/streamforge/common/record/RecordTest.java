package com.streamforge.common.record;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.*;

class RecordTest {

    @Test
    void constructsWithKeyAndValue() {
        byte[] key = "key".getBytes();
        byte[] value = "value".getBytes();
        Record r = new Record(0, 1000L, key, value);

        assertThat(r.offset()).isEqualTo(0);
        assertThat(r.timestamp()).isEqualTo(1000L);
        assertThat(r.key()).isEqualTo(key);
        assertThat(r.value()).isEqualTo(value);
        assertThat(r.keySize()).isEqualTo(3);
        assertThat(r.valueSize()).isEqualTo(5);
        assertThat(r.hasKey()).isTrue();
        assertThat(r.hasValue()).isTrue();
    }

    @Test
    void constructsWithNullKeyAndValue() {
        Record r = new Record(5, 2000L, null, null);

        assertThat(r.key()).isNull();
        assertThat(r.value()).isNull();
        assertThat(r.keySize()).isEqualTo(-1);
        assertThat(r.valueSize()).isEqualTo(-1);
        assertThat(r.hasKey()).isFalse();
        assertThat(r.hasValue()).isFalse();
    }

    @Test
    void rejectsNegativeOffset() {
        assertThatThrownBy(() -> new Record(-1, 0, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("offset");
    }

    @Test
    void rejectsNegativeTimestamp() {
        assertThatThrownBy(() -> new Record(0, -1, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("timestamp");
    }

    @Test
    void defensiveCopyOnConstruction() {
        byte[] key = "abc".getBytes();
        Record r = new Record(0, 0, key, null);
        key[0] = 'z';
        assertThat(r.key()).isEqualTo("abc".getBytes());
    }

    @Test
    void defensiveCopyOnAccess() {
        Record r = new Record(0, 0, "abc".getBytes(), null);
        byte[] k1 = r.key();
        k1[0] = 'z';
        assertThat(r.key()).isEqualTo("abc".getBytes());
    }

    @Test
    void equalityByContent() {
        Record a = new Record(1, 100, "k".getBytes(), "v".getBytes());
        Record b = new Record(1, 100, "k".getBytes(), "v".getBytes());
        assertThat(a).isEqualTo(b);
        assertThat(a.hashCode()).isEqualTo(b.hashCode());
    }

    @Test
    void notEqualOnDifferentOffset() {
        Record a = new Record(0, 100, "k".getBytes(), "v".getBytes());
        Record b = new Record(1, 100, "k".getBytes(), "v".getBytes());
        assertThat(a).isNotEqualTo(b);
    }

    @Test
    void notEqualOnDifferentValue() {
        Record a = new Record(0, 100, "k".getBytes(), "v1".getBytes());
        Record b = new Record(0, 100, "k".getBytes(), "v2".getBytes());
        assertThat(a).isNotEqualTo(b);
    }

    @Test
    void emptyKeyIsNotNull() {
        Record r = new Record(0, 0, new byte[0], null);
        assertThat(r.hasKey()).isTrue();
        assertThat(r.keySize()).isEqualTo(0);
        assertThat(r.key()).isEqualTo(new byte[0]);
    }
}

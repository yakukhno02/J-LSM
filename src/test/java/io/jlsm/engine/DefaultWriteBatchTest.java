package io.jlsm.engine;

import io.jlsm.api.WriteBatch;
import io.jlsm.internal.model.BatchOperation;
import io.jlsm.internal.model.RecordKind;
import io.jlsm.internal.model.RecordLimits;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DefaultWriteBatchTest {

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String asString(byte[] b) {
        return b == null ? null : new String(b, StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("Empty write batch initializes with 0 operations and 0 byte size")
    void testEmptyBatch() {
        try (WriteBatch batch = WriteBatch.create()) {
            assertThat(batch.isEmpty()).isTrue();
            assertThat(batch.operationCount()).isEqualTo(0);
            assertThat(batch.byteSize()).isEqualTo(0L);
        }
    }

    @Test
    @DisplayName("Batch preserves sequential order of puts and deletes")
    void testOrderPreservation() {
        try (DefaultWriteBatch batch = new DefaultWriteBatch()) {
            assertThat(batch.put(bytes("key1"), bytes("value1"))).isSameAs(batch);
            assertThat(batch.delete(bytes("key1"))).isSameAs(batch);
            assertThat(batch.deleteRange(bytes("a"), bytes("c"))).isSameAs(batch);
            assertThat(batch.put(bytes("key2"), bytes("value2"))).isSameAs(batch);

            assertThat(batch.isEmpty()).isFalse();
            assertThat(batch.operationCount()).isEqualTo(4);
            assertThat(batch.byteSize()).isGreaterThan(0L);

            List<BatchOperation> ops = batch.operations();
            assertThat(ops).hasSize(4);

            assertThat(ops.getFirst().kind()).isEqualTo(RecordKind.PUT);
            assertThat(asString(ops.get(0).key())).isEqualTo("key1");
            assertThat(asString(ops.get(0).value())).isEqualTo("value1");

            assertThat(ops.get(1).kind()).isEqualTo(RecordKind.DELETE);
            assertThat(asString(ops.get(1).key())).isEqualTo("key1");
            assertThat(ops.get(1).value()).isNull();

            assertThat(ops.get(2).kind()).isEqualTo(RecordKind.RANGE_DELETE);
            assertThat(asString(ops.get(2).key())).isEqualTo("a");
            assertThat(asString(ops.get(2).value())).isEqualTo("c");

            assertThat(ops.get(3).kind()).isEqualTo(RecordKind.PUT);
            assertThat(asString(ops.get(3).key())).isEqualTo("key2");
            assertThat(asString(ops.get(3).value())).isEqualTo("value2");
        }
    }

    @Test
    @DisplayName("Defensive copying protects queued operations from subsequent external array mutations")
    void testDefensiveCopying() {
        byte[] key = bytes("originalKey");
        byte[] val = bytes("originalValue");

        try (DefaultWriteBatch batch = new DefaultWriteBatch()) {
            batch.put(key, val);

            // Mutate source arrays
            key[0] = 'X';
            val[0] = 'Y';

            BatchOperation op = batch.operations().getFirst();
            assertThat(asString(op.key())).isEqualTo("originalKey");
            assertThat(asString(op.value())).isEqualTo("originalValue");

            // Mutate getter returned arrays
            byte[] returnedKey = op.key();
            returnedKey[0] = 'Z';
            assertThat(asString(op.key())).isEqualTo("originalKey");
        }
    }

    @Test
    @DisplayName("Empty byte array value (byte[0]) is allowed for PUT")
    void testEmptyValuePut() {
        try (DefaultWriteBatch batch = new DefaultWriteBatch()) {
            batch.put(bytes("k"), new byte[0]);
            BatchOperation op = batch.operations().getFirst();
            assertThat(op.value()).isNotNull().isEmpty();
        }
    }

    @Test
    @DisplayName("Batch rejects null keys, empty keys, null values, inverted ranges, and oversized records with IllegalArgumentException")
    void testValidationConstraints() {
        try (WriteBatch batch = WriteBatch.create()) {
            assertThatThrownBy(() -> batch.put(null, bytes("v")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> batch.put(bytes("k"), null))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> batch.put(new byte[0], bytes("v")))
                    .isInstanceOf(IllegalArgumentException.class);

            assertThatThrownBy(() -> batch.delete(null))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> batch.delete(new byte[0]))
                    .isInstanceOf(IllegalArgumentException.class);

            assertThatThrownBy(() -> batch.deleteRange(null, bytes("b")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> batch.deleteRange(bytes("a"), null))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> batch.deleteRange(new byte[0], bytes("b")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> batch.deleteRange(bytes("a"), new byte[0]))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> batch.deleteRange(bytes("z"), bytes("a")))
                    .isInstanceOf(IllegalArgumentException.class);

            byte[] oversizedKey = new byte[RecordLimits.MAX_KEY_VALUE_TOTAL_BYTES + 1];
            assertThatThrownBy(() -> batch.put(new byte[]{1}, new byte[RecordLimits.MAX_KEY_VALUE_TOTAL_BYTES]))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> batch.delete(oversizedKey))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> batch.deleteRange(new byte[]{1}, new byte[RecordLimits.MAX_KEY_VALUE_TOTAL_BYTES]))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(batch.isEmpty()).isTrue();
        }
    }

    @Test
    @DisplayName("Clear resets batch to empty state")
    void testClear() {
        try (WriteBatch batch = WriteBatch.create()) {
            batch.put(bytes("k1"), bytes("v1"));
            batch.delete(bytes("k2"));
            assertThat(batch.operationCount()).isEqualTo(2);

            batch.clear();
            assertThat(batch.isEmpty()).isTrue();
            assertThat(batch.operationCount()).isEqualTo(0);
            assertThat(batch.byteSize()).isEqualTo(0L);
        }
    }

    @Test
    @DisplayName("Operations on closed batch throw IllegalStateException")
    void testClosedBatchThrows() {
        WriteBatch batch = WriteBatch.create();
        batch.put(bytes("k"), bytes("v"));
        batch.close();
        batch.close(); // idempotent

        assertThatThrownBy(() -> batch.put(bytes("k2"), bytes("v2")))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> batch.delete(bytes("k2")))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> batch.deleteRange(bytes("a"), bytes("b")))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(batch::operationCount)
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(batch::byteSize)
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(batch::isEmpty)
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(batch::clear)
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(((DefaultWriteBatch) batch)::operations)
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    @DisplayName("WriteBatch deleteRange compares keys using unsigned byte order end-to-end")
    void testWriteBatchUnsignedRangeDeleteEndToEnd(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws Exception {
        byte[] k01 = new byte[]{0x01};
        byte[] k7f = new byte[]{0x7f};
        byte[] k80 = new byte[]{(byte) 0x80};
        byte[] kff = new byte[]{(byte) 0xff};

        try (io.jlsm.api.KVDatabase db = io.jlsm.api.KVDatabase.open(dir, io.jlsm.api.DatabaseOptions.defaults());
             WriteBatch batch = WriteBatch.create()) {
            batch.put(k01, bytes("v01"))
                    .put(k7f, bytes("v7f"))
                    .put(k80, bytes("v80"))
                    .put(kff, bytes("vff"))
                    .deleteRange(k01, k80);
            db.write(batch);

            assertThat(db.get(k01)).isNull();
            assertThat(db.get(k7f)).isNull();
            assertThat(db.get(k80)).isEqualTo(bytes("v80"));
            assertThat(db.get(kff)).isEqualTo(bytes("vff"));
        }
    }
}

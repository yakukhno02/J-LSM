package io.jlsm.internal.model;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BatchOperationTest {

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("Factories, defensive copies, byteSize, raw accessors, equals/hashCode/toString")
    void testBatchOperationBehavior() {
        byte[] k = bytes("key-1");
        byte[] v = bytes("val-1");
        BatchOperation put = BatchOperation.put(k, v);
        k[0] = 'X';
        v[0] = 'Y';

        assertThat(put.kind()).isEqualTo(RecordKind.PUT);
        assertThat(put.key()).isEqualTo(bytes("key-1"));
        assertThat(put.value()).isEqualTo(bytes("val-1"));
        assertThat(put.rawKey()).isEqualTo(bytes("key-1"));
        assertThat(put.rawValue()).isEqualTo(bytes("val-1"));
        assertThat(put.byteSize()).isEqualTo(42L);

        byte[] leakedKey = put.key();
        leakedKey[0] = 'Z';
        assertThat(put.key()).isEqualTo(bytes("key-1"));

        byte[] leakedVal = put.value();
        leakedVal[0] = 'Z';
        assertThat(put.value()).isEqualTo(bytes("val-1"));

        BatchOperation delete = BatchOperation.delete(bytes("key-2"));
        assertThat(delete.kind()).isEqualTo(RecordKind.DELETE);
        assertThat(delete.value()).isNull();
        assertThat(delete.rawValue()).isNull();
        assertThat(delete.byteSize()).isEqualTo(37L);
        assertThat(new BatchOperation(RecordKind.DELETE, bytes("key-2"), new byte[0])).isEqualTo(delete);

        BatchOperation rangeDel = BatchOperation.deleteRange(bytes("a"), bytes("z"));
        assertThat(rangeDel.kind()).isEqualTo(RecordKind.RANGE_DELETE);
        assertThat(rangeDel.key()).isEqualTo(bytes("a"));
        assertThat(rangeDel.value()).isEqualTo(bytes("z"));
        assertThat(rangeDel.byteSize()).isEqualTo(34L);

        BatchOperation samePut = BatchOperation.put(bytes("key-1"), bytes("val-1"));
        assertThat(put).isEqualTo(put);
        assertThat(put).isEqualTo(samePut);
        assertThat(put.hashCode()).isEqualTo(samePut.hashCode());
        assertThat(put.equals(null)).isFalse();
        assertThat(put.equals("not-a-batch-op")).isFalse();
        assertThat(put).isNotEqualTo(delete);
        assertThat(put.hashCode()).isNotEqualTo(delete.hashCode());
        assertThat(put).isNotEqualTo(BatchOperation.put(bytes("other"), bytes("val-1")));
        assertThat(put.hashCode()).isNotEqualTo(BatchOperation.put(bytes("other"), bytes("val-1")).hashCode());
        assertThat(put).isNotEqualTo(BatchOperation.put(bytes("key-1"), bytes("other")));
        assertThat(put.hashCode()).isNotEqualTo(BatchOperation.put(bytes("key-1"), bytes("other")).hashCode());
        assertThat(put.toString()).contains("PUT").contains("keyLen=5").contains("valLen=5");
        assertThat(delete.toString()).contains("DELETE").contains("valLen=0");
    }

    @Test
    @DisplayName("Validates illegal constructor arguments for BatchOperation")
    void testBatchOperationValidation() {
        byte[] ok = bytes("k");
        byte[] v = bytes("v");

        assertThatThrownBy(() -> new BatchOperation(null, ok, v))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new BatchOperation(RecordKind.PUT, null, v))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new BatchOperation(RecordKind.PUT, ok, null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new BatchOperation(RecordKind.PUT, new byte[0], v))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new BatchOperation(RecordKind.PUT, new byte[65537], v))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new BatchOperation(RecordKind.PUT, ok, new byte[2097153]))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new BatchOperation(RecordKind.DELETE, ok, v))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new BatchOperation(RecordKind.RANGE_DELETE, ok, null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new BatchOperation(RecordKind.RANGE_DELETE, bytes("z"), bytes("a")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new BatchOperation(RecordKind.RANGE_DELETE, ok, ok))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new BatchOperation(RecordKind.BATCH, ok, v))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> BatchOperation.deleteRange(null, ok))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> BatchOperation.deleteRange(ok, null))
                .isInstanceOf(NullPointerException.class);

        // Unsigned lexicographical byte comparison: 0x01 < 0x80
        byte[] low = new byte[]{0x01};
        byte[] high = new byte[]{(byte) 0x80};
        BatchOperation unsignedRange = BatchOperation.deleteRange(low, high);
        assertThat(unsignedRange.rawKey()).isEqualTo(low);
        assertThat(unsignedRange.rawValue()).isEqualTo(high);
        assertThatThrownBy(() -> BatchOperation.deleteRange(high, low))
                .isInstanceOf(IllegalArgumentException.class);
    }
}

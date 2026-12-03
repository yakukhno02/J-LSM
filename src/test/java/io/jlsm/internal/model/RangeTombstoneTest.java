package io.jlsm.internal.model;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RangeTombstoneTest {

    private static ByteKey key(String s) {
        return ByteKey.copyOf(s.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    @DisplayName("Validates fromKey, toKey, ordering, and non-negative sequenceNumber")
    void testValidation() {
        ByteKey a = key("a");
        ByteKey b = key("b");

        assertThatThrownBy(() -> new RangeTombstone(null, b, 1L))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new RangeTombstone(a, null, 1L))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new RangeTombstone(b, a, 1L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RangeTombstone(a, a, 1L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RangeTombstone(a, b, -1L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("covers() and containsKey() enforce half-open [fromKey, toKey) and sequence semantics")
    void testContainsKeyAndCovers() {
        RangeTombstone rt = new RangeTombstone(key("b"), key("e"), 10L);

        assertThat(rt.containsKey(key("a"))).isFalse();
        assertThat(rt.containsKey(key("b"))).isTrue();
        assertThat(rt.containsKey(key("c"))).isTrue();
        assertThat(rt.containsKey(key("e"))).isFalse();
        assertThat(rt.containsKey(key("f"))).isFalse();

        assertThat(rt.covers(key("a"), 5L)).isFalse();
        assertThat(rt.covers(key("b"), 5L)).isTrue();
        assertThat(rt.covers(key("c"), 9L)).isTrue();
        assertThat(rt.covers(key("c"), 10L)).isFalse();
        assertThat(rt.covers(key("e"), 5L)).isFalse();
    }

    @Test
    @DisplayName("InternalRecord factories and RangeDelete equality, toString, and validation edge cases")
    void testInternalRecordAndRangeDeleteEdgeCases() {
        ByteKey k1 = key("k1");
        ByteKey k2 = key("k2");

        assertThatThrownBy(() -> InternalRecord.of(k1, null, RecordKind.RANGE_DELETE, 1L))
                .isInstanceOf(NullPointerException.class);
        assertThat(InternalRecord.of(k1, k2.bytes(), RecordKind.RANGE_DELETE, 1L))
                .isEqualTo(InternalRecord.rangeDelete(k1, k2, 1L));
        assertThat(InternalRecord.of(k1, null, RecordKind.PUT, 1L))
                .isEqualTo(InternalRecord.put(k1, new byte[0], 1L));
        assertThat(InternalRecord.of(k1, new byte[]{1}, RecordKind.PUT, 1L))
                .isEqualTo(InternalRecord.put(k1, new byte[]{1}, 1L));
        assertThat(InternalRecord.of(k1, new byte[]{1}, RecordKind.DELETE, 2L))
                .isEqualTo(InternalRecord.delete(k1, 2L));
        assertThatThrownBy(() -> new InternalRecord.Put(null, new byte[]{1}, 1L))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new InternalRecord.Delete(null, 1L))
                .isInstanceOf(NullPointerException.class);

        InternalRecord.Put putRec = InternalRecord.put(k1, new byte[]{7, 8}, 3L);
        assertThat(putRec.isTombstone()).isFalse();
        assertThat(putRec.equals(putRec)).isTrue();
        assertThat(putRec.equals(null)).isFalse();
        assertThat(putRec.equals("other")).isFalse();
        assertThat(putRec.equals(InternalRecord.put(k2, new byte[]{7, 8}, 3L))).isFalse();
        assertThat(putRec.equals(InternalRecord.put(k1, new byte[]{7, 8}, 4L))).isFalse();
        assertThat(putRec.hashCode()).isEqualTo(InternalRecord.put(k1, new byte[]{7, 8}, 3L).hashCode());
        assertThat(putRec.hashCode()).isNotEqualTo(InternalRecord.put(k2, new byte[]{7, 8}, 3L).hashCode());
        assertThat(putRec.hashCode()).isNotEqualTo(InternalRecord.put(k1, new byte[]{9, 9}, 3L).hashCode());

        InternalRecord.Delete delRec = InternalRecord.delete(k1, 4L);
        assertThat(delRec.equals(delRec)).isTrue();
        assertThat(delRec.equals(null)).isFalse();
        assertThat(delRec.equals(InternalRecord.delete(k2, 4L))).isFalse();
        assertThat(delRec.equals(InternalRecord.delete(k1, 5L))).isFalse();
        assertThat(delRec.hashCode()).isEqualTo(InternalRecord.delete(k1, 4L).hashCode());
        assertThat(delRec.hashCode()).isNotEqualTo(InternalRecord.delete(k2, 4L).hashCode());

        InternalRecord.RangeDelete rd1 = InternalRecord.rangeDelete(k1, k2, 5L);
        InternalRecord.RangeDelete rdSame = new InternalRecord.RangeDelete(k1, k2, 5L);
        assertThat(rd1.isTombstone()).isTrue();
        assertThat(rd1.kind()).isEqualTo(RecordKind.RANGE_DELETE);
        assertThat(rd1.key()).isEqualTo(k1);
        assertThat(rd1.value()).isEqualTo(k2.bytes());
        assertThat(rd1.covers(k1, 4L)).isTrue();
        assertThat(rd1.covers(k1, 5L)).isFalse();
        assertThat(rd1.covers(k2, 4L)).isFalse();
        assertThat(rd1.covers(k1, 6L)).isFalse();
        assertThat(rd1.toRangeTombstone()).isEqualTo(new RangeTombstone(k1, k2, 5L));

        assertThat(rd1).isEqualTo(rd1);
        assertThat(rd1).isEqualTo(rdSame);
        assertThat(rd1.hashCode()).isEqualTo(rdSame.hashCode());
        assertThat(rd1.equals(null)).isFalse();
        assertThat(rd1.equals("str")).isFalse();
        assertThat(rd1.equals(InternalRecord.rangeDelete(key("k0"), k2, 5L))).isFalse();
        assertThat(rd1.equals(InternalRecord.rangeDelete(k1, key("k3"), 5L))).isFalse();
        assertThat(rd1.equals(InternalRecord.rangeDelete(k1, k2, 6L))).isFalse();
        assertThat(rd1.hashCode()).isNotEqualTo(InternalRecord.rangeDelete(key("k0"), k2, 5L).hashCode());
        assertThat(rd1.hashCode()).isNotEqualTo(InternalRecord.rangeDelete(k1, key("k3"), 5L).hashCode());

        assertThatThrownBy(() -> InternalRecord.rangeDelete(null, k2, 1L))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> InternalRecord.rangeDelete(k1, null, 1L))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> InternalRecord.rangeDelete(k2, k1, 1L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> InternalRecord.rangeDelete(k1, k2, -1L))
                .isInstanceOf(IllegalArgumentException.class);
    }
}

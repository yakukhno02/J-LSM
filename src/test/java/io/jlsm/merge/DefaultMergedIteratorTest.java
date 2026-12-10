package io.jlsm.merge;

import io.jlsm.api.StorageException;
import io.jlsm.internal.model.ByteKey;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RangeTombstone;
import io.jlsm.internal.model.RecordCursor;
import io.jlsm.internal.model.RecordKind;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DefaultMergedIteratorTest {

    private static ByteKey key(String s) {
        return ByteKey.copyOf(s.getBytes(StandardCharsets.UTF_8));
    }

    private static byte[] val(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static InternalRecord put(String key, String val, long seq) {
        return new InternalRecord.Put(key(key), val(val), seq);
    }

    private static InternalRecord del(String key, long seq) {
        return new InternalRecord.Delete(key(key), seq);
    }

    @Test
    @DisplayName("Handles null inputs, cursor current/close edge cases, exception suppression, and tie-breaking")
    void testEdgeCasesNullsCloseSuppressionAndTieBreak() throws Exception {
        assertThatThrownBy(() -> new DefaultMergedIterator(null, false)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new DefaultMergedIterator(List.of(), false, null)).isInstanceOf(NullPointerException.class);

        RecordCursor valid = new ListRecordCursor(List.of(put("k", "v1", 5L)));
        java.util.List<RecordCursor> withNull = new java.util.ArrayList<>();
        withNull.add(valid);
        withNull.add(null);
        DefaultMergedIterator iter = new DefaultMergedIterator(withNull, false);
        assertThatThrownBy(iter::current).isInstanceOf(IllegalStateException.class);
        assertThat(iter.advance()).isTrue();
        assertThat(iter.current()).isEqualTo(put("k", "v1", 5L));
        assertThat(iter.advance()).isFalse();
        assertThatThrownBy(iter::current).isInstanceOf(IllegalStateException.class);
        iter.close();
        iter.close(); // idempotent close
        assertThatThrownBy(iter::advance).isInstanceOf(io.jlsm.api.StorageException.class);
        assertThatThrownBy(iter::current).isInstanceOf(IllegalStateException.class);

        // Close suppresses multiple StorageExceptions and RuntimeExceptions
        RecordCursor failStorage1 = failingCloseCursor(new io.jlsm.api.StorageException(io.jlsm.api.ErrorCode.IO, "s1"));
        RecordCursor failStorage2 = failingCloseCursor(new io.jlsm.api.StorageException(io.jlsm.api.ErrorCode.CORRUPTION, "s2"));
        RecordCursor failRuntime1 = failingRuntimeCloseCursor(new IllegalStateException("r1"));
        RecordCursor failRuntime2 = failingRuntimeCloseCursor(new IllegalStateException("r2"));

        DefaultMergedIterator m1 = new DefaultMergedIterator(List.of(failStorage1, failStorage2, failRuntime1), false);
        assertThatThrownBy(m1::close)
                .isInstanceOf(io.jlsm.api.StorageException.class)
                .hasMessageContaining("s1")
                .satisfies(e -> assertThat(e.getSuppressed()).hasSize(2));

        DefaultMergedIterator m2 = new DefaultMergedIterator(List.of(failRuntime1, failRuntime2), false);
        assertThatThrownBy(m2::close)
                .isInstanceOf(io.jlsm.api.StorageException.class)
                .hasMessageContaining("Error closing input cursor")
                .satisfies(e -> assertThat(e.getSuppressed()).hasSize(1));

        // Equal key & equal sequence tie-breaker chooses lower cursor index even when c1 is already in the heap
        RecordCursor c0 = new ListRecordCursor(List.of(put("a", "lead", 10L), put("tie", "first", 10L)));
        RecordCursor c1 = new ListRecordCursor(List.of(put("tie", "second", 10L)));
        try (DefaultMergedIterator tieIter = new DefaultMergedIterator(List.of(c0, c1), false)) {
            assertThat(tieIter.advance()).isTrue();
            assertThat(tieIter.current().key()).isEqualTo(key("a"));
            assertThat(tieIter.advance()).isTrue();
            assertThat(new String(tieIter.current().value(), StandardCharsets.UTF_8)).isEqualTo("first");
            assertThat(tieIter.advance()).isFalse();
        }
        RecordCursor c1b = new ListRecordCursor(List.of(put("a", "lead", 10L), put("tie", "second", 10L)));
        RecordCursor c0b = new ListRecordCursor(List.of(put("tie", "first", 10L)));
        try (DefaultMergedIterator tieIterRev = new DefaultMergedIterator(List.of(c1b, c0b), false)) {
            assertThat(tieIterRev.advance()).isTrue();
            assertThat(tieIterRev.current().key()).isEqualTo(key("a"));
            assertThat(tieIterRev.advance()).isTrue();
            assertThat(new String(tieIterRev.current().value(), StandardCharsets.UTF_8)).isEqualTo("second");
            assertThat(tieIterRev.advance()).isFalse();
        }
    }

    private static RecordCursor failingCloseCursor(io.jlsm.api.StorageException ex) {
        return new RecordCursor() {
            @Override public boolean advance() { return false; }
            @Override public InternalRecord current() { throw new IllegalStateException(); }
            @Override public void close() throws io.jlsm.api.StorageException { throw ex; }
        };
    }

    private static RecordCursor failingRuntimeCloseCursor(RuntimeException ex) {
        return new RecordCursor() {
            @Override public boolean advance() { return false; }
            @Override public InternalRecord current() { throw new IllegalStateException(); }
            @Override public void close() { throw ex; }
        };
    }

    @Test
    @DisplayName("Merges multiple cursors in lexicographical key order and deduplicates identical keys")
    void testMergeAndDeduplicate() throws Exception {
        // Stream 1: (apple, 10), (cherry, 5)
        List<InternalRecord> s1 = List.of(
                put("apple", "val1", 10L),
                put("cherry", "val3", 5L)
        );
        // Stream 2: (apple, 20), (banana, 15)  -> (apple, 20) should win over (apple, 10)
        List<InternalRecord> s2 = List.of(
                put("apple", "val1-updated", 20L),
                put("banana", "val2", 15L)
        );

        RecordCursor c1 = new ListRecordCursor(s1);
        RecordCursor c2 = new ListRecordCursor(s2);

        try (DefaultMergedIterator iter = new DefaultMergedIterator(List.of(c1, c2), false)) {
            List<InternalRecord> merged = new ArrayList<>();
            while (iter.advance()) {
                merged.add(iter.current());
            }

            assertThat(merged).hasSize(3);

            // 1. apple with seq 20
            assertThat(merged.getFirst().key()).isEqualTo(key("apple"));
            assertThat(merged.get(0).sequence()).isEqualTo(20L);
            assertThat(merged.get(0).value()).isEqualTo(val("val1-updated"));

            // 2. banana with seq 15
            assertThat(merged.get(1).key()).isEqualTo(key("banana"));
            assertThat(merged.get(1).sequence()).isEqualTo(15L);

            // 3. cherry with seq 5
            assertThat(merged.get(2).key()).isEqualTo(key("cherry"));
            assertThat(merged.get(2).sequence()).isEqualTo(5L);
        }
    }

    @Test
    @DisplayName("Filters out tombstones when retainTombstones = false")
    void testFilterTombstones() throws Exception {
        // Stream 1: (alpha, 10, PUT), (beta, 30, DELETE)
        List<InternalRecord> s1 = List.of(
                put("alpha", "v1", 10L),
                del("beta", 30L)
        );
        // Stream 2: (alpha, 20, DELETE) -> alpha should be deleted and skipped
        List<InternalRecord> s2 = List.of(
                del("alpha", 20L)
        );

        RecordCursor c1 = new ListRecordCursor(s1);
        RecordCursor c2 = new ListRecordCursor(s2);

        try (DefaultMergedIterator iter = new DefaultMergedIterator(List.of(c1, c2), false)) {
            List<InternalRecord> records = new ArrayList<>();
            while (iter.advance()) {
                records.add(iter.current());
            }

            // Both alpha (deleted by seq 20) and beta (deleted by seq 30) are tombstones -> 0 records
            assertThat(records).isEmpty();
        }
    }

    @Test
    @DisplayName("Retains tombstones when retainTombstones = true")
    void testRetainTombstones() throws Exception {
        List<InternalRecord> s1 = List.of(put("alpha", "v1", 10L));
        List<InternalRecord> s2 = List.of(del("alpha", 20L));

        RecordCursor c1 = new ListRecordCursor(s1);
        RecordCursor c2 = new ListRecordCursor(s2);

        try (DefaultMergedIterator iter = new DefaultMergedIterator(List.of(c1, c2), true)) {
            List<InternalRecord> records = new ArrayList<>();
            while (iter.advance()) {
                records.add(iter.current());
            }

            assertThat(records).hasSize(1);
            assertThat(records.getFirst().kind()).isEqualTo(RecordKind.DELETE);
            assertThat(records.getFirst().sequence()).isEqualTo(20L);
        }
    }

    @Test
    @DisplayName("Handles empty inputs gracefully")
    void testEmptyInputs() throws Exception {
        try (DefaultMergedIterator iter = new DefaultMergedIterator(List.of(), false)) {
            assertThat(iter.advance()).isFalse();
            assertThatThrownBy(iter::current).isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    @DisplayName("Throws on operations after close")
    void testCloseBehavior() throws Exception {
        RecordCursor c = new ListRecordCursor(List.of(put("k", "v", 1L)));
        DefaultMergedIterator iter = new DefaultMergedIterator(List.of(c), false);
        iter.close();

        assertThatThrownBy(iter::advance).isInstanceOf(StorageException.class);
        assertThatThrownBy(iter::current).isInstanceOf(IllegalStateException.class);
    }

    @Test
    @DisplayName("Range tombstone shadows older point records in DefaultMergedIterator")
    void testRangeTombstoneShadowsInMergedIterator() throws Exception {
        RecordCursor c1 = new ListRecordCursor(List.of(
                put("b", "val-b", 5L),
                put("m", "val-m", 5L),
                put("z", "val-z", 5L)
        ));

        RangeTombstone rt = new RangeTombstone(key("c"), key("p"), 10L);

        try (DefaultMergedIterator iter = new DefaultMergedIterator(List.of(c1), false, List.of(rt))) {
            List<InternalRecord> records = new ArrayList<>();
            while (iter.advance()) {
                records.add(iter.current());
            }

            assertThat(records).hasSize(2);
            assertThat(records.get(0).key()).isEqualTo(key("b"));
            assertThat(records.get(1).key()).isEqualTo(key("z"));
        }
    }

    @Test
    @DisplayName("Range tombstone does not shadow records with higher sequence")
    void testRangeTombstoneDoesNotShadowNewerRecord() throws Exception {
        RecordCursor c1 = new ListRecordCursor(List.of(
                put("m", "val-m-new", 15L)
        ));

        RangeTombstone rt = new RangeTombstone(key("c"), key("p"), 10L);

        try (DefaultMergedIterator iter = new DefaultMergedIterator(List.of(c1), false, List.of(rt))) {
            List<InternalRecord> records = new ArrayList<>();
            while (iter.advance()) {
                records.add(iter.current());
            }

            assertThat(records).hasSize(1);
            assertThat(records.getFirst().key()).isEqualTo(key("m"));
        }
    }

    @Test
    @DisplayName("Dynamic range delete in stream shadows subsequent older records in stream")
    void testDynamicRangeDeleteInStream() throws Exception {
        InternalRecord.RangeDelete rd = new InternalRecord.RangeDelete(key("c"), key("p"), 10L);
        InternalRecord p1 = put("m", "val-m", 5L);

        RecordCursor c1 = new ListRecordCursor(List.of(rd, p1));

        try (DefaultMergedIterator iter = new DefaultMergedIterator(List.of(c1), false)) {
            List<InternalRecord> records = new ArrayList<>();
            while (iter.advance()) {
                records.add(iter.current());
            }

            assertThat(records).isEmpty();
        }
    }

    @Test
    @DisplayName("Preserves older RangeDelete sharing fromKey with newer Put/RangeDelete during deduplication")
    void testDeduplicationPreservesSameFromKeyRangeDelete() throws Exception {
        // 1. Put("a"@10) + older RangeDelete("a".."z"@5) + Put("b"@2): RangeDelete must still shadow "b" when retainTombstones=false
        RecordCursor newer = new ListRecordCursor(List.of(put("a", "va", 10L)));
        RecordCursor older = new ListRecordCursor(List.of(
                new InternalRecord.RangeDelete(key("a"), key("z"), 5L),
                put("b", "vb", 2L)
        ));
        try (DefaultMergedIterator iter = new DefaultMergedIterator(List.of(newer, older), false)) {
            List<InternalRecord> out = new ArrayList<>();
            while (iter.advance()) {
                out.add(iter.current());
            }
            assertThat(out).containsExactly(put("a", "va", 10L));
        }

        // 2. When retainTombstones=true, Put("a"@10) AND non-subsumed RangeDelete("a".."z"@5) must BOTH emit
        RecordCursor newerMinor = new ListRecordCursor(List.of(put("a", "va", 10L)));
        RecordCursor olderMinor = new ListRecordCursor(List.of(
                new InternalRecord.RangeDelete(key("a"), key("z"), 5L),
                put("b", "vb", 2L)
        ));
        try (DefaultMergedIterator iter = new DefaultMergedIterator(List.of(newerMinor, olderMinor), true)) {
            List<InternalRecord> out = new ArrayList<>();
            while (iter.advance()) {
                out.add(iter.current());
            }
            assertThat(out).containsExactly(
                    put("a", "va", 10L),
                    new InternalRecord.RangeDelete(key("a"), key("z"), 5L)
            );
        }

        // 2b. When shadowed winner is skipped while a duplicate RangeDelete was deferred, deferred RangeDelete still emits immediately
        RecordCursor shadowedPut = new ListRecordCursor(List.of(put("a", "va", 10L)));
        RecordCursor dupRd = new ListRecordCursor(List.of(new InternalRecord.RangeDelete(key("a"), key("b"), 25L)));
        try (DefaultMergedIterator iter = new DefaultMergedIterator(
                List.of(shadowedPut, dupRd), true, List.of(new RangeTombstone(key("a"), key("z"), 20L)))) {
            List<InternalRecord> out = new ArrayList<>();
            while (iter.advance()) {
                out.add(iter.current());
            }
            assertThat(out).containsExactly(new InternalRecord.RangeDelete(key("a"), key("b"), 25L));
        }

        // 3. Exact same fromKey subsumption ["a".."z")@20 subsumes ["a".."y")@10, while partial overlap is retained
        RecordCursor top = new ListRecordCursor(List.of(
                new InternalRecord.RangeDelete(key("0"), key("d"), 20L),
                put("a", "va", 15L),
                new InternalRecord.RangeDelete(key("a"), key("z"), 18L)
        ));
        RecordCursor wider = new ListRecordCursor(List.of(
                new InternalRecord.RangeDelete(key("a"), key("y"), 10L), // exact fromKey match subsumed by ["a".."z"@18)
                new InternalRecord.RangeDelete(key("a"), key("c"), 3L),  // subsumed by ["0".."d"@20)
                new InternalRecord.RangeDelete(key("m"), key("z"), 25L)
        ));
        RecordCursor narrower = new ListRecordCursor(List.of(
                new InternalRecord.RangeDelete(key("0"), key("e"), 5L),   // NOT subsumed (ends after "d")
                new InternalRecord.RangeDelete(key("a"), key("d"), 10L),  // subsumed by ["0".."d"@20)
                new InternalRecord.RangeDelete(key("a"), key("z"), 10L)   // NOT subsumed by ["b".."z"@30) if checked, wait: ["a".."z"@18) subsumes this
        ));
        try (DefaultMergedIterator iter = new DefaultMergedIterator(List.of(top, wider, narrower), true)) {
            List<InternalRecord> out = new ArrayList<>();
            while (iter.advance()) {
                out.add(iter.current());
            }
            assertThat(out).containsExactly(
                    new InternalRecord.RangeDelete(key("0"), key("d"), 20L),
                    new InternalRecord.RangeDelete(key("0"), key("e"), 5L),
                    new InternalRecord.RangeDelete(key("a"), key("z"), 18L),
                    new InternalRecord.RangeDelete(key("m"), key("z"), 25L)
            );
        }
    }

    @Test
    @DisplayName("Unsorted initial range tombstones are sorted and respect exact [fromKey, toKey) sweep-line bounds")
    void testUnsortedRangeTombstonesAndExactWindowBoundaries() throws Exception {
        RecordCursor recs = new ListRecordCursor(List.of(
                put("b", "vb", 5L),
                put("d", "vd", 5L),
                put("m", "vm", 5L),
                put("p", "vp", 5L)
        ));
        // Unsorted order: ["m".."p") before ["b".."d") and completely skipped ["a".."b")
        List<RangeTombstone> unsorted = List.of(
                new RangeTombstone(key("m"), key("p"), 10L),
                new RangeTombstone(key("a"), key("b"), 10L),
                new RangeTombstone(key("b"), key("d"), 10L)
        );
        try (DefaultMergedIterator iter = new DefaultMergedIterator(List.of(recs), false, unsorted)) {
            List<String> keys = new ArrayList<>();
            while (iter.advance()) {
                keys.add(new String(iter.current().key().bytes(), StandardCharsets.UTF_8));
            }
            // "b" == fromKey is shadowed, "m" == fromKey is shadowed; "d" == toKey & "p" == toKey survive
            assertThat(keys).containsExactly("d", "p");
        }
    }

    @Test
    @DisplayName("Cluster F: sweep-line RangeTombstone window handles many disjoint ranges and evicts passed intervals cleanly")
    void testSweepLineRangeTombstoneWindow() throws Exception {
        List<InternalRecord> recs = new ArrayList<>();
        for (int i = 0; i < 200; i++) {
            recs.add(put(String.format("k-%04d", i), "v-" + i, 5L));
        }

        // Pre-existing initial tombstones: one entirely before all keys, several disjoint slices, one after
        List<RangeTombstone> initial = List.of(
                new RangeTombstone(key("000"), key("111"), 10L),
                new RangeTombstone(key("k-0010"), key("k-0020"), 10L),
                new RangeTombstone(key("k-0100"), key("k-0110"), 10L),
                new RangeTombstone(key("z-000"), key("z-999"), 10L)
        );
        // Dynamic stream includes an overlapping wider delete covering [k-0050, k-0060)
        List<InternalRecord> dyn = List.of(
                new InternalRecord.RangeDelete(key("k-0050"), key("k-0060"), 10L)
        );

        try (DefaultMergedIterator iter = new DefaultMergedIterator(
                List.of(new ListRecordCursor(recs), new ListRecordCursor(dyn)), false, initial)) {
            List<String> surviving = new ArrayList<>();
            while (iter.advance()) {
                surviving.add(new String(iter.current().key().bytes(), StandardCharsets.UTF_8));
            }
            // 200 - 10 ([10..20)) - 10 ([50..60)) - 10 ([100..110)) = 170 surviving keys
            assertThat(surviving).hasSize(170);
            assertThat(surviving).doesNotContain("k-0010", "k-0019", "k-0050", "k-0059", "k-0100", "k-0109");
            assertThat(surviving).contains("k-0009", "k-0020", "k-0049", "k-0060", "k-0099", "k-0110");
        }
    }

    private static final class ListRecordCursor implements RecordCursor {
        private final List<InternalRecord> records;
        private int index = -1;

        ListRecordCursor(List<InternalRecord> records) {
            this.records = records;
        }

        @Override
        public boolean advance() {
            index++;
            return index < records.size();
        }

        @Override
        public InternalRecord current() {
            return records.get(index);
        }

        @Override
        public void close() {
        }
    }
}
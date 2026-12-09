package io.jlsm.mem;

import io.jlsm.api.StorageException;
import io.jlsm.internal.model.ByteKey;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RecordCursor;
import io.jlsm.internal.model.RecordKind;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DefaultMemTableTest {

    private static ByteKey key(String s) {
        return ByteKey.copyOf(s.getBytes(StandardCharsets.UTF_8));
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static InternalRecord putRecord(String k, String v, long seq) {
        return InternalRecord.of(key(k), bytes(v), RecordKind.PUT, seq);
    }

    private static InternalRecord deleteRecord(String k, long seq) {
        return InternalRecord.of(key(k), null, RecordKind.DELETE, seq);
    }

    @Test
    @DisplayName("Covers MemTable deleteRange delegation and clear()/maxSequence boundary behavior")
    void testMemTableDefaultMethodsAndClearAndBounds() throws StorageException {
        java.util.List<InternalRecord> inserted = new java.util.ArrayList<>();
        MemTable minimal = new MemTable() {
            @Override public long insert(ByteKey key, InternalRecord record) { inserted.add(record); return 1L; }
            @Override public Optional<InternalRecord> get(ByteKey key) { return Optional.of(putRecord("k", "v", 1L)); }
            @Override public Optional<InternalRecord> get(ByteKey key, long maxSequence) { return get(key); }
            @Override public RecordCursor scan(ByteKey fromKey, ByteKey toKey) { return new DefaultMemTable().scan(fromKey, toKey); }
            @Override public RecordCursor scan(ByteKey fromKey, ByteKey toKey, long maxSequence) { return scan(fromKey, toKey); }
            @Override public List<InternalRecord.RangeDelete> rangeTombstones() { return List.of(); }
            @Override public long byteSize() { return 0; }
            @Override public boolean isEmpty() { return true; }
            @Override public void clear() {}
            @Override public void attachWalId(long walId) {}
            @Override public java.util.Set<Long> attachedWalIds() { return java.util.Set.of(); }
        };
        assertThat(minimal.get(key("k"), 5L)).contains(putRecord("k", "v", 1L));
        try (RecordCursor c = minimal.scan(null, null, 5L)) {
            assertThat(c.advance()).isFalse();
        }
        assertThat(minimal.deleteRange(key("a"), key("z"), 3L)).isEqualTo(1L);
        assertThat(minimal.insert(key("x"), putRecord("x", "v", 4L), 0L)).isEqualTo(1L);
        assertThat(minimal.pruneHistory(new long[0])).isZero();
        assertThat(minimal.recomputeByteSize()).isZero();
        assertThat(inserted).hasSize(2);
        assertThat(minimal.rangeTombstones()).isEmpty();

        DefaultMemTable mt = new DefaultMemTable();
        assertThat(mt.insert(key("k1"), putRecord("k1", "v1", 5L))).isGreaterThan(0L);
        mt.insert(key("k2"), putRecord("k2", "v2", 6L));
        mt.deleteRange(key("b"), key("d"), 7L);
        mt.attachWalId(10L);
        assertThat(mt.get(key("k1"), 5L)).isPresent();
        assertThat(mt.get(key("k1"), 4L)).isEmpty();
        // scan boundary [k1, k2) includes k1, excludes k2
        try (RecordCursor sc = mt.scan(key("k1"), key("k2"), 6L)) {
            assertThat(sc.advance()).isTrue();
            assertThat(sc.current().key()).isEqualTo(key("k1"));
            assertThat(sc.advance()).isFalse();
        }
        assertThat(mt.rangeTombstones()).hasSize(1);
        assertThat(mt.attachedWalIds()).containsExactly(10L);

        mt.clear();
        assertThat(mt.isEmpty()).isTrue();
        assertThat(mt.byteSize()).isZero();
        assertThat(mt.rangeTombstones()).isEmpty();
        assertThat(mt.attachedWalIds()).isEmpty();
    }

    @Test
    @DisplayName("Empty MemTable reports correct initial state")
    void testEmptyState() throws StorageException {
        DefaultMemTable memTable = new DefaultMemTable();
        assertThat(memTable.isEmpty()).isTrue();
        assertThat(memTable.byteSize()).isZero();
        assertThat(memTable.get(key("absent"))).isEmpty();

        try (RecordCursor cursor = memTable.scan(null, null)) {
            assertThat(cursor.advance()).isFalse();
            assertThatThrownBy(cursor::current).isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    @DisplayName("Insert and point get operations return latest value")
    void testInsertAndGet() {
        DefaultMemTable memTable = new DefaultMemTable();
        InternalRecord rec1 = putRecord("keyA", "val1", 1L);
        memTable.insert(key("keyA"), rec1);

        assertThat(memTable.isEmpty()).isFalse();
        Optional<InternalRecord> fetched = memTable.get(key("keyA"));
        assertThat(fetched).isPresent().contains(rec1);

        // Overwrite with newer version
        InternalRecord rec2 = putRecord("keyA", "val2", 2L);
        memTable.insert(key("keyA"), rec2);

        Optional<InternalRecord> fetched2 = memTable.get(key("keyA"));
        assertThat(fetched2).isPresent().contains(rec2);
    }

    @Test
    @DisplayName("Byte size tracks live entries, retained snapshot history, history pruning, and non-retained overwrites accurately")
    void testByteSizeTracking() {
        DefaultMemTable memTable = new DefaultMemTable();
        ByteKey k = key("key1"); // length = 4
        byte[] v1 = bytes("value1"); // length = 6 -> 32 + 4 + 6 = 42
        InternalRecord rec1 = InternalRecord.of(k, v1, RecordKind.PUT, 1L);

        long delta1 = memTable.insert(k, rec1);
        assertThat(delta1).isEqualTo(42L);
        assertThat(memTable.byteSize()).isEqualTo(42L);
        assertThat(memTable.recomputeByteSize()).isEqualTo(42L);

        // Default 2-arg insert retains rec1 in historyMap while installing rec2 (32 + 4 + 11 = 47)
        byte[] v2 = bytes("valueLonger"); // length = 11
        InternalRecord rec2 = InternalRecord.of(k, v2, RecordKind.PUT, 2L);
        long delta2 = memTable.insert(k, rec2);
        assertThat(delta2).isEqualTo(47L);
        assertThat(memTable.byteSize()).isEqualTo(42L + 47L);
        assertThat(memTable.recomputeByteSize()).isEqualTo(memTable.byteSize());

        // Overwrite with tombstone (32 + 4 + 0 = 36) retains rec2 (47) in historyMap
        InternalRecord tombstone = deleteRecord("key1", 3L);
        long delta3 = memTable.insert(k, tombstone);
        assertThat(delta3).isEqualTo(36L);
        assertThat(memTable.byteSize()).isEqualTo(42L + 47L + 36L);
        assertThat(memTable.recomputeByteSize()).isEqualTo(memTable.byteSize());

        // Pruning while snapshot at seq 2 is open discards rec1 (42) and keeps rec2 (47)
        long freedForSnap2 = memTable.pruneHistory(new long[]{2L});
        assertThat(freedForSnap2).isEqualTo(42L);
        assertThat(memTable.byteSize()).isEqualTo(47L + 36L);
        assertThat(memTable.recomputeByteSize()).isEqualTo(memTable.byteSize());
        assertThat(memTable.get(k, 2L)).contains(rec2);

        // Pruning with no open snapshots discards remaining history (47) leaving only live tombstone (36)
        long freedAll = memTable.pruneHistory(new long[0]);
        assertThat(freedAll).isEqualTo(47L);
        assertThat(memTable.byteSize()).isEqualTo(36L);
        assertThat(memTable.recomputeByteSize()).isEqualTo(36L);

        // Non-retained overwrite (maxOpenSnapshotSequence = Long.MIN_VALUE) replaces live size without growing history
        byte[] v4 = bytes("finalValue"); // length = 10 -> 32 + 4 + 10 = 46
        long delta4 = memTable.insert(k, InternalRecord.of(k, v4, RecordKind.PUT, 4L), Long.MIN_VALUE);
        assertThat(delta4).isEqualTo(10L);
        assertThat(memTable.byteSize()).isEqualTo(46L);
        assertThat(memTable.recomputeByteSize()).isEqualTo(46L);

        // Clear resets everything
        memTable.clear();
        assertThat(memTable.isEmpty()).isTrue();
        assertThat(memTable.byteSize()).isZero();
        assertThat(memTable.recomputeByteSize()).isZero();
    }

    @Test
    @DisplayName("Scan iterates in unsigned lexicographical key order")
    void testScanFullRange() throws StorageException {
        DefaultMemTable memTable = new DefaultMemTable();
        memTable.insert(key("b"), putRecord("b", "vb", 1L));
        memTable.insert(key("a"), putRecord("a", "va", 2L));
        memTable.insert(key("c"), putRecord("c", "vc", 3L));

        List<String> keys = new ArrayList<>();
        try (RecordCursor cursor = memTable.scan(null, null)) {
            while (cursor.advance()) {
                keys.add(new String(cursor.current().key().bytes(), StandardCharsets.UTF_8));
            }
        }

        assertThat(keys).containsExactly("a", "b", "c");
    }

    @Test
    @DisplayName("Bounded scans [fromKey, toKey) enforce correct bounds")
    void testScanBoundedRange() throws StorageException {
        DefaultMemTable memTable = new DefaultMemTable();
        memTable.insert(key("10"), putRecord("10", "v10", 1L));
        memTable.insert(key("20"), putRecord("20", "v20", 2L));
        memTable.insert(key("30"), putRecord("30", "v30", 3L));
        memTable.insert(key("40"), putRecord("40", "v40", 4L));

        // [20, 40) should contain 20, 30
        List<String> keys = new ArrayList<>();
        try (RecordCursor cursor = memTable.scan(key("20"), key("40"))) {
            while (cursor.advance()) {
                keys.add(new String(cursor.current().key().bytes(), StandardCharsets.UTF_8));
            }
        }
        assertThat(keys).containsExactly("20", "30");

        // headMap: null to 30 -> 10, 20
        keys.clear();
        try (RecordCursor cursor = memTable.scan(null, key("30"))) {
            while (cursor.advance()) {
                keys.add(new String(cursor.current().key().bytes(), StandardCharsets.UTF_8));
            }
        }
        assertThat(keys).containsExactly("10", "20");

        // tailMap: 30 to null -> 30, 40
        keys.clear();
        try (RecordCursor cursor = memTable.scan(key("30"), null)) {
            while (cursor.advance()) {
                keys.add(new String(cursor.current().key().bytes(), StandardCharsets.UTF_8));
            }
        }
        assertThat(keys).containsExactly("30", "40");

        // inverted range fromKey > toKey -> empty
        try (RecordCursor cursor = memTable.scan(key("40"), key("10"))) {
            assertThat(cursor.advance()).isFalse();
            assertThatThrownBy(cursor::current).isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    @DisplayName("RecordCursor contract: current before advance, advance after EOF, and close")
    void testCursorContract() throws StorageException {
        DefaultMemTable memTable = new DefaultMemTable();
        memTable.insert(key("k1"), putRecord("k1", "v1", 1L));

        RecordCursor cursor = memTable.scan(null, null);
        assertThatThrownBy(cursor::current)
                .isInstanceOf(IllegalStateException.class);

        assertThat(cursor.advance()).isTrue();
        assertThat(cursor.current().key()).isEqualTo(key("k1"));

        assertThat(cursor.advance()).isFalse();
        assertThatThrownBy(cursor::current)
                .isInstanceOf(IllegalStateException.class);

        cursor.close();
        assertThat(cursor.advance()).isFalse();
        assertThatThrownBy(cursor::current)
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    @DisplayName("Null safety validation on arguments")
    void testNullValidation() {
        DefaultMemTable memTable = new DefaultMemTable();

        assertThatThrownBy(() -> memTable.insert(null, putRecord("a", "b", 1L)))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> memTable.insert(key("a"), null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> memTable.get(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    @DisplayName("Concurrent insertions maintain data consistency")
    void testConcurrentInserts() throws InterruptedException, StorageException {
        DefaultMemTable memTable = new DefaultMemTable();
        int threads = 4;
        int perThread = 250;
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        CountDownLatch latch = new CountDownLatch(threads);
        CyclicBarrier startBarrier = new CyclicBarrier(threads);

        for (int t = 0; t < threads; t++) {
            final int threadId = t;
            executor.submit(() -> {
                try {
                    startBarrier.await();
                    for (int i = 0; i < perThread; i++) {
                        String k = String.format("key_%02d_%04d", threadId, i);
                        memTable.insert(key(k), putRecord(k, "val", i));
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await();
        executor.shutdown();

        assertThat(memTable.byteSize()).isGreaterThan(0L);
        assertThat(memTable.byteSize()).isEqualTo(memTable.recomputeByteSize());

        int count = 0;
        try (RecordCursor cursor = memTable.scan(null, null)) {
            while (cursor.advance()) {
                count++;
            }
        }
        assertThat(count).isEqualTo(threads * perThread);
    }

    @Test
    @DisplayName("Historical get and scan with maxSequence isolation in MemTable")
    void testHistoricalGetAndScan() throws StorageException {
        DefaultMemTable memTable = new DefaultMemTable();
        ByteKey kA = key("keyA");
        ByteKey kB = key("keyB");

        memTable.insert(kA, putRecord("keyA", "v1", 10L));
        memTable.insert(kB, putRecord("keyB", "v1", 15L));

        // Update keyA at seq 20
        memTable.insert(kA, putRecord("keyA", "v2", 20L));
        // Delete keyB at seq 25
        memTable.insert(kB, deleteRecord("keyB", 25L));
        // Insert keyC at seq 30
        memTable.insert(key("keyC"), putRecord("keyC", "v1", 30L));

        // Read at seq 5: nothing existed
        assertThat(memTable.get(kA, 5L)).isEmpty();
        assertThat(memTable.get(kB, 5L)).isEmpty();

        // Read at seq 12: keyA is v1, keyB does not exist yet
        assertThat(memTable.get(kA, 12L)).isPresent().contains(putRecord("keyA", "v1", 10L));
        assertThat(memTable.get(kB, 12L)).isEmpty();

        // Read at seq 18: keyA is v1, keyB is v1
        assertThat(memTable.get(kA, 18L)).isPresent().contains(putRecord("keyA", "v1", 10L));
        assertThat(memTable.get(kB, 18L)).isPresent().contains(putRecord("keyB", "v1", 15L));

        // Read at seq 22: keyA is v2, keyB is v1
        assertThat(memTable.get(kA, 22L)).isPresent().contains(putRecord("keyA", "v2", 20L));
        assertThat(memTable.get(kB, 22L)).isPresent().contains(putRecord("keyB", "v1", 15L));

        // Read at seq 28: keyA is v2, keyB is tombstone
        assertThat(memTable.get(kA, 28L)).isPresent().contains(putRecord("keyA", "v2", 20L));
        Optional<InternalRecord> bAt28 = memTable.get(kB, 28L);
        assertThat(bAt28).isPresent();
        assertThat(bAt28.get().isTombstone()).isTrue();

        // Scan at seq 18: only keyA and keyB with v1 should be emitted
        List<String> scan18 = new ArrayList<>();
        try (RecordCursor cursor = memTable.scan(null, null, 18L)) {
            while (cursor.advance()) {
                scan18.add(new String(cursor.current().key().bytes(), StandardCharsets.UTF_8)
                        + "=" + new String(cursor.current().value(), StandardCharsets.UTF_8));
            }
        }
        assertThat(scan18).containsExactly("keyA=v1", "keyB=v1");

        // Scan at seq 35: keyA=v2, keyB is tombstone, keyC=v1
        List<String> scan35 = new ArrayList<>();
        try (RecordCursor cursor = memTable.scan(null, null, 35L)) {
            while (cursor.advance()) {
                InternalRecord rec = cursor.current();
                scan35.add(new String(rec.key().bytes(), StandardCharsets.UTF_8)
                        + (rec.isTombstone() ? "=tombstone" : "=" + new String(rec.value(), StandardCharsets.UTF_8)));
            }
        }
        assertThat(scan35).containsExactly("keyA=v2", "keyB=tombstone", "keyC=v1");

        // Same-key Put + RangeDelete ordering, empty slice [k, k), and direct equal seq tie in streaming cursor
        DefaultMemTable mtRange = new DefaultMemTable();
        mtRange.insert(key("a"), putRecord("a", "va", 10L));
        mtRange.deleteRange(key("a"), key("z"), 5L);
        mtRange.deleteRange(key("m"), key("z"), 20L);
        mtRange.insert(key("m"), putRecord("m", "vm", 12L));

        try (RecordCursor emptySlice = mtRange.scan(key("a"), key("a"))) {
            assertThat(emptySlice.advance()).isFalse();
        }
        List<InternalRecord> streamed = new ArrayList<>();
        try (RecordCursor sc = mtRange.scan(null, null)) {
            while (sc.advance()) {
                streamed.add(sc.current());
            }
        }
        // "a" has Put@10 then RangeDelete@5; "m" is covered by RangeDelete@20 (so RangeDelete@20 precedes tombstoned "m"@20)
        assertThat(streamed.get(0)).isEqualTo(putRecord("a", "va", 10L));
        assertThat(streamed.get(1).kind()).isEqualTo(RecordKind.RANGE_DELETE);
        assertThat(streamed.get(1).sequence()).isEqualTo(5L);
        assertThat(streamed.get(2).key()).isEqualTo(key("m"));
        assertThat(streamed.get(2).sequence()).isEqualTo(20L);
    }
}

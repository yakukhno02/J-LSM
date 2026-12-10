package io.jlsm.sst;

import io.jlsm.api.ErrorCode;
import io.jlsm.api.StorageException;
import io.jlsm.internal.io.StandardStorageIO;
import io.jlsm.internal.model.ByteKey;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RangeTombstone;
import io.jlsm.internal.model.RecordCursor;
import io.jlsm.internal.model.RecordKind;
import io.jlsm.manifest.TableMeta;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DefaultDiskStorageReaderTest {

    @TempDir
    Path tempDir;

    private StandardStorageIO storageIO;
    private DefaultSSTableFlusher flusher;
    private DefaultDiskStorageReader reader;

    @BeforeEach
    void setUp() {
        storageIO = new StandardStorageIO();
        flusher = new DefaultSSTableFlusher(tempDir, storageIO);
        reader = new DefaultDiskStorageReader();
    }

    private static InternalRecord put(String key, String val, long seq) {
        return InternalRecord.of(
                ByteKey.copyOf(key.getBytes(StandardCharsets.UTF_8)),
                val.getBytes(StandardCharsets.UTF_8),
                RecordKind.PUT,
                seq
        );
    }

    private static InternalRecord del(String key, long seq) {
        return InternalRecord.of(
                ByteKey.copyOf(key.getBytes(StandardCharsets.UTF_8)),
                null,
                RecordKind.DELETE,
                seq
        );
    }

    private static ByteKey key(String str) {
        return ByteKey.copyOf(str.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    @DisplayName("Covers DiskStorageReader maxSequence overloads and boundary pruning")
    void testDiskStorageReaderDefaultOverloads() throws Exception {
        ByteKey k = key("a");
        DiskStorageReader delegate = new DiskStorageReader() {
            @Override public Optional<InternalRecord> search(List<TableHandle> tables, ByteKey key) {
                return Optional.of(put("a", "v", 5L));
            }
            @Override public Optional<InternalRecord> search(List<TableHandle> tables, ByteKey key, long maxSequence) {
                return search(tables, key);
            }
            @Override public RecordCursor scanDisk(List<TableHandle> tables, ByteKey fromKey, ByteKey toKey) {
                return new RecordCursor() {
                    @Override public boolean advance() { return false; }
                    @Override public InternalRecord current() { throw new IllegalStateException(); }
                    @Override public void close() {}
                };
            }
            @Override public RecordCursor scanDisk(List<TableHandle> tables, ByteKey fromKey, ByteKey toKey, long maxSequence) {
                return scanDisk(tables, fromKey, toKey);
            }
        };
        assertThat(delegate.search(List.of(), k, 100L)).isPresent();
        try (RecordCursor c = delegate.scanDisk(List.of(), k, key("z"), 100L)) {
            assertThat(c.advance()).isFalse();
        }

        // Exact sequence boundaries across multiple tables & range tombstones
        DefaultDiskStorageReader reader = new DefaultDiskStorageReader();
        StandardStorageIO io = new StandardStorageIO();
        DefaultSSTableFlusher flusher = new DefaultSSTableFlusher(tempDir, io);

        TableMeta mOld = flusher.build(901L, new ListCursor(List.of(
                put("k1", "old-v", 10L),
                put("k2", "old-k2", 12L)
        )));
        TableMeta mNew = flusher.build(902L, new ListCursor(List.of(
                InternalRecord.rangeDelete(key("k0"), key("k3"), 15L),
                put("k1", "new-v", 20L)
        )));

        try (DefaultTableHandle hOld = DefaultTableHandle.open(io, flusher.sstPath(901L), mOld);
             DefaultTableHandle hNew = DefaultTableHandle.open(io, flusher.sstPath(902L), mNew)) {
            List<TableHandle> tables = List.of(hOld, hNew);
            // minSequence == 15 on hNew -> maxSeq=14 skips hNew completely; maxSeq=15 includes range delete!
            assertThat(reader.search(tables, key("k1"), 14L)).contains(put("k1", "old-v", 10L));
            assertThat(reader.search(tables, key("k1"), 15L))
                    .isPresent()
                    .hasValueSatisfying(rec -> assertThat(rec.isTombstone()).isTrue());
            // k2@12 is covered by rt@15, whereas at maxSeq=12 rt@15 is excluded -> visible:
            assertThat(reader.search(tables, key("k2"), 12L)).contains(put("k2", "old-k2", 12L));
            assertThat(reader.search(tables, key("k1"), 20L)).contains(put("k1", "new-v", 20L));
            // Best seq >= hOld.maxSequence (20 >= 12) skips hOld cleanly even when table order is [hNew, hOld]
            assertThat(reader.search(List.of(hNew, hOld), key("k1"), 20L)).contains(put("k1", "new-v", 20L));

            // scanDisk exact maxSequence boundary: minSeq=15 skipped at maxSeq=14, included at maxSeq=15
            try (RecordCursor c14 = reader.scanDisk(tables, null, null, 14L)) {
                assertThat(c14.advance()).isTrue();
                assertThat(c14.current().key()).isEqualTo(key("k1"));
                assertThat(c14.advance()).isTrue();
                assertThat(c14.current().key()).isEqualTo(key("k2"));
                assertThat(c14.advance()).isFalse();
            }
            // At maxSeq=15: rt@15 shadows k1@10 and k2@12; k1@20 is excluded -> empty
            try (RecordCursor c15 = reader.scanDisk(tables, null, null, 15L)) {
                assertThat(c15.advance()).isFalse();
            }
            try (RecordCursor c20 = reader.scanDisk(tables, null, null, 20L)) {
                assertThat(c20.advance()).isTrue();
                assertThat(c20.current()).isEqualTo(put("k1", "new-v", 20L));
                assertThat(c20.advance()).isFalse();
            }
        }
    }

    @Test
    @DisplayName("Point search sorts by maxSequence descending, honors bloom/sequence pruning, and resolves point vs range conflicts")
    void testSearchPruningOrderingAndConflictResolution() throws Exception {
        // Older table with maxSequence == 20 passed BEFORE newer table with maxSequence == 30
        AtomicInteger olderGets = new AtomicInteger();
        AtomicInteger olderRtCalls = new AtomicInteger();
        AtomicInteger skippedBloomGets = new AtomicInteger();

        TableHandle newerHighMax = stubHandle(2L, 10L, 30L, true,
                Optional.of(put("k", "v20", 20L)),
                List.of());
        TableHandle olderEqualBestMax = new StubTableHandle(1L, 1L, 20L, true,
                Optional.of(put("k", "v19", 19L)), List.of()) {
            @Override
            public boolean mightContain(ByteKey k) {
                olderGets.incrementAndGet();
                return super.mightContain(k);
            }

            @Override
            public List<RangeTombstone> rangeTombstones() {
                olderRtCalls.incrementAndGet();
                return List.of(new RangeTombstone(key("a"), key("z"), 20L));
            }
        };
        // Once newerHighMax sets best.sequence()==20, olderEqualBestMax (maxSeq==20) must be skipped completely
        Optional<InternalRecord> res = reader.search(List.of(olderEqualBestMax, newerHighMax), key("k"));
        assertThat(res).contains(put("k", "v20", 20L));
        assertThat(olderGets.get()).isZero();
        assertThat(olderRtCalls.get()).isZero();

        // Bloom filter negative skips TableHandle.get(), but still checks range tombstones
        TableHandle bloomFalseWithRt = new StubTableHandle(3L, 1L, 50L, false,
                Optional.of(put("k", "should-not-read", 50L)),
                List.of(new RangeTombstone(key("a"), key("z"), 25L))) {
            @Override
            public Optional<InternalRecord> get(ByteKey k) {
                skippedBloomGets.incrementAndGet();
                return super.get(k);
            }
        };
        Optional<InternalRecord> rtRes = reader.search(List.of(bloomFalseWithRt), key("k"));
        assertThat(skippedBloomGets.get()).isZero();
        assertThat(rtRes).isPresent();
        assertThat(rtRes.get().isTombstone()).isTrue();
        assertThat(rtRes.get().sequence()).isEqualTo(25L);

        // Older point record & older range tombstone in a high-maxSequence table do NOT overwrite higher best
        TableHandle best20 = stubHandle(4L, 20L, 20L, true, Optional.of(put("k", "winner", 20L)), List.of());
        TableHandle staleInsideHighMax = stubHandle(5L, 5L, 40L, true,
                Optional.of(put("k", "stale", 10L)),
                List.of(new RangeTombstone(key("a"), key("z"), 12L), new RangeTombstone(key("x"), key("z"), 39L)));
        assertThat(reader.search(List.of(best20, staleInsideHighMax), key("k")))
                .contains(put("k", "winner", 20L));

        // Inverted scan range [z, a) returns empty WITHOUT invoking handle.scan
        TableHandle failScanIfCalled = new StubTableHandle(6L, 1L, 10L, true, Optional.empty(), List.of()) {
            @Override
            public RecordCursor scan(ByteKey fromKey, ByteKey toKey) {
                throw new AssertionError("scan must not be called for inverted range");
            }
        };
        try (RecordCursor emptyInv = reader.scanDisk(List.of(failScanIfCalled), key("z"), key("a"))) {
            assertThat(emptyInv.advance()).isFalse();
        }
    }

    @Test
    @DisplayName("scanDisk closes already opened cursors and preserves suppressed exception if a later scan fails")
    void testScanDiskClosesOpenedCursorsOnFailure() {
        AtomicBoolean firstClosed = new AtomicBoolean(false);
        TableHandle firstOk = new StubTableHandle(1L, 1L, 10L, true, Optional.empty(), List.of()) {
            @Override
            public RecordCursor scan(ByteKey fromKey, ByteKey toKey) {
                return new RecordCursor() {
                    @Override public boolean advance() { return false; }
                    @Override public InternalRecord current() { throw new IllegalStateException(); }
                    @Override public void close() throws StorageException {
                        firstClosed.set(true);
                        throw new StorageException(ErrorCode.IO, "close-boom");
                    }
                };
            }
        };
        TableHandle secondBoom = new StubTableHandle(2L, 11L, 20L, true, Optional.empty(), List.of()) {
            @Override
            public RecordCursor scan(ByteKey fromKey, ByteKey toKey) throws StorageException {
                throw new StorageException(ErrorCode.CORRUPTION, "scan-boom");
            }
        };

        assertThatThrownBy(() -> reader.scanDisk(List.of(firstOk, secondBoom), null, null))
                .isInstanceOfSatisfying(StorageException.class, e -> {
                    assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION);
                    assertThat(firstClosed).isTrue();
                    assertThat(e.getSuppressed()).hasSize(1);
                    assertThat(e.getSuppressed()[0]).hasMessageContaining("close-boom");
                });
    }

    @Test
    @DisplayName("Point search picks record with highest sequence across multiple SSTables")
    void testPointSearchHighestSequenceWins() throws Exception {
        // Table 1 (older): "key1"@10 (PUT, "old"), "key2"@10 (PUT, "val2")
        TableMeta meta1 = flusher.build(1L, new ListCursor(List.of(
                put("key1", "old", 10L),
                put("key2", "val2", 10L)
        )));

        // Table 2 (newer): "key1"@25 (PUT, "updated"), "key3"@25 (PUT, "val3")
        TableMeta meta2 = flusher.build(2L, new ListCursor(List.of(
                put("key1", "updated", 25L),
                put("key3", "val3", 25L)
        )));

        // Table 3 (newest): "key2"@40 (DELETE)
        TableMeta meta3 = flusher.build(3L, new ListCursor(List.of(
                del("key2", 40L)
        )));

        try (DefaultTableHandle h1 = DefaultTableHandle.open(storageIO, flusher.sstPath(1L), meta1);
             DefaultTableHandle h2 = DefaultTableHandle.open(storageIO, flusher.sstPath(2L), meta2);
             DefaultTableHandle h3 = DefaultTableHandle.open(storageIO, flusher.sstPath(3L), meta3)) {

            List<TableHandle> tables = List.of(h1, h2, h3);

            // key1: winner is table 2 (@ 25)
            Optional<InternalRecord> r1 = reader.search(tables, key("key1"));
            assertThat(r1).isPresent();
            assertThat(r1.get().sequence()).isEqualTo(25L);
            assertThat(r1.get().value()).isEqualTo("updated".getBytes(StandardCharsets.UTF_8));

            // key2: winner is table 3 (@ 40, DELETE tombstone)
            Optional<InternalRecord> r2 = reader.search(tables, key("key2"));
            assertThat(r2).isPresent();
            assertThat(r2.get().sequence()).isEqualTo(40L);
            assertThat(r2.get().kind()).isEqualTo(RecordKind.DELETE);

            // key3: from table 2 (@ 25)
            Optional<InternalRecord> r3 = reader.search(tables, key("key3"));
            assertThat(r3).isPresent();
            assertThat(r3.get().sequence()).isEqualTo(25L);

            // keyNotFound
            assertThat(reader.search(tables, key("nonExistent"))).isEmpty();
        }
    }

    @Test
    @DisplayName("Point search sequence resolution works regardless of table list ordering")
    void testPointSearchOrderIndependent() throws Exception {
        TableMeta meta1 = flusher.build(1L, new ListCursor(List.of(put("k", "v1", 10L))));
        TableMeta meta2 = flusher.build(2L, new ListCursor(List.of(put("k", "v2", 20L))));

        try (DefaultTableHandle h1 = DefaultTableHandle.open(storageIO, flusher.sstPath(1L), meta1);
             DefaultTableHandle h2 = DefaultTableHandle.open(storageIO, flusher.sstPath(2L), meta2)) {

            // Pass in ascending order [h1, h2]
            Optional<InternalRecord> rAsc = reader.search(List.of(h1, h2), key("k"));
            assertThat(rAsc).isPresent();
            assertThat(rAsc.get().sequence()).isEqualTo(20L);

            // Pass in descending order [h2, h1]
            Optional<InternalRecord> rDesc = reader.search(List.of(h2, h1), key("k"));
            assertThat(rDesc).isPresent();
            assertThat(rDesc.get().sequence()).isEqualTo(20L);
        }
    }

    @Test
    @DisplayName("scanDisk merges multiple SSTables, deduplicates versions, and filters tombstones")
    void testScanDiskKWayMergeAndTombstoneFiltering() throws Exception {
        // Table 1: "a"@10, "c"@10, "d"@10 (PUT)
        TableMeta m1 = flusher.build(1L, new ListCursor(List.of(
                put("a", "a1", 10L),
                put("c", "c1", 10L),
                put("d", "d1", 10L)
        )));

        // Table 2: "b"@20, "c"@20 (PUT, newer version of c)
        TableMeta m2 = flusher.build(2L, new ListCursor(List.of(
                put("b", "b2", 20L),
                put("c", "c2", 20L)
        )));

        // Table 3: "a"@30 (DELETE tombstone)
        TableMeta m3 = flusher.build(3L, new ListCursor(List.of(
                del("a", 30L)
        )));

        try (DefaultTableHandle h1 = DefaultTableHandle.open(storageIO, flusher.sstPath(1L), m1);
             DefaultTableHandle h2 = DefaultTableHandle.open(storageIO, flusher.sstPath(2L), m2);
             DefaultTableHandle h3 = DefaultTableHandle.open(storageIO, flusher.sstPath(3L), m3)) {

            List<TableHandle> tables = List.of(h1, h2, h3);

            try (RecordCursor cursor = reader.scanDisk(tables, null, null)) {
                List<InternalRecord> records = new ArrayList<>();
                while (cursor.advance()) {
                    records.add(cursor.current());
                }

                assertThat(records).hasSize(3);

                assertThat(records.get(0).key()).isEqualTo(key("b"));
                assertThat(records.get(0).sequence()).isEqualTo(20L);

                assertThat(records.get(1).key()).isEqualTo(key("c"));
                assertThat(records.get(1).sequence()).isEqualTo(20L);
                assertThat(records.get(1).value()).isEqualTo("c2".getBytes(StandardCharsets.UTF_8));

                assertThat(records.get(2).key()).isEqualTo(key("d"));
                assertThat(records.get(2).sequence()).isEqualTo(10L);
            }

            // Bounded scan: [b, d) -> only b and c
            try (RecordCursor cursor = reader.scanDisk(tables, key("b"), key("d"))) {
                List<String> keys = new ArrayList<>();
                while (cursor.advance()) {
                    keys.add(new String(cursor.current().key().bytes(), StandardCharsets.UTF_8));
                }
                assertThat(keys).containsExactly("b", "c");
            }
        }
    }

    @Test
    @DisplayName("Empty tables list returns empty search and empty scan")
    void testEmptyTables() throws Exception {
        assertThat(reader.search(List.of(), key("anything"))).isEmpty();

        try (RecordCursor cursor = reader.scanDisk(List.of(), null, null)) {
            assertThat(cursor.advance()).isFalse();
        }
    }

    @Test
    @DisplayName("Snapshot maxSequence filtering in search and scanDisk respects exact sequence boundaries")
    void testMaxSequenceFilteringInSearchAndScanDisk() throws Exception {
        // Table 1 (seqs 10..20): a@10="a1", b@20="b1"
        TableMeta m1 = flusher.build(1L, new ListCursor(List.of(
                put("a", "a1", 10L),
                put("b", "b1", 20L)
        )));
        // Table 2 (seqs 30..40): a@30="a2", c@40="c1"
        TableMeta m2 = flusher.build(2L, new ListCursor(List.of(
                put("a", "a2", 30L),
                put("c", "c1", 40L)
        )));
        // Table 3 (seqs 50..60): b@50=DELETE, d@60="d1"
        TableMeta m3 = flusher.build(3L, new ListCursor(List.of(
                del("b", 50L),
                put("d", "d1", 60L)
        )));

        try (DefaultTableHandle h1 = DefaultTableHandle.open(storageIO, flusher.sstPath(1L), m1);
             DefaultTableHandle h2 = DefaultTableHandle.open(storageIO, flusher.sstPath(2L), m2);
             DefaultTableHandle h3 = DefaultTableHandle.open(storageIO, flusher.sstPath(3L), m3)) {

            List<TableHandle> tables = List.of(h1, h2, h3);

            // 1. maxSequence = 5 (before all tables -> minSequence > 5 skips all tables)
            assertThat(reader.search(tables, key("a"), 5L)).isEmpty();
            try (RecordCursor c = reader.scanDisk(tables, null, null, 5L)) {
                assertThat(c.advance()).isFalse();
                assertThat(c.advance()).isFalse();
            }

            // 2. maxSequence = 10 (exact boundary: table 1 minSequence == 10 is included, b@20 is excluded)
            Optional<InternalRecord> aAt10 = reader.search(tables, key("a"), 10L);
            assertThat(aAt10).isPresent();
            assertThat(aAt10.get().sequence()).isEqualTo(10L);
            assertThat(reader.search(tables, key("b"), 10L)).isEmpty();

            // 3. maxSequence = 30 (table 1 fully <= 30, table 2 partially <= 30: a@30 included, c@40 excluded)
            Optional<InternalRecord> aAt30 = reader.search(tables, key("a"), 30L);
            assertThat(aAt30).isPresent();
            assertThat(aAt30.get().sequence()).isEqualTo(30L);
            assertThat(reader.search(tables, key("c"), 30L)).isEmpty();

            List<InternalRecord> scannedAt30 = new ArrayList<>();
            try (RecordCursor c = reader.scanDisk(tables, null, null, 30L)) {
                while (c.advance()) {
                    scannedAt30.add(c.current());
                }
            }
            assertThat(scannedAt30).extracting(InternalRecord::key)
                    .containsExactly(key("a"), key("b"));
            assertThat(scannedAt30.get(0).sequence()).isEqualTo(30L);
            assertThat(scannedAt30.get(1).sequence()).isEqualTo(20L);

            // 5. Inverted range fromKey > toKey returns EmptyRecordCursor
            try (RecordCursor emptyRange = reader.scanDisk(tables, key("z"), key("a"))) {
                assertThat(emptyRange.advance()).isFalse();
                assertThatThrownBy(emptyRange::current)
                        .isInstanceOf(IllegalStateException.class);
            }
        }
    }

    @Test
    @DisplayName("Cold table point search skips all data block reads when BloomFilter rejects missing key and no RangeDelete exists")
    void testColdBloomFilterSkipsBlockReadsWithoutRangeTombstones() throws Exception {
        io.jlsm.internal.io.FaultInjectingStorage faultIo = new io.jlsm.internal.io.FaultInjectingStorage(storageIO);
        DefaultSSTableFlusher faultFlusher = new DefaultSSTableFlusher(tempDir, faultIo);

        List<InternalRecord> entries = new ArrayList<>();
        for (int i = 0; i < 120; i++) {
            entries.add(put(String.format("cold-key-%04d", i), "payload-" + "x".repeat(80), i + 1L));
        }
        TableMeta meta = faultFlusher.build(77L, new ListCursor(entries));

        try (DefaultTableHandle cold = DefaultTableHandle.open(faultIo, faultFlusher.sstPath(77L), meta)) {
            assertThat(cold.sparseIndex().blocks()).hasSizeGreaterThan(1);
            faultIo.reset();

            assertThat(reader.search(List.of(cold), key("definitely-absent-key"))).isEmpty();
            assertThat(faultIo.readCallCount()).isZero();
        }
    }

    private static TableHandle stubHandle(
            long id, long minSeq, long maxSeq, boolean mightContain,
            Optional<InternalRecord> getResult, List<RangeTombstone> rts) {
        return new StubTableHandle(id, minSeq, maxSeq, mightContain, getResult, rts);
    }

    private static class StubTableHandle implements TableHandle {
        private final long id;
        private final long minSeq;
        private final long maxSeq;
        private final boolean mightContain;
        private final Optional<InternalRecord> getResult;
        private final List<RangeTombstone> rts;

        StubTableHandle(long id, long minSeq, long maxSeq, boolean mightContain,
                        Optional<InternalRecord> getResult, List<RangeTombstone> rts) {
            this.id = id;
            this.minSeq = minSeq;
            this.maxSeq = maxSeq;
            this.mightContain = mightContain;
            this.getResult = getResult;
            this.rts = rts;
        }

        @Override public long id() { return id; }
        @Override public long minSequence() { return minSeq; }
        @Override public long maxSequence() { return maxSeq; }
        @Override public long recordCount() { return 1; }
        @Override public long fileSize() { return 4096; }
        @Override public void pin() {}
        @Override public void unpin() {}
        @Override public boolean isClosed() { return false; }
        @Override public boolean mightContain(ByteKey key) { return mightContain; }
        @Override public Optional<InternalRecord> get(ByteKey key) { return getResult; }
        @Override public RecordCursor scan(ByteKey fromKey, ByteKey toKey) throws StorageException {
            return new ListCursor(List.of());
        }
        @Override public List<RangeTombstone> rangeTombstones() { return rts; }
        @Override public void close() {}
    }

    private static final class ListCursor implements RecordCursor {
        private final Iterator<InternalRecord> it;
        private InternalRecord cur;

        ListCursor(List<InternalRecord> list) {
            this.it = list.iterator();
        }

        @Override
        public boolean advance() {
            if (it.hasNext()) {
                cur = it.next();
                return true;
            }
            cur = null;
            return false;
        }

        @Override
        public InternalRecord current() {
            if (cur == null) throw new IllegalStateException("EOF");
            return cur;
        }

        @Override
        public void close() {}
    }
}

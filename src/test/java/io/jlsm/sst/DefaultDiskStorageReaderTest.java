package io.jlsm.sst;

import io.jlsm.internal.io.StandardStorageIO;
import io.jlsm.internal.model.ByteKey;
import io.jlsm.internal.model.InternalRecord;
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

import static org.assertj.core.api.Assertions.assertThat;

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
    @DisplayName("Covers DiskStorageReader default maxSequence overloads")
    void testDiskStorageReaderDefaultOverloads() throws Exception {
        ByteKey k = key("a");
        DiskStorageReader delegate = new DiskStorageReader() {
            @Override public Optional<InternalRecord> search(List<TableHandle> tables, ByteKey key) {
                return Optional.of(put("a", "v", 5L));
            }
            @Override public RecordCursor scanDisk(List<TableHandle> tables, ByteKey fromKey, ByteKey toKey) {
                return new RecordCursor() {
                    @Override public boolean advance() { return false; }
                    @Override public InternalRecord current() { throw new IllegalStateException(); }
                    @Override public void close() {}
                };
            }
        };
        assertThat(delegate.search(List.of(), k, 100L)).isPresent();
        try (RecordCursor c = delegate.scanDisk(List.of(), k, key("z"), 100L)) {
            assertThat(c.advance()).isFalse();
        }

        // Exact sequence boundaries across multiple tables & range tombstones
        DefaultDiskStorageReader reader = new DefaultDiskStorageReader();
        io.jlsm.internal.io.StandardStorageIO io = new io.jlsm.internal.io.StandardStorageIO();
        DefaultSSTableFlusher flusher = new DefaultSSTableFlusher(tempDir, io);

        io.jlsm.manifest.TableMeta mOld = flusher.build(901L, new ListCursor(List.of(
                put("k1", "old-v", 10L),
                put("k2", "old-k2", 12L)
        )));
        io.jlsm.manifest.TableMeta mNew = flusher.build(902L, new ListCursor(List.of(
                InternalRecord.rangeDelete(key("k0"), key("k3"), 15L),
                put("k1", "new-v", 20L)
        )));

        try (DefaultTableHandle hOld = DefaultTableHandle.open(io, flusher.sstPath(901L), mOld);
             DefaultTableHandle hNew = DefaultTableHandle.open(io, flusher.sstPath(902L), mNew)) {
            List<TableHandle> tables = List.of(hOld, hNew);
            // minSequence == 15 on hNew -> maxSeq=14 skips hNew completely; maxSeq=15 includes range delete!
            assertThat(reader.search(tables, key("k1"), 14L)).contains(put("k1", "old-v", 10L));
            // At maxSeq=19, hNew's k1@20 is filtered, rangeDelete@15 covers k1@10 -> k1 is tombstone/empty?
            // Wait: k1@10 < rt@15 so range delete covers k1@10! Check search returns empty when shadowed by rt@15:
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
            try (RecordCursor c20 = reader.scanDisk(tables, null, null, 20L)) {
                assertThat(c20.advance()).isTrue();
                assertThat(c20.current()).isEqualTo(put("k1", "new-v", 20L));
                assertThat(c20.advance()).isFalse();
            }
        }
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

            // Scan full disk range:
            // "a" was deleted @ 30 -> filtered out!
            // "b" is live @ 20
            // "c" is live @ 20 (version 20 wins over 10)
            // "d" is live @ 10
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

            // 4. Custom DiskStorageReader interface default methods delegation
            DiskStorageReader customReader = new DiskStorageReader() {
                @Override
                public Optional<InternalRecord> search(List<TableHandle> pinned, ByteKey k) throws io.jlsm.api.StorageException {
                    return reader.search(pinned, k);
                }
                @Override
                public RecordCursor scanDisk(List<TableHandle> pinned, ByteKey from, ByteKey to) throws io.jlsm.api.StorageException {
                    return reader.scanDisk(pinned, from, to);
                }
            };
            // 5. Inverted range fromKey > toKey returns EmptyRecordCursor
            try (RecordCursor emptyRange = reader.scanDisk(tables, key("z"), key("a"))) {
                assertThat(emptyRange.advance()).isFalse();
                org.assertj.core.api.Assertions.assertThatThrownBy(emptyRange::current)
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

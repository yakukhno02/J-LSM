package io.jlsm.engine;

import io.jlsm.api.ClosableIterator;
import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.DurabilityMode;
import io.jlsm.api.Entry;
import io.jlsm.api.ErrorCode;
import io.jlsm.api.KVDatabase;
import io.jlsm.api.Snapshot;
import io.jlsm.api.StorageException;
import io.jlsm.api.WriteBatch;
import io.jlsm.internal.model.ByteKey;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RangeTombstone;
import io.jlsm.internal.model.RecordCursor;
import io.jlsm.mem.DefaultMemTable;
import io.jlsm.sst.DiskStorageReader;
import io.jlsm.sst.TableHandle;
import io.jlsm.testutil.TestSupport;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DefaultSnapshotTest {

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String asString(byte[] b) {
        return b == null ? "null" : new String(b, StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("Snapshot provides isolated point-in-time reads against later puts and deletes")
    void testSnapshotPointLookupIsolation(@TempDir Path tempDir) throws Exception {
        try (KVDatabase db = KVDatabase.open(tempDir, DatabaseOptions.defaults())) {
            db.put(bytes("k1"), bytes("v1_orig"));
            db.put(bytes("k2"), bytes("v2_orig"));

            try (Snapshot snap1 = db.snapshot()) {
                assertThat(snap1.sequenceNumber()).isGreaterThan(0L);

                // Mutate the database after snap1 was captured
                db.put(bytes("k1"), bytes("v1_updated"));
                db.delete(bytes("k2"));
                db.put(bytes("k3"), bytes("v3_new"));

                // Database observes the latest mutations
                assertThat(asString(db.get(bytes("k1")))).isEqualTo("v1_updated");
                assertThat(db.get(bytes("k2"))).isNull();
                assertThat(asString(db.get(bytes("k3")))).isEqualTo("v3_new");

                // Snapshot 1 observes the point-in-time state
                assertThat(asString(snap1.get(bytes("k1")))).isEqualTo("v1_orig");
                assertThat(asString(snap1.get(bytes("k2")))).isEqualTo("v2_orig");
                assertThat(snap1.get(bytes("k3"))).isNull();

                // Snapshot 2 captured now observes the latest state
                try (Snapshot snap2 = db.snapshot()) {
                    assertThat(snap2.sequenceNumber()).isGreaterThan(snap1.sequenceNumber());
                    assertThat(asString(snap2.get(bytes("k1")))).isEqualTo("v1_updated");
                    assertThat(snap2.get(bytes("k2"))).isNull();
                    assertThat(asString(snap2.get(bytes("k3")))).isEqualTo("v3_new");
                }
            }
        }
    }

    @Test
    @DisplayName("Snapshot scan is isolated from later modifications")
    void testSnapshotScanIsolation(@TempDir Path tempDir) throws Exception {
        try (KVDatabase db = KVDatabase.open(tempDir, DatabaseOptions.defaults())) {
            db.put(bytes("a"), bytes("1"));
            db.put(bytes("b"), bytes("2"));
            db.put(bytes("c"), bytes("3"));

            try (Snapshot snap = db.snapshot()) {
                db.put(bytes("d"), bytes("4"));
                db.delete(bytes("b"));
                db.put(bytes("a"), bytes("1_modified"));

                List<String> snapEntries = new ArrayList<>();
                try (ClosableIterator<Entry> it = snap.scan(null, null)) {
                    while (it.hasNext()) {
                        Entry e = it.next();
                        snapEntries.add(asString(e.key()) + "=" + asString(e.value()));
                    }
                }
                assertThat(snapEntries).containsExactly("a=1", "b=2", "c=3");

                List<String> dbEntries = new ArrayList<>();
                try (ClosableIterator<Entry> it = db.scan(null, null)) {
                    while (it.hasNext()) {
                        Entry e = it.next();
                        dbEntries.add(asString(e.key()) + "=" + asString(e.value()));
                    }
                }
                assertThat(dbEntries).containsExactly("a=1_modified", "c=3", "d=4");
            }
        }
    }

    @Test
    @DisplayName("Snapshot correctly reads across memtable flushes and SSTable compaction")
    void testSnapshotAcrossFlushAndCompaction(@TempDir Path tempDir) throws Exception {
        DatabaseOptions options = DatabaseOptions.defaults()
                .withMemtableBytes(1024L)
                .withCompactionTrigger(2);

        try (DefaultStorageEngine engine = EngineTestSupport.openEngine(tempDir, options)) {
            // Write records to force Flush 1, capture Snapshot BEFORE Flush 2 (whose table minSeq > snap.seq)
            for (int i = 0; i < 10; i++) {
                engine.put(bytes(String.format("k_%03d", i)), bytes(String.format("v_orig_%03d", i)));
            }
            engine.rotateMemTable();
            engine.flushImmutableMemTable();

            try (Snapshot earlySnap = engine.snapshot()) {
                for (int i = 10; i < 20; i++) {
                    engine.put(bytes(String.format("k_%03d", i)), bytes(String.format("v_after_%03d", i)));
                }
                engine.rotateMemTable();
                engine.flushImmutableMemTable();

                List<String> earlyKeys = new ArrayList<>();
                try (ClosableIterator<Entry> it = earlySnap.scan(null, null)) {
                    while (it.hasNext()) {
                        earlyKeys.add(asString(it.next().key()));
                    }
                }
                assertThat(earlyKeys).hasSize(10).doesNotContain("k_010", "k_019");
            }

            // Write remaining records to force further flushes
            for (int i = 0; i < 20; i++) {
                engine.put(bytes(String.format("k_%03d", i)), bytes(String.format("v_orig_%03d", i)));
            }

            try (Snapshot snap = engine.snapshot()) {
                // Overwrite all records and add more to trigger compaction
                for (int i = 0; i < 20; i++) {
                    engine.put(bytes(String.format("k_%03d", i)), bytes(String.format("v_new_%03d", i)));
                }
                for (int i = 20; i < 40; i++) {
                    engine.put(bytes(String.format("k_%03d", i)), bytes(String.format("v_new_%03d", i)));
                }

                engine.triggerCompactionSync();

                // Check point reads on snapshot
                for (int i = 0; i < 20; i++) {
                    assertThat(asString(snap.get(bytes(String.format("k_%03d", i)))))
                            .isEqualTo(String.format("v_orig_%03d", i));
                }
                for (int i = 20; i < 40; i++) {
                    assertThat(snap.get(bytes(String.format("k_%03d", i)))).isNull();
                }

                // Check bounded scan on snapshot
                List<String> rangeResults = new ArrayList<>();
                try (ClosableIterator<Entry> it = snap.scan(bytes("k_005"), bytes("k_010"))) {
                    while (it.hasNext()) {
                        Entry e = it.next();
                        rangeResults.add(asString(e.key()) + "=" + asString(e.value()));
                    }
                }
                assertThat(rangeResults).containsExactly(
                        "k_005=v_orig_005",
                        "k_006=v_orig_006",
                        "k_007=v_orig_007",
                        "k_008=v_orig_008",
                        "k_009=v_orig_009"
                );
            }
        }
    }

    @Test
    @DisplayName("Active snapshot pins SSTables and prevents deletion until closed")
    void testActiveSnapshotPreventsObsoleteTableDeletion(@TempDir Path tempDir) throws Exception {
        DatabaseOptions options = DatabaseOptions.defaults()
                .withMemtableBytes(512L)
                .withCompactionTrigger(2);

        try (DefaultStorageEngine engine = EngineTestSupport.openEngine(tempDir, options)) {
            for (int i = 0; i < 15; i++) {
                engine.put(bytes("key_" + i), bytes("val_" + i));
            }
            engine.flushImmutableMemTable();

            Snapshot activeSnap = engine.snapshot();

            // Trigger compaction
            for (int i = 15; i < 30; i++) {
                engine.put(bytes("key_" + i), bytes("val_" + i));
            }
            engine.flushImmutableMemTable();
            engine.triggerCompactionSync();

            // Obsolete table files must still exist on disk because activeSnap holds pins
            List<Path> obsoletePaths = engine.obsoleteTablePaths();
            assertThat(obsoletePaths).isNotEmpty();
            for (Path path : obsoletePaths) {
                assertThat(Files.exists(path)).isTrue();
            }

            // Closing snapshot releases pins, enabling cleanup
            activeSnap.close();

            // Perform another compaction to trigger cleanObsoleteTables or check files deleted
            engine.triggerCompactionSync();
            for (Path path : obsoletePaths) {
                assertThat(Files.exists(path)).isFalse();
            }
        }
    }

    @Test
    @DisplayName("Closed snapshot throws IllegalStateException on get and scan, and close is idempotent")
    void testClosedSnapshotLifecycle(@TempDir Path tempDir) throws Exception {
        try (KVDatabase db = KVDatabase.open(tempDir, DatabaseOptions.defaults())) {
            db.put(bytes("k"), bytes("v"));
            Snapshot snap = db.snapshot();
            assertThat(snap.get(bytes("k"))).isNotNull();

            snap.close();
            snap.close(); // idempotent

            assertThatThrownBy(() -> snap.get(bytes("k")))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("closed");

            assertThatThrownBy(() -> snap.scan(null, null))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("closed");
        }
    }

    @Test
    @DisplayName("Closing the database closes all open snapshots and invalidates further reads")
    void testDatabaseCloseInvalidatesSnapshots(@TempDir Path tempDir) throws Exception {
        Snapshot snap;
        try (KVDatabase db = KVDatabase.open(tempDir, DatabaseOptions.defaults())) {
            db.put(bytes("k"), bytes("v"));
            snap = db.snapshot();
            assertThat(snap.get(bytes("k"))).isNotNull();
        }

        assertThatThrownBy(() -> snap.get(bytes("k")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("closed");
    }

    @Test
    @DisplayName("Snapshot input validation: invalid keys and inverted ranges")
    void testSnapshotInputValidation(@TempDir Path tempDir) throws Exception {
        try (KVDatabase db = KVDatabase.open(tempDir, DatabaseOptions.defaults())) {
            try (Snapshot snap = db.snapshot()) {
                assertThatThrownBy(() -> snap.get(null))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> snap.get(new byte[0]))
                        .isInstanceOf(IllegalArgumentException.class);

                try (ClosableIterator<Entry> it = snap.scan(bytes("z"), bytes("a"))) {
                    assertThat(it.hasNext()).isFalse();
                    assertThatThrownBy(it::next).isInstanceOf(NoSuchElementException.class);
                }
            }
        }
    }

    @Test
    @DisplayName("WriteBatch updates are atomically visible to snapshot captured after batch")
    void testSnapshotWithWriteBatch(@TempDir Path tempDir) throws Exception {
        try (KVDatabase db = KVDatabase.open(tempDir, DatabaseOptions.defaults())) {
            db.put(bytes("k1"), bytes("v1"));

            Snapshot beforeBatch = db.snapshot();

            try (WriteBatch batch = WriteBatch.create()) {
                batch.put(bytes("k1"), bytes("v1_batched"));
                batch.put(bytes("k2"), bytes("v2_batched"));
                batch.delete(bytes("k3"));
                db.write(batch);
            }

            Snapshot afterBatch = db.snapshot();

            assertThat(asString(beforeBatch.get(bytes("k1")))).isEqualTo("v1");
            assertThat(beforeBatch.get(bytes("k2"))).isNull();

            assertThat(asString(afterBatch.get(bytes("k1")))).isEqualTo("v1_batched");
            assertThat(asString(afterBatch.get(bytes("k2")))).isEqualTo("v2_batched");

            beforeBatch.close();
            afterBatch.close();
        }
    }

    @Test
    @DisplayName("Sabotage 27: Snapshot at tombstone sees deletion over flushed SSTable even after same-key re-put in active MemTable")
    void testSnapshotPreservesSupersededTombstoneAgainstOlderSstable(@TempDir Path tempDir) throws Exception {
        DatabaseOptions options = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withMemtableBytes(64L * 1024);

        try (DefaultStorageEngine engine = EngineTestSupport.openEngine(tempDir, options)) {
            engine.put(bytes("k"), bytes("v1"));
            engine.rotateMemTable();
            engine.flushImmutableMemTable();

            // Delete "k" in active MemTable, capture snapshot at the tombstone sequence, then re-put "k" in same MemTable
            engine.delete(bytes("k"));
            try (Snapshot deletedSnap = engine.snapshot()) {
                engine.put(bytes("k"), bytes("v2"));

                // Snapshot must still observe the deletion and NOT resurrect "v1" from the flushed SSTable or leak "v2"
                assertThat(deletedSnap.get(bytes("k"))).isNull();
                List<String> entries = new ArrayList<>();
                try (ClosableIterator<Entry> it = deletedSnap.scan(null, null)) {
                    while (it.hasNext()) {
                        Entry entry = it.next();
                        entries.add(asString(entry.key()) + "=" + asString(entry.value()));
                    }
                }
                assertThat(entries).isEmpty();
                assertThat(asString(engine.get(bytes("k")))).isEqualTo("v2");
            }

            // Flush after snapshot closes and confirm latest value remains intact
            engine.rotateMemTable();
            engine.flushImmutableMemTable();
            assertThat(asString(engine.get(bytes("k")))).isEqualTo("v2");
        }
    }

    @Test
    @DisplayName("Snapshot reads from immutable memtable, filters future range tombstones, and handles closed scan iterator")
    void testSnapshotImmutableMemTableAndEdgeBranches(@TempDir Path tempDir) throws Exception {
        DatabaseOptions options = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withMemtableBytes(1024L);
        try (DefaultStorageEngine engine = EngineTestSupport.openEngine(tempDir, options)) {
            engine.put(bytes("a1"), bytes("v1"));
            engine.put(bytes("b1"), bytes("v2"));
            engine.deleteRange(bytes("x1"), bytes("x9"));
            engine.rotateMemTable(); // moves activeMemTable -> immutableMemTable without flushing yet

            try (DefaultSnapshot snap = (DefaultSnapshot) engine.snapshot()) {
                assertThat(snap.isClosed()).isFalse();

                // Mutate new active memtable with a future range delete and overwrite
                engine.put(bytes("a1"), bytes("v1_new"));
                engine.deleteRange(bytes("a0"), bytes("c0"));

                assertThat(asString(snap.get(bytes("a1")))).isEqualTo("v1");
                assertThat(asString(snap.get(bytes("b1")))).isEqualTo("v2");

                List<String> keys = new ArrayList<>();
                try (ClosableIterator<Entry> it = snap.scan(null, null)) {
                    assertThat(it.hasNext()).isTrue();
                    keys.add(asString(it.next().key()));
                    it.close();
                    assertThat(it.hasNext()).isFalse();
                }
                assertThat(keys).containsExactly("a1");
            }
        }

        // Verify snapshot on immutable memtable when active memtable is non-empty and closed() flag works
        Path dir2 = tempDir.resolve("snap-imm-2");
        Files.createDirectories(dir2);
        try (DefaultStorageEngine eng = EngineTestSupport.openEngine(dir2, options)) {
            eng.put(bytes("imm_k"), bytes("imm_v"));
            eng.deleteRange(bytes("d1"), bytes("d5"));
            eng.rotateMemTable();
            DefaultSnapshot snap = (DefaultSnapshot) eng.snapshot();
            assertThat(asString(snap.get(bytes("imm_k")))).isEqualTo("imm_v");
            snap.close();
            assertThat(snap.isClosed()).isTrue();
            eng.flushImmutableMemTable();
        }
    }

    @Test
    @DisplayName("Validates snapshot rangeTombstone sequence boundaries, empty value extraction, exact empty scan [k, k), and unclosed scan iterators closed by snap.close()")
    void testSnapshotBoundaryConditionsAndIteratorClosure(@TempDir Path tempDir) throws Exception {
        DatabaseOptions opts = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withMemtableBytes(64L * 1024);

        try (DefaultStorageEngine engine = EngineTestSupport.openEngine(tempDir, opts)) {
            // 1. Empty byte[] value + flushed SSTable where table.minSequence() <= snap.seq AND RT seq == snap.seq
            engine.put(bytes("emptyValKey"), new byte[0]);
            engine.put(bytes("s1"), bytes("v1"));
            engine.deleteRange(bytes("r1"), bytes("r5")); // RT in flushed SSTable
            engine.rotateMemTable();
            engine.flushImmutableMemTable();

            // 2. Put + RangeDelete in immutableMemTable AND activeMemTable at or below snapshot seq
            engine.put(bytes("imm1"), bytes("iv1"));
            engine.deleteRange(bytes("immR1"), bytes("immR5"));
            engine.rotateMemTable(); // into immutableMemTable
            engine.put(bytes("act1"), bytes("av1"));
            engine.deleteRange(bytes("actR1"), bytes("actR5")); // RT exactly at snap.sequenceNumber()!

            try (DefaultSnapshot snap = (DefaultSnapshot) engine.snapshot()) {
                // Future writes AFTER snapshot (seq > snap.sequenceNumber())
                engine.put(bytes("imm1"), bytes("iv1_future"));
                engine.deleteRange(bytes("emptyValKey"), bytes("emptyValKeyz"));

                // Empty value extraction returns empty byte[] (not null)
                assertThat(snap.get(bytes("emptyValKey"))).isNotNull().isEmpty();

                // Over-limit scan bounds rejected
                assertThatThrownBy(() -> snap.scan(new byte[4064], null))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> snap.scan(null, new byte[4064]))
                        .isInstanceOf(IllegalArgumentException.class);

                // Exact equal fromKey == toKey produces SnapshotEmptyIterator
                try (ClosableIterator<Entry> emptyEq = snap.scan(bytes("act1"), bytes("act1"))) {
                    assertThat(emptyEq.hasNext()).isFalse();
                    assertThatThrownBy(emptyEq::next).isInstanceOf(NoSuchElementException.class);
                }

                // Leave a ScanIterator AND an EmptyIterator OPEN when snap.close() runs -> snap.close() must close both cleanly
                ClosableIterator<Entry> unclosedScan = snap.scan(null, null);
                assertThat(unclosedScan.hasNext()).isTrue();
                ClosableIterator<Entry> unclosedEmpty = snap.scan(bytes("z"), bytes("z"));
                assertThat(unclosedEmpty.hasNext()).isFalse();

                snap.close();
                // After snap.close(), SnapshotScanIterator is closed and returns false cleanly
                assertThat(unclosedScan.hasNext()).isFalse();
                assertThatThrownBy(unclosedScan::next).isInstanceOf(NoSuchElementException.class);
            }
        }
    }

    @Test
    @DisplayName("Snapshot.close() wraps StorageException from open iterators, adds suppressed failures, and still unpins all tables")
    void testSnapshotClosePropagatesIteratorStorageExceptionAndStillUnpins(@TempDir Path tempDir) throws Exception {
        try (DefaultStorageEngine engine = EngineTestSupport.openEngine(tempDir, DatabaseOptions.defaults())) {
            AtomicInteger unpinCalls = new AtomicInteger();
            TableHandle failingUnpinHandle = unpinTrackingHandle(1L, unpinCalls, () -> new IllegalStateException("unpin-fail"));
            DiskStorageReader failingReader = cursorCloseFailingReader(
                    () -> new StorageException(ErrorCode.IO, "cursor-io-close-failure")
            );

            DefaultSnapshot snap = new DefaultSnapshot(
                    engine, 1L, new DefaultMemTable(), null, List.of(failingUnpinHandle), failingReader);
            snap.scan(null, null);
            snap.scan(null, null);

            assertThatThrownBy(snap::close)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Failed closing snapshot iterator")
                    .hasCauseInstanceOf(StorageException.class)
                    .satisfies(err -> {
                        assertThat(err.getSuppressed()).hasSize(2);
                        assertThat(err.getSuppressed()[0]).isInstanceOf(StorageException.class);
                        assertThat(err.getSuppressed()[1]).isInstanceOf(IllegalStateException.class)
                                .hasMessage("unpin-fail");
                    });
            assertThat(unpinCalls.get()).isEqualTo(1);
            assertThat(snap.isClosed()).isTrue();
        }
    }

    @Test
    @DisplayName("Snapshot.close() propagates handle.unpin() RuntimeException and attaches subsequent unpin failures as suppressed")
    void testSnapshotClosePropagatesMultipleUnpinFailures(@TempDir Path tempDir) throws Exception {
        try (DefaultStorageEngine engine = EngineTestSupport.openEngine(tempDir, DatabaseOptions.defaults())) {
            AtomicInteger unpinCalls = new AtomicInteger();
            TableHandle h1 = unpinTrackingHandle(1L, unpinCalls, () -> new IllegalStateException("unpin-first"));
            TableHandle h2 = unpinTrackingHandle(2L, unpinCalls, () -> new IllegalArgumentException("unpin-second"));

            DefaultSnapshot snap = new DefaultSnapshot(
                    engine, 1L, new DefaultMemTable(), null, List.of(h1, h2),
                    cursorCloseFailingReader(null));

            assertThatThrownBy(snap::close)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("unpin-first")
                    .satisfies(err -> {
                        assertThat(err.getSuppressed()).hasSize(1);
                        assertThat(err.getSuppressed()[0]).isInstanceOf(IllegalArgumentException.class)
                                .hasMessage("unpin-second");
                    });
            assertThat(unpinCalls.get()).isEqualTo(2);
            assertThat(snap.isClosed()).isTrue();
        }
    }

    private static DiskStorageReader cursorCloseFailingReader(
            Supplier<StorageException> storageErrorSupplier
    ) {
        return new DiskStorageReader() {
            @Override
            public Optional<InternalRecord> search(List<TableHandle> pinnedTables, ByteKey key) {
                return Optional.empty();
            }

            @Override
            public Optional<InternalRecord> search(List<TableHandle> pinnedTables, ByteKey key, long maxSequence) {
                return Optional.empty();
            }

            @Override
            public RecordCursor scanDisk(List<TableHandle> pinnedTables, ByteKey fromKey, ByteKey toKey) {
                return scanDisk(pinnedTables, fromKey, toKey, Long.MAX_VALUE);
            }

            @Override
            public RecordCursor scanDisk(List<TableHandle> pinnedTables, ByteKey fromKey, ByteKey toKey, long maxSequence) {
                return new RecordCursor() {
                    @Override public boolean advance() { return false; }
                    @Override public InternalRecord current() { throw new NoSuchElementException(); }
                    @Override
                    public void close() throws StorageException {
                        if (storageErrorSupplier != null) {
                            throw storageErrorSupplier.get();
                        }
                    }
                };
            }
        };
    }

    private static TableHandle unpinTrackingHandle(
            long id,
            AtomicInteger unpinCalls,
            Supplier<RuntimeException> unpinError
    ) {
        TableHandle base = TestSupport.stubTable(id, 1L, 1L, 0L, 0L);
        return new TableHandle() {
            @Override public long id() { return base.id(); }
            @Override public long minSequence() { return base.minSequence(); }
            @Override public long maxSequence() { return base.maxSequence(); }
            @Override public long recordCount() { return base.recordCount(); }
            @Override public long fileSize() { return base.fileSize(); }
            @Override public long indexBytes() { return base.indexBytes(); }
            @Override public void pin() {}
            @Override
            public void unpin() {
                unpinCalls.incrementAndGet();
                throw unpinError.get();
            }
            @Override public boolean isClosed() { return false; }
            @Override public Optional<InternalRecord> get(ByteKey key) throws StorageException { return base.get(key); }
            @Override public RecordCursor scan(ByteKey fromKey, ByteKey toKey) throws StorageException { return base.scan(fromKey, toKey); }
            @Override public List<RangeTombstone> rangeTombstones() throws StorageException { return base.rangeTombstones(); }
            @Override public void close() {}
        };
    }
}

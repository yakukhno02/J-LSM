package io.jlsm.engine;

import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.DurabilityMode;
import io.jlsm.api.ErrorCode;
import io.jlsm.api.StorageException;
import io.jlsm.compaction.Compactor;
import io.jlsm.compaction.SizeTieredCompactionPlanner;
import io.jlsm.internal.io.ChannelIO;
import io.jlsm.internal.io.LockHandle;
import io.jlsm.internal.io.StandardStorageIO;
import io.jlsm.internal.io.StorageIO;
import io.jlsm.internal.model.ByteKey;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RecordCursor;
import io.jlsm.manifest.ManifestSnapshot;
import io.jlsm.manifest.TableMeta;
import io.jlsm.manifest.WalMeta;
import io.jlsm.sst.DefaultSSTableFlusher;
import io.jlsm.sst.TableHandle;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EngineBoundariesAndLifecycleTest {

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("get() unpins live tables so subsequent compaction deletes obsolete .sst files from disk")
    void getUnpinsLiveTablesAllowingObsoleteSstDeletionAfterCompaction(@TempDir Path dir) throws Exception {
        DatabaseOptions opts = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withMemtableBytes(4096L)
                .withCompactionTrigger(10);

        try (DefaultStorageEngine engine = EngineTestSupport.openEngine(dir, opts)) {
            engine.put(bytes("k1"), bytes("v1-" + "x".repeat(40)));
            engine.rotateMemTable();
            engine.flushImmutableMemTable();

            engine.put(bytes("k2"), bytes("v2-" + "y".repeat(40)));
            engine.rotateMemTable();
            engine.flushImmutableMemTable();

            assertThat(engine.liveTables()).hasSize(2);
            List<Path> oldPaths = new ArrayList<>();
            for (TableHandle h : engine.liveTables()) {
                oldPaths.add(dir.resolve(RecoveryManager.sstFileName(h.id())));
            }

            // Read via get() which pins live tables and MUST unpin them in finally
            assertThat(engine.get(bytes("k1"))).isEqualTo(bytes("v1-" + "x".repeat(40)));
            assertThat(engine.get(bytes("k2"))).isEqualTo(bytes("v2-" + "y".repeat(40)));

            engine.triggerCompactionSync();
            assertThat(engine.liveTables()).hasSize(1);
            assertThat(engine.obsoleteTablePaths()).isEmpty();
            for (Path oldPath : oldPaths) {
                assertThat(Files.exists(oldPath))
                        .as("Obsolete SSTable %s must be deleted once get() unpinned it", oldPath.getFileName())
                        .isFalse();
            }
        }
    }

    @Test
    @DisplayName("Opening 2nd compaction output failure closes 1st opened output, deletes .sst outputs, and unpins inputs")
    void failedSecondOutputOpenInCompactionCleansUpFirstOutputAndUnpinsInputs(@TempDir Path dir) throws Exception {
        StorageIO baseIo = new StandardStorageIO();
        AtomicLong failOpenTableId = new AtomicLong(-1L);
        StorageIO io = new StorageIO() {
            @Override
            public ChannelIO openRead(Path file) throws IOException {
                long failId = failOpenTableId.get();
                if (failId > 0 && file.getFileName().toString().equals(RecoveryManager.sstFileName(failId))) {
                    throw new IOException("simulated failure opening 2nd compacted SSTable");
                }
                return baseIo.openRead(file);
            }
            @Override public ChannelIO createNew(Path file) throws IOException { return baseIo.createNew(file); }
            @Override public ChannelIO openReadWrite(Path file) throws IOException { return baseIo.openReadWrite(file); }
            @Override public void atomicMove(Path s, Path t) throws IOException { baseIo.atomicMove(s, t); }
            @Override public void syncDirectory(Path d) throws IOException { baseIo.syncDirectory(d); }
            @Override public void deleteIfExists(Path f) throws IOException { baseIo.deleteIfExists(f); }
            @Override public LockHandle acquireLock(Path f) throws IOException { return baseIo.acquireLock(f); }
        };

        DatabaseOptions opts = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withCompactionTrigger(10);
        RecoveryResult rec = new RecoveryManager(io, dir, opts).recover();

        Compactor twoPartCompactor = new Compactor() {
            final DefaultSSTableFlusher flusher = new DefaultSSTableFlusher(dir, baseIo);

            @Override
            public java.util.Optional<TableMeta> build(long outputFileId, List<TableHandle> inputs, boolean retainTombstones) throws StorageException {
                return java.util.Optional.of(flusher.build(outputFileId, new SingleRecordCursor(InternalRecord.put(ByteKey.copyOf(bytes("a")), bytes("1"), 1L))));
            }

            @Override
            public List<TableMeta> buildSplit(
                    LongSupplier nextOutputFileId,
                    List<TableHandle> inputs,
                    boolean retainTombstones,
                    long targetFileSizeBytes
            ) throws StorageException {
                long id1 = nextOutputFileId.getAsLong();
                long id2 = nextOutputFileId.getAsLong();
                TableMeta m1 = flusher.build(id1, new SingleRecordCursor(InternalRecord.put(ByteKey.copyOf(bytes("a")), bytes("1"), 1L)));
                TableMeta m2 = flusher.build(id2, new SingleRecordCursor(InternalRecord.put(ByteKey.copyOf(bytes("b")), bytes("2"), 2L)));
                failOpenTableId.set(id2);
                return List.of(m1, m2);
            }
        };

        try (DefaultStorageEngine engine = new DefaultStorageEngine(
                io, dir, opts, rec, twoPartCompactor, new SizeTieredCompactionPlanner(10, Compactor.DEFAULT_TARGET_FILE_SIZE))) {
            engine.put(bytes("a"), bytes("1"));
            engine.rotateMemTable();
            engine.flushImmutableMemTable();
            engine.put(bytes("b"), bytes("2"));
            engine.rotateMemTable();
            engine.flushImmutableMemTable();

            assertThat(engine.liveTables()).hasSize(2);
            Path in1 = dir.resolve(RecoveryManager.sstFileName(engine.liveTables().get(0).id()));
            Path in2 = dir.resolve(RecoveryManager.sstFileName(engine.liveTables().get(1).id()));

            assertThatThrownBy(() -> engine.performCompaction(true))
                    .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.IO));

            long secondOutId = failOpenTableId.get();
            assertThat(secondOutId).isGreaterThan(0);
            assertThat(Files.exists(dir.resolve(RecoveryManager.sstFileName(secondOutId)))).isFalse();
            assertThat(Files.exists(dir.resolve(RecoveryManager.sstFileName(secondOutId - 1)))).isFalse();
            // Original input SSTables remain intact and unpinned
            assertThat(Files.exists(in1)).isTrue();
            assertThat(Files.exists(in2)).isTrue();
        }
    }

    @Test
    @DisplayName("rotateMemTable() increments MANIFEST epoch by +1 and seals ONLY the previous active WAL")
    void rotateMemTableIncrementsManifestEpochAndSealsPreviousWal(@TempDir Path dir) throws Exception {
        DatabaseOptions opts = DatabaseOptions.defaults().withDurabilityMode(DurabilityMode.BUFFERED);
        try (DefaultStorageEngine engine = EngineTestSupport.openEngine(dir, opts)) {
            engine.put(bytes("k"), bytes("v"));
            long walBefore = engine.activeWalId();
            ManifestSnapshot snapBefore = engine.manifestStore().currentSnapshot();

            engine.rotateMemTable();

            long walAfter = engine.activeWalId();
            ManifestSnapshot snapAfter = engine.manifestStore().currentSnapshot();

            assertThat(walAfter).isNotEqualTo(walBefore);
            assertThat(snapAfter.epoch()).isEqualTo(snapBefore.epoch() + 1L);
            assertThat(snapAfter.walList().entries()).contains(
                    new WalMeta(walBefore, true),
                    new WalMeta(walAfter, false)
            );
        }
    }

    @Test
    @DisplayName("enforceStorageLimits checks exact maxIndexBytes and maxLiveTables/compactionTrigger boundaries")
    void enforceStorageLimitsExactBoundaries(@TempDir Path root) throws Exception {
        // 1. Exact maxIndexBytes boundary: totalIndexBytes == maxIndexBytes succeeds; maxIndexBytes - 1 triggers LIMIT_EXCEEDED
        Path dirIdx = root.resolve("idx-boundary");
        Files.createDirectories(dirIdx);
        DatabaseOptions seedOpts = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withCompactionTrigger(10);

        long exactIdxBytes;
        try (DefaultStorageEngine seed = EngineTestSupport.openEngine(dirIdx, seedOpts)) {
            seed.put(bytes("unique_k1"), bytes("v1"));
            seed.put(bytes("unique_k2"), bytes("v2"));
            seed.rotateMemTable();
            seed.flushImmutableMemTable();
            exactIdxBytes = seed.totalIndexBytes();
            assertThat(exactIdxBytes).isGreaterThan(0L);
        }

        // totalIndexBytes == maxIndexBytes -> NOT over index limit
        try (DefaultStorageEngine atLimit = EngineTestSupport.openEngine(
                dirIdx, seedOpts.withMaxIndexBytes(exactIdxBytes))) {
            atLimit.put(bytes("extra"), bytes("ok"));
            assertThat(atLimit.metrics().compactionCount()).isZero();
        }

        // totalIndexBytes > maxIndexBytes -> runs compaction and throws LIMIT_EXCEEDED since compacted table retains same index bytes
        try (DefaultStorageEngine overLimit = EngineTestSupport.openEngine(
                dirIdx, seedOpts.withMaxIndexBytes(exactIdxBytes - 1L))) {
            assertThatThrownBy(() -> overLimit.put(bytes("extra2"), bytes("fail")))
                    .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.LIMIT_EXCEEDED));
            assertThat(overLimit.metrics().compactionCount()).isGreaterThanOrEqualTo(1L);
        }

        // 2. maxLiveTables boundary: liveTables == maxLiveTables - 1 does not trigger compaction,
        //    whereas liveTables == maxLiveTables == compactionTrigger triggers compaction.
        Path dirTables = root.resolve("tables-boundary");
        Files.createDirectories(dirTables);
        DatabaseOptions tableOpts = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withMemtableBytes(256L)
                .withCompactionTrigger(2)
                .withMaxLiveTables(2);
        try (DefaultStorageEngine tblDb = EngineTestSupport.openEngine(dirTables, tableOpts)) {
            tblDb.put(bytes("t_0"), bytes("v_" + "x".repeat(40)));
            tblDb.rotateMemTable();
            tblDb.flushImmutableMemTable();
            assertThat(tblDb.liveTables()).hasSize(1);
            assertThat(tblDb.metrics().compactionCount()).isZero();

            // Write 2nd table to reach liveTables == maxLiveTables == 2 -> triggers compaction
            tblDb.put(bytes("t_1"), bytes("v_" + "y".repeat(40)));
            tblDb.rotateMemTable();
            tblDb.flushImmutableMemTable();
            tblDb.awaitBackgroundTasks();
            assertThat(tblDb.metrics().compactionCount()).isGreaterThanOrEqualTo(1L);
        }
    }

    private static final class SingleRecordCursor implements RecordCursor {
        private final InternalRecord rec;
        private int state = 0;

        SingleRecordCursor(InternalRecord rec) {
            this.rec = rec;
        }

        @Override
        public boolean advance() {
            if (state == 0) {
                state = 1;
                return true;
            }
            state = 2;
            return false;
        }

        @Override
        public InternalRecord current() {
            return rec;
        }

        @Override
        public void close() {}
    }

    @Test
    @DisplayName("Exercises Leveled strategy, deleteRange boundaries/WAL recovery, scan slot/snapshot limits, multi-snapshot pruning, and metrics")
    void leveledStrategyDeleteRangeScanLimitsAndSnapshotPruning(@TempDir Path root) throws Exception {
        // 1. Leveled compaction strategy setup & deleteRange validation + recovery
        Path leveledDir = root.resolve("leveled-eng");
        Files.createDirectories(leveledDir);
        DatabaseOptions leveledOpts = DatabaseOptions.defaults()
                .withCompactionStrategy(io.jlsm.api.CompactionStrategy.LEVELED)
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withMemtableBytes(4096L)
                .withCompactionTrigger(2)
                .withMaxOpenScans(2);

        try (DefaultStorageEngine engine = EngineTestSupport.openEngine(leveledDir, leveledOpts)) {
            assertThat(engine.compactionPlanner()).isInstanceOf(io.jlsm.compaction.LeveledCompactionPlanner.class);
            assertThat(engine.maxTableSequence()).isZero();

            assertThatThrownBy(() -> engine.deleteRange(bytes("k"), bytes("k")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> engine.deleteRange(bytes("z"), bytes("a")))
                    .isInstanceOf(IllegalArgumentException.class);

            engine.put(bytes("a"), bytes("1"));
            engine.put(bytes("b"), bytes("2"));
            engine.put(bytes("c"), bytes("3"));
            engine.deleteRange(bytes("a"), bytes("c")); // leaves "c"
            assertThat(engine.get(bytes("a"))).isNull();
            assertThat(engine.get(bytes("b"))).isNull();
            assertThat(engine.get(bytes("c"))).isEqualTo(bytes("3"));
            assertThat(engine.metrics().deletesCount()).isEqualTo(1L);

            // maxOpenScans limit enforced & released cleanly on close()
            var scan1 = engine.scan(null, null);
            var scan2 = engine.scan(bytes("a"), bytes("z"));
            assertThatThrownBy(() -> engine.scan(null, null))
                    .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.LIMIT_EXCEEDED));
            scan1.close();
            try (var scan3 = engine.scan(null, null)) {
                assertThat(scan3.hasNext()).isTrue();
            }
            scan2.close();

            // Over-limit scan bounds
            assertThatThrownBy(() -> engine.scan(new byte[4064], null))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> engine.scan(null, new byte[4064]))
                    .isInstanceOf(IllegalArgumentException.class);
        }

        // Reopen recovers deleteRange from WAL cleanly
        try (DefaultStorageEngine reopened = EngineTestSupport.openEngine(leveledDir, leveledOpts)) {
            assertThat(reopened.get(bytes("a"))).isNull();
            assertThat(reopened.get(bytes("b"))).isNull();
            assertThat(reopened.get(bytes("c"))).isEqualTo(bytes("3"));
        }

        // 2. Concurrent snapshots pruning + immutableMemTable metrics + maxSnapshotBytes boundary + maxTableSequence after flush
        Path snapDir = root.resolve("snap-prune");
        Files.createDirectories(snapDir);
        DatabaseOptions snapOpts = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withMemtableBytes(64L * 1024)
                .withMaxSnapshotBytes(1_500L)
                .withMaxOpenScans(4);
        try (DefaultStorageEngine eng = EngineTestSupport.openEngine(snapDir, snapOpts)) {
            eng.put(bytes("k1"), bytes("v1-" + "A".repeat(200)));
            var s1 = eng.snapshot();
            eng.put(bytes("k1"), bytes("v2-" + "B".repeat(200)));
            var s2 = eng.snapshot();
            eng.put(bytes("k1"), bytes("v3-" + "C".repeat(200)));
            eng.rotateMemTable();
            assertThat(eng.immutableMemTable()).isNotNull();
            assertThat(eng.metrics().immutableMemTableBytes()).isGreaterThan(0L);
            var mRot = eng.metrics();
            assertThat(mRot.activeMemTableBytes()).isGreaterThanOrEqualTo(0L);
            assertThat(mRot.totalMemoryBytes()).isEqualTo(mRot.activeMemTableBytes() + mRot.immutableMemTableBytes());

            eng.flushImmutableMemTable();
            assertThat(eng.maxTableSequence()).isGreaterThan(0L);
            assertThat(eng.metrics().liveTablesCount()).isEqualTo(1);
            assertThat(eng.metrics().totalSSTableBytes()).isGreaterThan(0L);
            assertThat(eng.metrics().totalWalBytes()).isGreaterThan(0L);

            // Closing s1 while s2 remains open exercises sortedOpenSnapshotSequencesLocked + pruneHistory
            s1.close();
            assertThat(s2.get(bytes("k1"))).isEqualTo(bytes("v2-" + "B".repeat(200)));
            s2.close();

            // Exhaust maxSnapshotBytes via repeated snapshots -> LIMIT_EXCEEDED
            List<io.jlsm.api.Snapshot> held = new ArrayList<>();
            try {
                assertThatThrownBy(() -> {
                    for (int i = 0; i < 200; i++) {
                        held.add(eng.snapshot());
                    }
                }).isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.LIMIT_EXCEEDED));
            } finally {
                for (var h : held) {
                    h.close();
                }
            }
            // Also scan() increments/decrements activeScanCount when openSnapshotLocked throws LIMIT_EXCEEDED
            DatabaseOptions tightSnapOpts = DatabaseOptions.defaults().withMaxSnapshotBytes(1L);
            // Put > 1B into tight engine
            Path tightDir = root.resolve("tight-snap");
            Files.createDirectories(tightDir);
            try (DefaultStorageEngine tight = EngineTestSupport.openEngine(tightDir, tightSnapOpts)) {
                tight.put(bytes("x"), bytes("yyyyyyyyyyyyyyyyyyyy"));
                assertThatThrownBy(() -> tight.scan(null, null))
                        .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.LIMIT_EXCEEDED));
                assertThat(tight.metrics().activeScansCount()).isZero();
            }
        }
    }
}

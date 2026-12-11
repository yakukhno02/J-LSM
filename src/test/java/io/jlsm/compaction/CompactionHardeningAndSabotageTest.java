package io.jlsm.compaction;

import io.jlsm.api.CompactionStrategy;
import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.DurabilityMode;
import io.jlsm.api.ErrorCode;
import io.jlsm.api.KVDatabase;
import io.jlsm.api.StorageException;
import io.jlsm.internal.io.ChannelIO;
import io.jlsm.internal.io.LockHandle;
import io.jlsm.internal.io.StandardStorageIO;
import io.jlsm.internal.io.StorageIO;
import io.jlsm.internal.model.ByteKey;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RangeTombstone;
import io.jlsm.internal.model.RecordCursor;
import io.jlsm.manifest.TableMeta;
import io.jlsm.sst.DefaultSSTableFlusher;
import io.jlsm.sst.DefaultTableHandle;
import io.jlsm.sst.TableHandle;
import io.jlsm.testutil.TestSupport;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CompactionHardeningAndSabotageTest {

    @TempDir
    Path tempDir;

    @Test
    @DisplayName("Bug 15: SizeTieredCompactionPlanner does not compact idle DB with full-sized >=target tables")
    void testSizeTieredSkipsIdleFullSizedTables() {
        SizeTieredCompactionPlanner planner = new SizeTieredCompactionPlanner(4, 2L * 1024 * 1024);

        TableHandle t1 = TestSupport.stubTable(1L, 1L, 100L, 1000L, 2L * 1024 * 1024, "a", "f");
        TableHandle t2 = TestSupport.stubTable(2L, 101L, 200L, 1000L, 2L * 1024 * 1024, "g", "l");
        TableHandle t3 = TestSupport.stubTable(3L, 201L, 300L, 1000L, 2L * 1024 * 1024, "m", "r");
        TableHandle t4 = TestSupport.stubTable(4L, 301L, 400L, 1000L, 2L * 1024 * 1024, "s", "z");
        assertThat(planner.plan(List.of(t1, t2, t3, t4))).isEmpty();

        // Even with 1 small table alongside 3 full tables, compactable count (1) < minTablesPerTier (4) -> empty
        TableHandle small = TestSupport.stubTable(5L, 401L, 410L, 10L, 8192L, "k", "k2");
        assertThat(planner.plan(List.of(t1, t2, t3, small))).isEmpty();
    }

    @Test
    @DisplayName("Sabotage 24: SizeTiered orders by sequence (not fileId) and evaluates includesBaseGeneration against all live tables")
    void testSabotage24HighFileIdLowSequence() {
        SizeTieredCompactionPlanner planner = new SizeTieredCompactionPlanner(
                3, 8, 512L * 1024, 4096L, 0.5, 1.5);

        // Oldest table has HUGE fileId=999 and large size (>= target), newer tables have LOW fileIds 1..3
        TableHandle oldestHighId = TestSupport.stubTable(999L, 1L, 50L, 500L, 1024L * 1024, "a", "z");
        TableHandle newer1 = TestSupport.stubTable(1L, 100L, 110L, 10L, 16384L, "a", "d");
        TableHandle newer2 = TestSupport.stubTable(2L, 120L, 130L, 10L, 16384L, "e", "h");
        TableHandle newer3 = TestSupport.stubTable(3L, 140L, 150L, 10L, 16384L, "i", "l");

        Optional<CompactionPlan> planOpt = planner.plan(List.of(newer3, newer1, oldestHighId, newer2));
        assertThat(planOpt).isPresent();
        CompactionPlan plan = planOpt.get();
        assertThat(plan.selectedTables()).containsExactly(newer1, newer2, newer3);
        assertThat(plan.includesBaseGeneration()).isFalse();
        assertThat(plan.retainTombstones()).isTrue();
    }

    @Test
    @DisplayName("Bug 14 & H14: LeveledCompactionPlanner retains tombstones when unselected older table exists on targetLevel")
    void testLeveledTargetLevelOlderTablePreventsTombstonePurge() throws Exception {
        LeveledCompactionPlanner planner = new LeveledCompactionPlanner(2, 100_000L);

        // Target level L1 has two tables: l1_oldest (selected due to overlap) and l1_older_unselected (disjoint keys, minSeq=50)
        TableHandle l1OldOverlap = TestSupport.stubTable(1L, 1L, 40L, 5L, 4096L, "a", "d");
        TableHandle l1OlderDisjoint = TestSupport.stubTable(2L, 50L, 80L, 5L, 4096L, "p", "z");
        planner.assignLevel(1L, 1);
        planner.assignLevel(2L, 1);

        // L0 tables overlap ONLY l1_oldest ("a".."d"), with maxSeq=200 > l1OlderDisjoint.minSeq (50)
        TableHandle l0_1 = TestSupport.stubTable(3L, 100L, 150L, 5L, 4096L, "b", "c");
        TableHandle l0_2 = TestSupport.stubTable(4L, 151L, 200L, 5L, 4096L, "c", "d");

        Optional<CompactionPlan> planOpt = planner.plan(List.of(l1OldOverlap, l1OlderDisjoint, l0_1, l0_2));
        assertThat(planOpt).isPresent();
        CompactionPlan plan = planOpt.get();
        assertThat(plan.selectedTables()).containsExactly(l1OldOverlap, l0_1, l0_2);
        assertThat(plan.selectedTables()).doesNotContain(l1OlderDisjoint);
        // Bug 14: unselected older table on targetLevel itself MUST force retainTombstones = true
        assertThat(plan.includesBaseGeneration()).isFalse();
        assertThat(plan.retainTombstones()).isTrue();

        // Also verify level persistence and restoration across LEVELED database close/reopen
        DatabaseOptions opts = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withMemtableBytes(512L)
                .withCompactionTrigger(2)
                .withCompactionStrategy(CompactionStrategy.LEVELED);
        try (KVDatabase db = KVDatabase.open(tempDir, opts)) {
            for (int i = 0; i < 60; i++) {
                db.put(TestSupport.utf8(String.format("k-%03d", i)), TestSupport.utf8("v-" + i));
            }
        }
        try (KVDatabase reopened = KVDatabase.open(tempDir, opts)) {
            assertThat(reopened.get(TestSupport.utf8("k-000"))).isEqualTo(TestSupport.utf8("v-0"));
            assertThat(reopened.metrics().liveTablesCount()).isGreaterThanOrEqualTo(1);
        }
    }

    @Test
    @DisplayName("Sabotage 31 & Cluster G: buildSplit partitions 3000 records under target size without splitting same key across boundary")
    void testSabotage31AndBuildSplitSameKeyBoundary() throws Exception {
        StandardStorageIO io = new StandardStorageIO();
        DefaultSSTableFlusher flusher = new DefaultSSTableFlusher(tempDir, io);
        DefaultCompactor compactor = new DefaultCompactor(tempDir, io);

        // 1. Create 3,000 small records across 2 SSTables and split into <= 32KB files
        List<InternalRecord> batchA = new ArrayList<>();
        List<InternalRecord> batchB = new ArrayList<>();
        for (int i = 0; i < 3000; i++) {
            ByteKey key = TestSupport.byteKey(String.format("k-%05d", i));
            InternalRecord rec = InternalRecord.put(key, TestSupport.utf8("val-" + i), i + 1L);
            if ((i & 1) == 0) {
                batchA.add(rec);
            } else {
                batchB.add(rec);
            }
        }
        TableMeta mA = flusher.build(1L, TestSupport.listCursor(batchA));
        TableMeta mB = flusher.build(2L, TestSupport.listCursor(batchB));

        long targetBytes = 32L * 1024L;
        AtomicLong nextId = new AtomicLong(100L);
        try (DefaultTableHandle hA = DefaultTableHandle.open(io, flusher.sstPath(1L), mA);
             DefaultTableHandle hB = DefaultTableHandle.open(io, flusher.sstPath(2L), mB)) {
            List<TableMeta> splits = compactor.buildSplit(nextId::getAndIncrement, List.of(hA, hB), false, targetBytes);
            assertThat(splits.size()).isBetween(3, 6);

            long totalRecords = 0L;
            ByteKey prevLastKey = null;
            for (int idx = 0; idx < splits.size(); idx++) {
                TableMeta part = splits.get(idx);
                assertThat(part.fileSize()).isLessThanOrEqualTo(targetBytes);
                if (idx < splits.size() - 1) {
                    assertThat(part.fileSize()).isGreaterThan(targetBytes / 2);
                }
                totalRecords += part.recordCount();
                try (DefaultTableHandle hOut = DefaultTableHandle.open(io, flusher.sstPath(part.tableId()), part)) {
                    ByteKey firstKey = hOut.firstKey().orElseThrow();
                    ByteKey lastKey = hOut.lastKey().orElseThrow();
                    if (prevLastKey != null) {
                        assertThat(prevLastKey.compareTo(firstKey)).isLessThan(0);
                    }
                    prevLastKey = lastKey;
                }
            }
            assertThat(totalRecords).isEqualTo(3000L);
        }

        // 2. Cluster G: Put(k_same) + RangeDelete(k_same..z) during minor compaction must NEVER be split into different SSTables
        List<InternalRecord> dupKeyInputs = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            dupKeyInputs.add(InternalRecord.put(
                    TestSupport.byteKey(String.format("b-%03d", i)),
                    TestSupport.utf8("payload-" + "X".repeat(80)),
                    i + 1L));
        }
        TableMeta mDup1 = flusher.build(10L, TestSupport.listCursor(dupKeyInputs));
        TableMeta mDup2 = flusher.build(11L, TestSupport.listCursor(List.of(
                InternalRecord.put(TestSupport.byteKey("b-039"), TestSupport.utf8("newest-" + "Y".repeat(400)), 500L),
                InternalRecord.rangeDelete(TestSupport.byteKey("b-039"), TestSupport.byteKey("c-999"), 490L),
                InternalRecord.put(TestSupport.byteKey("z-last"), TestSupport.utf8("tail"), 501L)
        )));

        try (DefaultTableHandle hd1 = DefaultTableHandle.open(io, flusher.sstPath(10L), mDup1);
             DefaultTableHandle hd2 = DefaultTableHandle.open(io, flusher.sstPath(11L), mDup2)) {
            List<TableMeta> dupSplits = compactor.buildSplit(nextId::getAndIncrement, List.of(hd1, hd2), true, 4600L);
            assertThat(dupSplits).hasSizeGreaterThanOrEqualTo(2);

            ByteKey prevLast = null;
            for (TableMeta part : dupSplits) {
                try (DefaultTableHandle hp = DefaultTableHandle.open(io, flusher.sstPath(part.tableId()), part)) {
                    ByteKey first = hp.firstKey().orElseThrow();
                    ByteKey last = hp.lastKey().orElseThrow();
                    if (prevLast != null) {
                        assertThat(prevLast.compareTo(first)).isLessThan(0);
                    }
                    prevLast = last;
                }
            }
        }
    }

    @Test
    @DisplayName("H16: DefaultCompactor releases opened input cursors cleanly when rangeTombstones() throws CORRUPTION")
    void testCompactorReleasesCursorPinsWhenRangeTombstonesThrows() throws Exception {
        StandardStorageIO io = new StandardStorageIO();
        DefaultSSTableFlusher flusher = new DefaultSSTableFlusher(tempDir, io);
        DefaultCompactor compactor = new DefaultCompactor(tempDir, io);

        TableMeta m1 = flusher.build(20L, TestSupport.listCursor(List.of(
                InternalRecord.put(TestSupport.byteKey("k1"), TestSupport.utf8("v1"), 1L))));
        DefaultTableHandle h1 = DefaultTableHandle.open(io, flusher.sstPath(20L), m1);

        TableHandle failingRangeHandle = new TableHandle() {
            @Override public long id() { return 21L; }
            @Override public long minSequence() { return 2L; }
            @Override public long maxSequence() { return 2L; }
            @Override public long recordCount() { return 1L; }
            @Override public long fileSize() { return 4096L; }
            @Override public long indexBytes() { return 0L; }
            @Override public void pin() {}
            @Override public void unpin() {}
            @Override public boolean isClosed() { return false; }
            @Override public Optional<InternalRecord> get(ByteKey key) { return Optional.empty(); }
            @Override public RecordCursor scan(ByteKey fromKey, ByteKey toKey) { return TestSupport.listCursor(List.of()); }
            @Override public List<RangeTombstone> rangeTombstones() throws StorageException {
                throw new StorageException(ErrorCode.CORRUPTION, "corrupted tombstone block");
            }
            @Override public void close() {}
        };

        assertThatThrownBy(() -> compactor.build(30L, List.of(h1, failingRangeHandle), false))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));
        assertThatThrownBy(() -> compactor.buildSplit(() -> 31L, List.of(h1, failingRangeHandle), false, 8192L))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));

        h1.close();
        assertThat(h1.isClosed()).isTrue();
    }

    @Test
    @DisplayName("H18 / Bug 18: buildSplit deletes all produced .sst files if 2nd partition fails at syncDirectory")
    void testBuildSplitCleansUpAllTablesWhenSecondPartitionSyncDirectoryFails() throws Exception {
        StandardStorageIO baseIo = new StandardStorageIO();
        AtomicInteger syncCalls = new AtomicInteger(0);
        StorageIO failSecondSyncIo = new StorageIO() {
            @Override public ChannelIO openRead(Path file) throws IOException { return baseIo.openRead(file); }
            @Override public ChannelIO createNew(Path file) throws IOException { return baseIo.createNew(file); }
            @Override public ChannelIO openReadWrite(Path file) throws IOException { return baseIo.openReadWrite(file); }
            @Override public void atomicMove(Path source, Path target) throws IOException { baseIo.atomicMove(source, target); }
            @Override public void syncDirectory(Path directory) throws IOException {
                if (syncCalls.incrementAndGet() == 2) {
                    throw new IOException("FaultInjection: simulated syncDirectory failure on 2nd partition");
                }
                baseIo.syncDirectory(directory);
            }
            @Override public void deleteIfExists(Path file) throws IOException { baseIo.deleteIfExists(file); }
            @Override public LockHandle acquireLock(Path lockFile) throws IOException { return baseIo.acquireLock(lockFile); }
        };

        DefaultSSTableFlusher flusher = new DefaultSSTableFlusher(tempDir, baseIo);
        List<InternalRecord> batch = new ArrayList<>();
        for (int i = 0; i < 160; i++) {
            batch.add(InternalRecord.put(
                    TestSupport.byteKey(String.format("k-%04d", i)),
                    TestSupport.utf8("payload-" + "P".repeat(40)),
                    i + 1L));
        }
        TableMeta srcMeta = flusher.build(40L, TestSupport.listCursor(batch));
        DefaultCompactor failCompactor = new DefaultCompactor(tempDir, failSecondSyncIo, 4600L);

        AtomicLong nextOutId = new AtomicLong(700L);
        try (DefaultTableHandle srcHandle = DefaultTableHandle.open(baseIo, flusher.sstPath(40L), srcMeta)) {
            assertThatThrownBy(() -> failCompactor.buildSplit(nextOutId::getAndIncrement, List.of(srcHandle), false))
                    .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.IO));
        }

        assertThat(Files.exists(flusher.sstPath(700L))).isFalse();
        assertThat(Files.exists(flusher.sstPath(701L))).isFalse();
        assertThat(Files.exists(flusher.tmpPath(701L))).isFalse();
    }
}

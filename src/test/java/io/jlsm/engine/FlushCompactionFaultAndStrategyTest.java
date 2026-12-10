package io.jlsm.engine;

import io.jlsm.api.ClosableIterator;
import io.jlsm.api.CompactionStrategy;
import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.DurabilityMode;
import io.jlsm.api.Entry;
import io.jlsm.api.ErrorCode;
import io.jlsm.api.KVDatabase;
import io.jlsm.api.Snapshot;
import io.jlsm.api.StorageException;
import io.jlsm.cli.JLsmCli;
import io.jlsm.compaction.CompactionPlan;
import io.jlsm.compaction.CompactionPlanner;
import io.jlsm.compaction.Compactor;
import io.jlsm.compaction.LeveledCompactionPlanner;
import io.jlsm.internal.io.ChannelIO;
import io.jlsm.internal.io.FaultInjectingStorage;
import io.jlsm.internal.io.LockHandle;
import io.jlsm.internal.io.StandardStorageIO;
import io.jlsm.internal.io.StorageIO;
import io.jlsm.internal.model.ByteKey;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RecordCursor;
import io.jlsm.internal.model.RecordKind;
import io.jlsm.manifest.DefaultManifestStore;
import io.jlsm.manifest.ManifestSnapshot;
import io.jlsm.manifest.ManifestStore;
import io.jlsm.manifest.TableMeta;
import io.jlsm.manifest.WalMeta;
import io.jlsm.sst.DefaultSSTableFlusher;
import io.jlsm.sst.TableHandle;
import io.jlsm.wal.DefaultWalWriter;
import io.jlsm.wal.WalLog;
import io.jlsm.wal.WalWriter;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FlushCompactionFaultAndStrategyTest {

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static final class FlushControlStorage implements StorageIO {
        private final StorageIO delegate = new StandardStorageIO();
        volatile boolean failWalDelete;
        volatile boolean failTableOpen;
        volatile int failSyncDirectoryOnCall;
        volatile int failNthCall = -1;
        private int callCounter;
        private int syncDirCalls;

        @Override
        public ChannelIO openRead(Path file) throws IOException {
            tick();
            if (failTableOpen && file.getFileName().toString().endsWith(".sst")) {
                throw new IOException("simulated table open failure: " + file.getFileName());
            }
            return delegate.openRead(file);
        }

        @Override
        public ChannelIO createNew(Path file) throws IOException {
            tick();
            return delegate.createNew(file);
        }

        @Override
        public ChannelIO openReadWrite(Path file) throws IOException {
            tick();
            return delegate.openReadWrite(file);
        }

        @Override
        public void atomicMove(Path source, Path target) throws IOException {
            tick();
            delegate.atomicMove(source, target);
        }

        @Override
        public synchronized void syncDirectory(Path path) throws IOException {
            tick();
            if (failSyncDirectoryOnCall != 0 && ++syncDirCalls == failSyncDirectoryOnCall) {
                throw new IOException("simulated syncDirectory failure on call #" + syncDirCalls);
            }
            delegate.syncDirectory(path);
        }

        @Override
        public void deleteIfExists(Path file) throws IOException {
            tick();
            if (failWalDelete && file.getFileName().toString().endsWith(".wal")) {
                throw new IOException("simulated WAL delete failure: " + file.getFileName());
            }
            delegate.deleteIfExists(file);
        }

        @Override
        public LockHandle acquireLock(Path file) throws IOException {
            return delegate.acquireLock(file);
        }

        private synchronized void tick() throws IOException {
            callCounter++;
            if (failNthCall > 0 && callCounter == failNthCall) {
                throw new IOException("simulated failure at IO call #" + callCounter);
            }
        }

        synchronized void resetFaults() {
            failWalDelete = false;
            failTableOpen = false;
            failSyncDirectoryOnCall = 0;
            failNthCall = -1;
            syncDirCalls = 0;
        }
    }

    @Test
    @DisplayName("Cluster B: get, snapshot.get, and scan resolve highest sequence even when disk table is newer than listed WAL")
    void readRulesAgreeWhenDiskSequenceExceedsWalSequence(@TempDir Path dir) throws Exception {
        StorageIO storage = new StandardStorageIO();
        // Hand-craft WAL 1 with key k -> v1 at sequence 1
        Path walPath = WalLog.walPath(dir, 1L);
        try (WalWriter writer = DefaultWalWriter.create(storage.createNew(walPath), 1L, DurabilityMode.SYNC)) {
            writer.append(1L, RecordKind.PUT, bytes("k"), bytes("v1"));
        }

        // Hand-craft SSTable 2 with key k -> v2 at sequence 2
        List<InternalRecord> sstRecords = List.of(InternalRecord.put(ByteKey.copyOf(bytes("k")), bytes("v2"), 2L));
        TableMeta sstMeta = new DefaultSSTableFlusher(dir, storage).build(2L, new ListCursor(sstRecords));

        // MANIFEST lists WAL 1 (sealed) + SSTable 2
        Path manifestPath = dir.resolve(RecoveryManager.MANIFEST_FILE_NAME);
        try (ManifestStore store = DefaultManifestStore.open(
                storage.openReadWrite(manifestPath), manifestPath, ManifestSnapshot.empty())) {
            store.commit(new ManifestSnapshot(
                    1L, 3L, 2L,
                    List.of(new WalMeta(1L, true)),
                    List.of(sstMeta)
            ));
        }

        try (KVDatabase db = KVDatabase.open(dir, DatabaseOptions.defaults())) {
            assertThat(db.get(bytes("k"))).isEqualTo(bytes("v2"));
            try (Snapshot snap = db.snapshot()) {
                assertThat(snap.get(bytes("k"))).isEqualTo(bytes("v2"));
            }
            List<byte[]> scanned = new ArrayList<>();
            try (ClosableIterator<Entry> it = db.scan(null, null)) {
                while (it.hasNext()) {
                    scanned.add(it.next().value());
                }
            }
            assertThat(scanned).containsExactly(bytes("v2"));
        }
    }

    @Test
    @DisplayName("Sabotage 16: concurrent get() under continuous compaction never reads unpinned closed tables")
    void concurrentGetPinsLiveTablesBeforeUnlockUnderHeavyCompaction(@TempDir Path dir) throws Exception {
        DatabaseOptions opts = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withMemtableBytes(512L)
                .withCompactionTrigger(2)
                .withMaxLiveTables(8);

        try (DefaultStorageEngine db = EngineTestSupport.openEngine(dir, opts)) {
            for (int i = 0; i < 40; i++) {
                db.put(bytes("hot-" + i), new byte[120]);
            }
            db.rotateMemTable();
            db.flushImmutableMemTable();

            AtomicBoolean stop = new AtomicBoolean(false);
            ExecutorService pool = Executors.newFixedThreadPool(4);
            try {
                List<Future<?>> readers = new ArrayList<>();
                for (int r = 0; r < 3; r++) {
                    readers.add(pool.submit(() -> {
                        int i = 0;
                        while (!stop.get()) {
                            db.get(bytes("hot-" + (i++ % 40)));
                        }
                        return null;
                    }));
                }
                Future<?> compactorTask = pool.submit(() -> {
                    for (int round = 0; round < 30 && !stop.get(); round++) {
                        db.put(bytes("hot-" + (round % 40)), new byte[120]);
                        if (round % 4 == 0) {
                            db.rotateMemTable();
                            db.flushImmutableMemTable();
                        }
                        if (db.liveTables().size() >= 2) {
                            db.triggerCompactionSync();
                        }
                    }
                    return null;
                });

                compactorTask.get(15, TimeUnit.SECONDS);
                stop.set(true);
                for (Future<?> f : readers) {
                    f.get(5, TimeUnit.SECONDS);
                }
            } finally {
                pool.shutdownNow();
            }
        }
    }

    @Test
    @DisplayName("Bug 18 + Cluster C: pre-commit flush failure removes orphan .sst without poisoning and allows clean retry")
    void preCommitFlushFailureCleansUpOrphanSstAndAllowsRetry(@TempDir Path dir) throws Exception {
        FlushControlStorage storage = new FlushControlStorage();
        DatabaseOptions opts = DatabaseOptions.defaults().withDurabilityMode(DurabilityMode.BUFFERED);
        RecoveryResult recovery = new RecoveryManager(storage, dir, opts).recover();

        try (DefaultStorageEngine db = new DefaultStorageEngine(storage, dir, opts, recovery)) {
            db.put(bytes("k"), bytes("v"));
            db.rotateMemTable();

            // Failure when opening the newly created .sst right before MANIFEST commit
            storage.failTableOpen = true;
            assertThatThrownBy(db::flushImmutableMemTable)
                    .isInstanceOf(StorageException.class)
                    .satisfies(e -> assertThat(((StorageException) e).code()).isNotEqualTo(ErrorCode.POISONED));
            storage.resetFaults();

            // No orphan .sst left behind
            assertThat(sstNames(dir)).isEmpty();
            // Retry succeeds cleanly and produces exactly 1 table
            db.flushImmutableMemTable();
            assertThat(db.metrics().liveTablesCount()).isEqualTo(1);
            assertThat(sstNames(dir)).hasSize(1);
            assertThat(db.get(bytes("k"))).isEqualTo(bytes("v"));
        }
    }

    @Test
    @DisplayName("Bug 22 Case 1: failed retired WAL delete after flush commit completes flush cleanly and records cleanup failure")
    void postCommitWalDeleteFailureRecordsCleanupMetricWithoutDuplicateTable(@TempDir Path dir) throws Exception {
        FlushControlStorage storage = new FlushControlStorage();
        DatabaseOptions opts = DatabaseOptions.defaults().withDurabilityMode(DurabilityMode.BUFFERED);
        RecoveryResult recovery = new RecoveryManager(storage, dir, opts).recover();

        try (DefaultStorageEngine db = new DefaultStorageEngine(storage, dir, opts, recovery)) {
            db.put(bytes("k"), bytes("v1"));
            db.rotateMemTable();

            storage.failWalDelete = true;
            db.flushImmutableMemTable();
            storage.resetFaults();

            assertThat(db.immutableMemTable()).isNull();
            assertThat(db.metrics().liveTablesCount()).isEqualTo(1);
            assertThat(db.metrics().backgroundCleanupFailures()).isGreaterThanOrEqualTo(1L);

            // Second flush call is a no-op since immutableMemTable is cleared
            db.flushImmutableMemTable();
            assertThat(db.metrics().liveTablesCount()).isEqualTo(1);
            assertThat(sstNames(dir)).hasSize(1);
        }

        try (KVDatabase reopened = KVDatabase.open(dir, opts)) {
            assertThat(reopened.metrics().liveTablesCount()).isEqualTo(1);
            assertThat(reopened.get(bytes("k"))).isEqualTo(bytes("v1"));
        }
    }

    @Test
    @DisplayName("Bug 22 Case 2: failed syncDirectory after flush commit transitions engine to POISONED and leaves 1 durable table")
    void postCommitFlushSyncFailurePoisonsEngineAndPreservesSingleTableOnReopen(@TempDir Path dir) throws Exception {
        FlushControlStorage storage = new FlushControlStorage();
        DatabaseOptions opts = DatabaseOptions.defaults().withDurabilityMode(DurabilityMode.BUFFERED);
        RecoveryResult recovery = new RecoveryManager(storage, dir, opts).recover();

        DefaultStorageEngine db = new DefaultStorageEngine(storage, dir, opts, recovery);
        db.put(bytes("k"), bytes("v1"));
        db.rotateMemTable();

        // Call 1 = SSTable builder syncDirectory, Call 2 = MANIFEST commit syncDirectory
        storage.failSyncDirectoryOnCall = 2;
        assertThatThrownBy(db::flushImmutableMemTable)
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.POISONED));
        storage.resetFaults();

        // Subsequent operations and second flush are rejected as POISONED
        assertThatThrownBy(db::flushImmutableMemTable)
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.POISONED));
        assertThatThrownBy(() -> db.put(bytes("k2"), bytes("v2")))
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.POISONED));

        assertThatThrownBy(db::close)
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.POISONED));

        assertThat(sstNames(dir)).hasSize(1);
        try (KVDatabase reopened = KVDatabase.open(dir, opts)) {
            assertThat(reopened.metrics().liveTablesCount()).isEqualTo(1);
            assertThat(reopened.get(bytes("k"))).isEqualTo(bytes("v1"));
        }
    }

    @Test
    @DisplayName("Cluster G + CLI: LEVELED compaction strategy persists table levels across close/reopen and is selectable via CLI")
    void leveledStrategyPersistsTableLevelsAcrossReopenAndCliWorks(@TempDir Path dir) throws Exception {
        Path dbDir = dir.resolve("leveled-db");
        Files.createDirectories(dbDir);
        DatabaseOptions opts = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withCompactionStrategy(CompactionStrategy.LEVELED)
                .withCompactionTrigger(2)
                .withMaxLiveTables(16)
                .withMemtableBytes(4096L);

        try (DefaultStorageEngine db = EngineTestSupport.openEngine(dbDir, opts)) {
            assertThat(db.compactionPlanner()).isInstanceOf(LeveledCompactionPlanner.class);
            for (int t = 0; t < 2; t++) {
                for (int i = 0; i < 6; i++) {
                    db.put(bytes("lvl-" + t + "-" + i), new byte[128]);
                }
                db.rotateMemTable();
                db.flushImmutableMemTable();
            }
            db.awaitBackgroundTasks();

            List<TableMeta> metasAfterCompaction = db.manifestStore().currentSnapshot().tables();
            assertThat(metasAfterCompaction).isNotEmpty();
            assertThat(metasAfterCompaction).anyMatch(m -> m.level() >= 1);
            EngineInvariantValidator.validateAll(db);
        }

        // Reopen with LEVELED and verify persisted level was restored into LeveledCompactionPlanner
        try (DefaultStorageEngine reopened = EngineTestSupport.openEngine(dbDir, opts)) {
            LeveledCompactionPlanner planner = (LeveledCompactionPlanner) reopened.compactionPlanner();
            assertThat(reopened.liveTables()).anySatisfy(h -> assertThat(planner.levelOf(h)).isGreaterThanOrEqualTo(1));
        }

        // CLI accepts --compaction-strategy LEVELED
        Path cliDir = dir.resolve("cli-leveled");
        ByteArrayOutputStream outBuf = new ByteArrayOutputStream();
        int exit = JLsmCli.run(
                new String[]{
                        "--dir", cliDir.toString(),
                        "--compaction-strategy", "LEVELED",
                        "put", "cliKey", "cliVal"
                },
                new ByteArrayInputStream(new byte[0]),
                new PrintStream(outBuf, true, StandardCharsets.UTF_8)
        );
        assertThat(exit).isZero();
        assertThat(outBuf.toString(StandardCharsets.UTF_8)).contains("OK");
    }

    @Test
    @DisplayName("Cluster G invariant: unsafe compaction plan claiming includesBaseGeneration=true while omitting older table poisons engine")
    void unsafeBaseGenerationPlanPoisonsCompaction(@TempDir Path dir) throws Exception {
        CompactionPlanner buggyPlanner = new CompactionPlanner() {
            @Override
            public Optional<CompactionPlan> plan(List<TableHandle> liveTables) {
                if (liveTables.size() < 2) {
                    return Optional.empty();
                }
                // Deliberately omit the oldest table (index 0) yet falsely claim includesBaseGeneration=true
                return Optional.of(new CompactionPlan(
                        List.of(liveTables.get(1)),
                        Compactor.DEFAULT_TARGET_FILE_SIZE,
                        true,
                        0
                ));
            }

            @Override
            public Optional<CompactionPlan> planFullCompaction(List<TableHandle> liveTables) {
                return plan(liveTables);
            }
        };

        DatabaseOptions opts = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withCompactionTrigger(2)
                .withMemtableBytes(4096L);

        DefaultStorageEngine db = EngineTestSupport.openEngine(dir, opts, buggyPlanner);
        db.put(bytes("old"), bytes("v1"));
        db.rotateMemTable();
        db.flushImmutableMemTable();
        db.put(bytes("new"), bytes("v2"));
        db.rotateMemTable();
        db.flushImmutableMemTable();
        db.awaitBackgroundTasks();

        assertThatThrownBy(() -> db.get(bytes("old")))
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.POISONED));

        assertThatThrownBy(db::close)
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.POISONED));
    }


    @Test
    @DisplayName("Bug 18 + Bug 22 flush fault sweep: every N-th I/O call failing during flush leaves exactly 1 table on reopen")
    void everyFileOperationOfAFlushFailsInTurn(@TempDir Path root) throws Exception {
        DatabaseOptions options = DatabaseOptions.defaults().withDurabilityMode(DurabilityMode.BUFFERED);
        int operations = Integer.MAX_VALUE;
        for (int n = 0; n <= operations; n++) {
            Path dir = Files.createDirectory(root.resolve("sweep-" + n));
            FaultInjectingStorage storage = new FaultInjectingStorage(new StandardStorageIO());
            RecoveryResult recovered = new RecoveryManager(storage, dir, options).recover();
            DefaultStorageEngine db = new DefaultStorageEngine(storage, dir, options, recovered);
            boolean closedPoisoned = false;
            try {
                db.put(bytes("a"), bytes("1"));
                db.rotateMemTable();
                storage.reset();
                if (n > 0) {
                    storage.failOnNthIoCall(n);
                }
                boolean poisoned = false;
                try {
                    db.flushImmutableMemTable();
                } catch (StorageException e) {
                    poisoned = (e.code() == ErrorCode.POISONED);
                }
                if (n == 0) {
                    operations = (int) storage.ioCallCount();
                    assertThat(operations).isGreaterThan(0);
                }
                storage.reset();
                if (!poisoned) {
                    db.flushImmutableMemTable();
                    assertThat(db.metrics().liveTablesCount()).isEqualTo(1);
                    assertThat(sstNames(dir)).hasSize(1);
                }
            } finally {
                storage.reset();
                try {
                    db.close();
                } catch (StorageException e) {
                    assertThat(e.code()).isEqualTo(ErrorCode.POISONED);
                    closedPoisoned = true;
                }
            }
            if (closedPoisoned) {
                assertThat(sstNames(dir)).hasSize(1);
            }
            try (KVDatabase reopened = KVDatabase.open(dir, options)) {
                assertThat(reopened.metrics().liveTablesCount())
                        .as("step n=%d must yield exactly 1 live table after reopen", n)
                        .isEqualTo(1);
                assertThat(sstNames(dir))
                        .as("step n=%d must have exactly 1 .sst file after reopen", n)
                        .hasSize(1);
                assertThat(reopened.get(bytes("a"))).isEqualTo(bytes("1"));
            }
        }
    }

    @Test
    @DisplayName("Bug 14 E2E: deleteRange stays deleted after LEVELED compactions and reopen")
    void deletedRangeStaysDeletedWithLeveledPlannerAndReopen(@TempDir Path dir) throws Exception {
        DatabaseOptions options = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withMemtableBytes(1L)
                .withCompactionTrigger(2)
                .withMaxLiveTables(64);
        LeveledCompactionPlanner planner = new LeveledCompactionPlanner(3, 1024L * 1024, 10, 7, 1L);
        try (DefaultStorageEngine db = EngineTestSupport.openEngine(dir, options, planner)) {
            db.put(bytes("a"), bytes("A"));
            db.put(bytes("x"), bytes("X"));
            db.put(bytes("y"), bytes("Y"));
            db.put(bytes("c0"), bytes("C"));
            db.awaitBackgroundTasks();

            db.deleteRange(bytes("b"), bytes("zz"));
            db.put(bytes("a"), bytes("A2"));
            db.put(bytes("a"), bytes("A3"));
            db.put(bytes("a"), bytes("A4"));
            db.awaitBackgroundTasks();

            assertThat(db.get(bytes("a"))).isEqualTo(bytes("A4"));
            assertThat(db.get(bytes("x"))).isNull();
            assertThat(db.get(bytes("y"))).isNull();
            assertThat(db.get(bytes("c0"))).isNull();
        }
        try (DefaultStorageEngine reopened = EngineTestSupport.openEngine(dir, options,
                new LeveledCompactionPlanner(3, 1024L * 1024, 10, 7, 1L))) {
            assertThat(reopened.get(bytes("a"))).isEqualTo(bytes("A4"));
            assertThat(reopened.get(bytes("x"))).isNull();
            assertThat(reopened.get(bytes("y"))).isNull();
            assertThat(reopened.get(bytes("c0"))).isNull();
        }
    }

    @Test
    @DisplayName("Bug 15 E2E: idle database stops compacting after bursts of writes")
    void idleDatabaseStopsCompactingAfterHeavyWrites(@TempDir Path dir) throws Exception {
        DatabaseOptions options = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withMemtableBytes(256L * 1024L)
                .withCompactionTrigger(4)
                .withMaxLiveTables(32);
        java.util.Random random = new java.util.Random(7L);
        try (KVDatabase db = KVDatabase.open(dir, options)) {
            byte[] value = new byte[512];
            for (int i = 0; i < 12_000; i++) {
                random.nextBytes(value);
                db.put(bytes(String.format("key%08d", i)), value);
            }
            long first = db.metrics().compactionCount();
            long last = first;
            int constantTicks = 0;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (constantTicks < 20 && System.nanoTime() < deadline) {
                Thread.sleep(100);
                long now = db.metrics().compactionCount();
                if (now == last) {
                    constantTicks++;
                } else {
                    constantTicks = 0;
                    last = now;
                }
            }
            assertThat(constantTicks)
                    .as("compactionCount stayed non-constant after last write (went from %d to %d)", first, last)
                    .isEqualTo(20);
        }
    }

    private static List<String> sstNames(Path dir) throws IOException {
        try (var stream = Files.list(dir)) {
            return stream.map(p -> p.getFileName().toString())
                    .filter(name -> name.endsWith(".sst"))
                    .sorted()
                    .toList();
        }
    }

    private static final class ListCursor implements RecordCursor {
        private final List<InternalRecord> records;
        private int index = -1;

        ListCursor(List<InternalRecord> records) {
            this.records = records;
        }

        @Override
        public boolean advance() {
            return ++index < records.size();
        }

        @Override
        public InternalRecord current() {
            return records.get(index);
        }

        @Override
        public void close() {}
    }
}

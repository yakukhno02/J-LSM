package io.jlsm.engine;

import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.DurabilityMode;
import io.jlsm.api.ErrorCode;
import io.jlsm.api.KVDatabase;
import io.jlsm.api.StorageException;
import io.jlsm.api.WriteBatch;
import io.jlsm.internal.io.FaultInjectingStorage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FaultInjectionMatrixTest {

    @TempDir
    Path tempDir;

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String asString(byte[] b) {
        return b == null ? null : new String(b, StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("Failure on N-th I/O call (1..50) recovers every acknowledged write cleanly")
    void testFailureOnNthIoCall() throws Exception {
        DatabaseOptions defaults = DatabaseOptions.defaults();
        DatabaseOptions options = new DatabaseOptions(
                DurabilityMode.SYNC,
                256L,
                defaults.compactionTrigger(),
                defaults.maxOpenScans(),
                defaults.maxSnapshotBytes(),
                defaults.maxIndexBytes(),
                defaults.maxLiveTables()
        );

        for (long nthCall = 1L; nthCall <= 50L; nthCall++) {
            Path testDir = Files.createTempDirectory(tempDir, "nth-io-" + nthCall + "-");
            FaultInjectingStorage faultStorage = new FaultInjectingStorage();

            Map<String, String> model = new LinkedHashMap<>();
            try (KVDatabase db = KVDatabase.open(testDir, options)) {
                db.put(bytes("baseline_k"), bytes("baseline_v"));
                db.sync();
                model.put("baseline_k", "baseline_v");
            }

            faultStorage.failOnNthIoCall(nthCall);
            try {
                RecoveryResult recoveryResult = new RecoveryManager(faultStorage, testDir, options).recover();
                try (DefaultStorageEngine engine = new DefaultStorageEngine(faultStorage, testDir, options, recoveryResult)) {
                    for (int i = 0; i < 10; i++) {
                        String k = "key_" + i;
                        String v = "val_" + i;
                        engine.put(bytes(k), bytes(v));
                        model.put(k, v);
                    }
                    engine.awaitBackgroundTasks();
                }
            } catch (StorageException e) {
                assertThat(e.code()).isIn(ErrorCode.IO, ErrorCode.CORRUPTION, ErrorCode.LOCKED, ErrorCode.POISONED);
            }

            faultStorage.reset();
            try (KVDatabase recovered = KVDatabase.open(testDir, options)) {
                for (Map.Entry<String, String> entry : model.entrySet()) {
                    assertThat(asString(recovered.get(bytes(entry.getKey()))))
                            .as("Acknowledged key %s on nthCall=%d must be preserved", entry.getKey(), nthCall)
                            .isEqualTo(entry.getValue());
                }
            }
        }
    }

    @Test
    @DisplayName("Torn write during SSTable flush recovers safely")
    void testTornWriteDuringSSTableFlush() throws Exception {
        Path testDir = Files.createTempDirectory(tempDir, "torn-write-");
        FaultInjectingStorage faultStorage = new FaultInjectingStorage();
        DatabaseOptions defaults = DatabaseOptions.defaults();
        DatabaseOptions options = new DatabaseOptions(
                DurabilityMode.SYNC,
                256L,
                defaults.compactionTrigger(),
                defaults.maxOpenScans(),
                defaults.maxSnapshotBytes(),
                defaults.maxIndexBytes(),
                defaults.maxLiveTables()
        );

        RecoveryResult rec = new RecoveryManager(faultStorage, testDir, options).recover();
        DefaultStorageEngine engine = new DefaultStorageEngine(faultStorage, testDir, options, rec);
        try {
            engine.put(bytes("key1"), bytes("value1"));
            engine.rotateMemTable();

            // Fail after writing 50 bytes (torn write)
            faultStorage.failAfterBytesWritten(50);

            assertThatThrownBy(engine::flushImmutableMemTable)
                    .isInstanceOf(StorageException.class);
        } finally {
            faultStorage.reset();
            engine.close();
        }

        // Clean recovery
        try (KVDatabase reopened = KVDatabase.open(testDir, options)) {
            assertThat(asString(reopened.get(bytes("key1")))).isEqualTo("value1");
        }
    }

    @Test
    @DisplayName("Failure during atomicMove or syncDirectory rejects cleanly")
    void testFailureDuringMoveOrSync() throws Exception {
        Path testDir = Files.createTempDirectory(tempDir, "move-sync-");
        FaultInjectingStorage faultStorage = new FaultInjectingStorage();
        DatabaseOptions defaults = DatabaseOptions.defaults();
        DatabaseOptions options = new DatabaseOptions(
                DurabilityMode.SYNC,
                256L,
                defaults.compactionTrigger(),
                defaults.maxOpenScans(),
                defaults.maxSnapshotBytes(),
                defaults.maxIndexBytes(),
                defaults.maxLiveTables()
        );

        RecoveryResult rec = new RecoveryManager(faultStorage, testDir, options).recover();
        DefaultStorageEngine engine = new DefaultStorageEngine(faultStorage, testDir, options, rec);
        try {
            engine.put(bytes("keyA"), bytes("valA"));
            engine.rotateMemTable();

            faultStorage.failOnAtomicMove(true);

            assertThatThrownBy(engine::flushImmutableMemTable)
                    .isInstanceOf(StorageException.class);
        } finally {
            faultStorage.reset();
            engine.close();
        }

        try (KVDatabase reopened = KVDatabase.open(testDir, options)) {
            assertThat(asString(reopened.get(bytes("keyA")))).isEqualTo("valA");
        }
    }

    @Test
    @DisplayName("Short write during WAL batch append preserves all-or-nothing invariant")
    void testBatchShortWriteAllOrNothing() throws Exception {
        Path testDir = Files.createTempDirectory(tempDir, "batch-short-write-");
        FaultInjectingStorage faultStorage = new FaultInjectingStorage();
        DatabaseOptions options = DatabaseOptions.defaults().withDurabilityMode(DurabilityMode.BUFFERED);

        RecoveryResult rec = new RecoveryManager(faultStorage, testDir, options).recover();
        DefaultStorageEngine engine = new DefaultStorageEngine(faultStorage, testDir, options, rec);

        engine.put(bytes("base_k"), bytes("base_v"));

        // Cut the channel mid-batch
        faultStorage.failAfterBytesWritten(60);

        try (WriteBatch batch = WriteBatch.create()) {
            for (int i = 0; i < 5; i++) {
                batch.put(bytes("batch_k" + i), bytes("batch_v" + i));
            }

            assertThatThrownBy(() -> engine.write(batch))
                    .isInstanceOf(StorageException.class);
        }

        faultStorage.reset();
        engine.close();

        try (KVDatabase reopened = KVDatabase.open(testDir, options)) {
            assertThat(asString(reopened.get(bytes("base_k")))).isEqualTo("base_v");

            int visibleBatchKeys = 0;
            for (int i = 0; i < 5; i++) {
                if (reopened.get(bytes("batch_k" + i)) != null) {
                    visibleBatchKeys++;
                }
            }
            assertThat(visibleBatchKeys).isZero();
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3, 5, 8})
    @DisplayName("N-th call I/O failure during batch write satisfies all-or-nothing invariant upon reopen")
    void testBatchFailureOnNthIoCall(long nthCall) throws Exception {
        Path testDir = Files.createTempDirectory(tempDir, "batch-nth-" + nthCall + "-");
        FaultInjectingStorage faultStorage = new FaultInjectingStorage();
        DatabaseOptions options = DatabaseOptions.defaults().withDurabilityMode(DurabilityMode.SYNC);

        RecoveryResult rec = new RecoveryManager(faultStorage, testDir, options).recover();
        DefaultStorageEngine engine = new DefaultStorageEngine(faultStorage, testDir, options, rec);

        engine.put(bytes("stable_key"), bytes("stable_val"));

        faultStorage.failOnNthIoCall(nthCall);

        try (WriteBatch batch = WriteBatch.create()) {
            for (int i = 0; i < 4; i++) {
                batch.put(bytes("b_k" + i), bytes("b_v" + i));
            }
            try {
                engine.write(batch);
            } catch (StorageException expected) {
            }
        } finally {
            faultStorage.reset();
            try {
                engine.close();
            } catch (Exception ignored) {}
        }

        try (KVDatabase reopened = KVDatabase.open(testDir, options)) {
            assertThat(asString(reopened.get(bytes("stable_key")))).isEqualTo("stable_val");

            int count = 0;
            for (int i = 0; i < 4; i++) {
                if (reopened.get(bytes("b_k" + i)) != null) {
                    count++;
                }
            }
            assertThat(count).isIn(0, 4);
        }
    }

    @Test
    @DisplayName("FI-05: Fsync failure in SYNC mode rejects put() and rolls back WAL across rotation and reopen")
    void testSyncFsyncFailureRollsBackAndSurvivesReopen() throws Exception {
        Path testDir = Files.createTempDirectory(tempDir, "sync-fsync-fail-");
        FaultInjectingStorage faultStorage = new FaultInjectingStorage();
        DatabaseOptions options = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.SYNC)
                .withMemtableBytes(512L);

        RecoveryResult rec = new RecoveryManager(faultStorage, testDir, options).recover();
        try (DefaultStorageEngine engine = new DefaultStorageEngine(faultStorage, testDir, options, rec)) {
            engine.put(bytes("k1"), bytes("v1"));
            // Force a rotation so we also test post-rotation WAL fsync failure
            engine.rotateMemTable();
            engine.flushImmutableMemTable();
            engine.put(bytes("k2"), bytes("v2"));

            faultStorage.failOnFsync(true);
            assertThatThrownBy(() -> engine.put(bytes("ghost_key"), bytes("ghost_val")))
                    .isInstanceOf(StorageException.class)
                    .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.IO));
            faultStorage.reset();

            assertThat(engine.get(bytes("ghost_key"))).isNull();
            engine.put(bytes("k3"), bytes("v3"));
        }

        try (KVDatabase reopened = KVDatabase.open(testDir, options)) {
            assertThat(asString(reopened.get(bytes("k1")))).isEqualTo("v1");
            assertThat(asString(reopened.get(bytes("k2")))).isEqualTo("v2");
            assertThat(reopened.get(bytes("ghost_key"))).isNull();
            assertThat(asString(reopened.get(bytes("k3")))).isEqualTo("v3");
        }
    }

    @Test
    @DisplayName("FI-06: Disk full during put() rejects mutation and preserves pre-failure state on reopen")
    void testDiskFullDuringPut() throws Exception {
        Path testDir = Files.createTempDirectory(tempDir, "disk-full-put-");
        FaultInjectingStorage faultStorage = new FaultInjectingStorage();
        DatabaseOptions options = DatabaseOptions.defaults().withDurabilityMode(DurabilityMode.SYNC);

        RecoveryResult rec = new RecoveryManager(faultStorage, testDir, options).recover();
        try (DefaultStorageEngine engine = new DefaultStorageEngine(faultStorage, testDir, options, rec)) {
            engine.put(bytes("safe_key"), bytes("safe_val"));

            faultStorage.setDiskFull(true);
            assertThatThrownBy(() -> engine.put(bytes("dropped_key"), bytes("dropped_val")))
                    .isInstanceOf(StorageException.class)
                    .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.IO));
            faultStorage.reset();

            assertThat(asString(engine.get(bytes("safe_key")))).isEqualTo("safe_val");
            assertThat(engine.get(bytes("dropped_key"))).isNull();
        }

        try (KVDatabase reopened = KVDatabase.open(testDir, options)) {
            assertThat(asString(reopened.get(bytes("safe_key")))).isEqualTo("safe_val");
            assertThat(reopened.get(bytes("dropped_key"))).isNull();
        }
    }

    @Test
    @DisplayName("Pre-commit compaction build failure cleans up outputs and allows subsequent compaction; post-commit syncDirectory failure poisons engine cleanly")
    void testCompactionManifestFailureRecoversCleanly() throws Exception {
        // 1. Pre-commit failure (createNew fails before MANIFEST commit) leaves inputs intact, does not poison, and retries cleanly
        Path preCommitDir = Files.createTempDirectory(tempDir, "compact-precommit-fail-");
        FaultInjectingStorage preStorage = new FaultInjectingStorage();
        DatabaseOptions opts = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.SYNC)
                .withMemtableBytes(16_384L)
                .withCompactionTrigger(10);

        RecoveryResult preRec = new RecoveryManager(preStorage, preCommitDir, opts).recover();
        try (DefaultStorageEngine engine = new DefaultStorageEngine(preStorage, preCommitDir, opts, preRec)) {
            for (int b = 0; b < 2; b++) {
                for (int i = 0; i < 6; i++) {
                    engine.put(bytes("pk_" + b + "_" + i), bytes("val_" + b + "_" + i + "_" + "x".repeat(40)));
                }
                engine.rotateMemTable();
                engine.flushImmutableMemTable();
            }
            assertThat(engine.liveTables()).hasSize(2);

            preStorage.failOnCreateNew(true);
            assertThatThrownBy(() -> engine.performCompaction(true))
                    .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.IO));
            preStorage.reset();

            // Retry succeeds cleanly without poisoning
            engine.performCompaction(true);
            assertThat(engine.liveTables()).hasSize(1);
            assertThat(asString(engine.get(bytes("pk_0_0")))).startsWith("val_0_0_");
            assertThat(asString(engine.get(bytes("pk_1_5")))).startsWith("val_1_5_");
        }

        // 2. Post-commit directory sync failure deterministically throws POISONED (with compactionTrigger=10 so no bg compaction steals isCompacting)
        Path postCommitDir = Files.createTempDirectory(tempDir, "compact-manifest-fail-");
        FaultInjectingStorage postStorage = new FaultInjectingStorage();
        RecoveryResult postRec = new RecoveryManager(postStorage, postCommitDir, opts).recover();
        DefaultStorageEngine poisoned = new DefaultStorageEngine(postStorage, postCommitDir, opts, postRec);
        for (int b = 0; b < 2; b++) {
            for (int i = 0; i < 6; i++) {
                poisoned.put(bytes("ck_" + b + "_" + i), bytes("val_" + b + "_" + i + "_" + "x".repeat(40)));
            }
            poisoned.rotateMemTable();
            poisoned.flushImmutableMemTable();
        }
        assertThat(poisoned.liveTables()).hasSize(2);

        List<Path> beforeSstFiles;
        try (var stream = Files.list(postCommitDir)) {
            beforeSstFiles = stream.filter(p -> p.getFileName().toString().endsWith(".sst")).toList();
        }
        assertThat(beforeSstFiles).hasSize(2);

        // Pre-commit syncDirectory failure (#1 in buildSplit) rejects with IO and leaves engine usable
        postStorage.failOnSyncDirectory(true);
        assertThatThrownBy(() -> poisoned.performCompaction(true))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.IO));
        postStorage.reset();
        assertThat(asString(poisoned.get(bytes("ck_0_0")))).startsWith("val_0_0_");
        poisoned.close();

        // Post-commit MANIFEST directory sync failure (#2 in performCompaction: #1=sst sync, #2=commitManifest sync) -> POISONED
        Path poisonDir = Files.createTempDirectory(tempDir, "compact-manifest-poison-");
        java.util.concurrent.atomic.AtomicInteger dirSyncCount = new java.util.concurrent.atomic.AtomicInteger();
        io.jlsm.internal.io.StandardStorageIO baseIo = new io.jlsm.internal.io.StandardStorageIO();
        java.util.concurrent.atomic.AtomicBoolean armSecondSyncFail = new java.util.concurrent.atomic.AtomicBoolean(false);
        io.jlsm.internal.io.StorageIO manifestSyncFailIo = new io.jlsm.internal.io.StorageIO() {
            @Override public io.jlsm.internal.io.ChannelIO openRead(Path file) throws java.io.IOException { return baseIo.openRead(file); }
            @Override public io.jlsm.internal.io.ChannelIO createNew(Path file) throws java.io.IOException { return baseIo.createNew(file); }
            @Override public io.jlsm.internal.io.ChannelIO openReadWrite(Path file) throws java.io.IOException { return baseIo.openReadWrite(file); }
            @Override public void atomicMove(Path s, Path t) throws java.io.IOException { baseIo.atomicMove(s, t); }
            @Override public void syncDirectory(Path d) throws java.io.IOException {
                if (armSecondSyncFail.get() && dirSyncCount.incrementAndGet() == 2) {
                    throw new java.io.IOException("simulated post-commit MANIFEST syncDirectory failure");
                }
                baseIo.syncDirectory(d);
            }
            @Override public void deleteIfExists(Path f) throws java.io.IOException { baseIo.deleteIfExists(f); }
            @Override public io.jlsm.internal.io.LockHandle acquireLock(Path f) throws java.io.IOException { return baseIo.acquireLock(f); }
        };
        RecoveryResult pRec = new RecoveryManager(manifestSyncFailIo, poisonDir, opts).recover();
        DefaultStorageEngine poisonedEngine = new DefaultStorageEngine(manifestSyncFailIo, poisonDir, opts, pRec);
        for (int b = 0; b < 2; b++) {
            for (int i = 0; i < 6; i++) {
                poisonedEngine.put(bytes("ck_" + b + "_" + i), bytes("val_" + b + "_" + i + "_" + "x".repeat(40)));
            }
            poisonedEngine.rotateMemTable();
            poisonedEngine.flushImmutableMemTable();
        }
        armSecondSyncFail.set(true);
        assertThatThrownBy(() -> poisonedEngine.performCompaction(true))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.POISONED));
        armSecondSyncFail.set(false);
        assertThatThrownBy(poisonedEngine::close)
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.POISONED));
        try (KVDatabase reopenedPoison = KVDatabase.open(poisonDir, opts)) {
            for (int b = 0; b < 2; b++) {
                for (int i = 0; i < 6; i++) {
                    assertThat(asString(reopenedPoison.get(bytes("ck_" + b + "_" + i))))
                            .startsWith("val_" + b + "_" + i + "_");
                }
            }
        }

        try (KVDatabase reopened = KVDatabase.open(postCommitDir, opts)) {
            for (int b = 0; b < 2; b++) {
                for (int i = 0; i < 6; i++) {
                    assertThat(asString(reopened.get(bytes("ck_" + b + "_" + i))))
                            .startsWith("val_" + b + "_" + i + "_");
                }
            }
        }
    }
}

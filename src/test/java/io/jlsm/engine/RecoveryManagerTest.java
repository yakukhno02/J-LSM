package io.jlsm.engine;

import io.jlsm.api.CorruptedLogException;
import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.ErrorCode;
import io.jlsm.api.StorageException;
import io.jlsm.internal.io.ChannelIO;
import io.jlsm.internal.io.StandardStorageIO;
import io.jlsm.internal.io.StorageIO;
import io.jlsm.internal.model.BatchOperation;
import io.jlsm.internal.model.ByteKey;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RecordKind;
import io.jlsm.manifest.DefaultManifestStore;
import io.jlsm.manifest.ManifestSnapshot;
import io.jlsm.manifest.WalMeta;
import io.jlsm.wal.DefaultWalWriter;
import io.jlsm.wal.WalWriter;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RecoveryManagerTest {

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static ByteKey key(String s) {
        return ByteKey.copyOf(bytes(s));
    }

    @Test
    @DisplayName("Fresh directory recovery initializes empty manifest and first WAL")
    void testFreshDirectoryRecovery(@TempDir Path tempDir) throws Exception {
        StorageIO storageIO = new StandardStorageIO();
        DatabaseOptions options = DatabaseOptions.defaults();
        RecoveryManager manager = new RecoveryManager(storageIO, tempDir, options);

        RecoveryResult result = manager.recover();
        try {
            assertThat(result.lockHandle()).isNotNull();
            assertThat(result.manifestStore()).isNotNull();
            assertThat(result.activeMemTable().isEmpty()).isTrue();
            assertThat(result.highSequence()).isZero();
            assertThat(result.activeWalId()).isEqualTo(1L);

            ManifestSnapshot snapshot = result.manifestSnapshot();
            assertThat(snapshot.epoch()).isEqualTo(1L);
            assertThat(snapshot.nextFileId()).isEqualTo(2L);
            assertThat(snapshot.wals()).hasSize(1);
            assertThat(snapshot.wals().getFirst()).isEqualTo(new WalMeta(1L, false));

            // Verify files created on disk
            assertThat(Files.exists(tempDir.resolve(RecoveryManager.LOCK_FILE_NAME))).isTrue();
            assertThat(Files.exists(tempDir.resolve(RecoveryManager.MANIFEST_FILE_NAME))).isTrue();
            assertThat(Files.exists(tempDir.resolve(RecoveryManager.walFileName(1L)))).isTrue();
        } finally {
            result.activeWalWriter().close();
            Assertions.assertNotNull(result.manifestStore());
            result.manifestStore().close();
            Assertions.assertNotNull(result.lockHandle());
            result.lockHandle().close();
        }
    }

    @Test
    @DisplayName("Parallel recovery on locked directory fails with LOCKED error code")
    void testLockContention(@TempDir Path tempDir) throws Exception {
        StorageIO storageIO = new StandardStorageIO();
        DatabaseOptions options = DatabaseOptions.defaults();
        RecoveryManager manager = new RecoveryManager(storageIO, tempDir, options);

        RecoveryResult first = manager.recover();
        try {
            assertThatThrownBy(manager::recover)
                    .isInstanceOf(StorageException.class)
                    .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.LOCKED));
        } finally {
            first.activeWalWriter().close();
            first.manifestStore().close();
            first.lockHandle().close();
        }
    }

    @Test
    @DisplayName("Replays unsealed WAL records into MemTable and preserves highest sequence")
    void testReplayUnsealedWal(@TempDir Path tempDir) throws Exception {
        StorageIO storageIO = new StandardStorageIO();
        DatabaseOptions options = DatabaseOptions.defaults();

        // 1. Initial run: write some records to WAL
        RecoveryManager manager1 = new RecoveryManager(storageIO, tempDir, options);
        RecoveryResult res1 = manager1.recover();
        long wal1Id = res1.activeWalId();

        WalWriter writer = res1.activeWalWriter();
        writer.append(1L, RecordKind.PUT, bytes("key1"), bytes("val1"));
        writer.append(2L, RecordKind.PUT, bytes("key2"), bytes("val2"));
        writer.append(3L, RecordKind.DELETE, bytes("key1"), null);
        writer.close();
        res1.manifestStore().close();
        res1.lockHandle().close();

        // 2. Second recovery: should replay WAL 1 into MemTable and seal it
        RecoveryManager manager2 = new RecoveryManager(storageIO, tempDir, options);
        RecoveryResult res2 = manager2.recover();

        try {
            assertThat(res2.highSequence()).isEqualTo(3L);
            assertThat(res2.activeWalId()).isGreaterThan(wal1Id);

            // Verify MemTable contents
            Optional<InternalRecord> rec1 = res2.activeMemTable().get(key("key1"));
            assertThat(rec1).isPresent();
            assertThat(rec1.get().isTombstone()).isTrue();

            Optional<InternalRecord> rec2 = res2.activeMemTable().get(key("key2"));
            assertThat(rec2).isPresent();
            assertThat(rec2.get().value()).isEqualTo(bytes("val2"));

            // Manifest should have wal1 as sealed and new active WAL
            ManifestSnapshot snapshot2 = res2.manifestSnapshot();
            assertThat(snapshot2.wals()).contains(new WalMeta(wal1Id, true));
            assertThat(snapshot2.wals()).contains(new WalMeta(res2.activeWalId(), false));
        } finally {
            res2.activeWalWriter().close();
            res2.manifestStore().close();
            res2.lockHandle().close();
        }
    }

    @Test
    @DisplayName("FI-01 / R-02: Torn write at EOF of WAL is truncated during recovery")
    void testTornWalTailTruncatedOnRecovery(@TempDir Path tempDir) throws Exception {
        StorageIO storageIO = new StandardStorageIO();
        DatabaseOptions options = DatabaseOptions.defaults();

        RecoveryManager manager1 = new RecoveryManager(storageIO, tempDir, options);
        RecoveryResult res1 = manager1.recover();
        long walId = res1.activeWalId();

        WalWriter writer = res1.activeWalWriter();
        writer.append(1L, RecordKind.PUT, bytes("validKey"), bytes("validValue"));
        long validSize = ((DefaultWalWriter) writer).writeOffset();

        writer.append(2L, RecordKind.PUT, bytes("tornKey"), bytes("tornValue"));
        writer.close();
        res1.manifestStore().close();
        res1.lockHandle().close();

        // Simulate crash: cut WAL file 4 bytes into second record
        Path walPath = tempDir.resolve(RecoveryManager.walFileName(walId));
        byte[] rawBytes = Files.readAllBytes(walPath);
        byte[] tornBytes = new byte[(int) validSize + 4];
        System.arraycopy(rawBytes, 0, tornBytes, 0, tornBytes.length);
        Files.write(walPath, tornBytes);

        // Recover: should truncate torn frame and restore validKey
        RecoveryManager manager2 = new RecoveryManager(storageIO, tempDir, options);
        RecoveryResult res2 = manager2.recover();

        try {
            assertThat(res2.highSequence()).isEqualTo(1L);

            Optional<InternalRecord> valid = res2.activeMemTable().get(key("validKey"));
            assertThat(valid).isPresent();
            assertThat(valid.get().value()).isEqualTo(bytes("validValue"));

            Optional<InternalRecord> torn = res2.activeMemTable().get(key("tornKey"));
            assertThat(torn).isEmpty();

            // Verify physical truncation of the old WAL
            assertThat(Files.size(walPath)).isEqualTo(validSize);

        } finally {
            res2.activeWalWriter().close();
            res2.manifestStore().close();
            res2.lockHandle().close();
        }
    }

    @Test
    @DisplayName("Bug #4: Uncommitted orphan WAL file on disk is cleaned up and does not cause FileAlreadyExistsException on recovery")
    void testUncommittedOrphanWalCleanedUpOnRecovery(@TempDir Path tempDir) throws Exception {
        StorageIO storageIO = new StandardStorageIO();
        DatabaseOptions options = DatabaseOptions.defaults();

        // 1. First run creates WAL 1 and manifest with nextFileId = 2
        RecoveryManager manager1 = new RecoveryManager(storageIO, tempDir, options);
        RecoveryResult res1 = manager1.recover();
        res1.activeWalWriter().close();
        res1.manifestStore().close();
        res1.lockHandle().close();

        // 2. Simulate crash during rotation: 000002.wal exists on disk, but NOT in manifest
        Path orphanWal = tempDir.resolve(RecoveryManager.walFileName(2L));
        Files.write(orphanWal, bytes("leftover partial garbage"));
        assertThat(Files.exists(orphanWal)).isTrue();

        // 3. Recovery must succeed without FileAlreadyExistsException
        RecoveryManager manager2 = new RecoveryManager(storageIO, tempDir, options);
        RecoveryResult res2 = manager2.recover();
        try {
            assertThat(res2.activeWalId()).isEqualTo(2L);
            assertThat(Files.exists(orphanWal)).isTrue();
            // Should be a valid empty WAL, not corrupted garbage
            assertThat(Files.size(orphanWal)).isEqualTo(DefaultWalWriter.HEADER_SIZE);
        } finally {
            res2.activeWalWriter().close();
            res2.manifestStore().close();
            res2.lockHandle().close();
        }
    }

    @Test
    @DisplayName("RecoveryManager replays WAL batch frames and advances highSequence correctly")
    void testRecoveryReplaysBatchFrames(@TempDir Path tempDir) throws Exception {
        StorageIO storageIO = new StandardStorageIO();
        DatabaseOptions options = DatabaseOptions.defaults();

        RecoveryManager manager1 = new RecoveryManager(storageIO, tempDir, options);
        RecoveryResult res1 = manager1.recover();
        long wal1Id = res1.activeWalId();

        WalWriter writer = res1.activeWalWriter();
        writer.append(1L, RecordKind.PUT, bytes("key1"), bytes("val1"));
        writer.appendBatch(2L, List.of(
                BatchOperation.put(bytes("key2"), bytes("val2")),
                BatchOperation.delete(bytes("key1")),
                BatchOperation.put(bytes("key3"), bytes("val3"))
        ));
        writer.close();
        res1.manifestStore().close();
        res1.lockHandle().close();

        RecoveryManager manager2 = new RecoveryManager(storageIO, tempDir, options);
        RecoveryResult res2 = manager2.recover();

        try {
            assertThat(res2.highSequence()).isEqualTo(4L);
            assertThat(res2.activeWalId()).isGreaterThan(wal1Id);

            Optional<InternalRecord> r1 = res2.activeMemTable().get(key("key1"));
            assertThat(r1).isPresent();
            assertThat(r1.get().isTombstone()).isTrue();

            Optional<InternalRecord> r2 = res2.activeMemTable().get(key("key2"));
            assertThat(r2).isPresent();
            assertThat(r2.get().value()).isEqualTo(bytes("val2"));

            Optional<InternalRecord> r3 = res2.activeMemTable().get(key("key3"));
            assertThat(r3).isPresent();
            assertThat(r3.get().value()).isEqualTo(bytes("val3"));
        } finally {
            res2.activeWalWriter().close();
            res2.manifestStore().close();
            res2.lockHandle().close();
        }
    }

    @Test
    @DisplayName("Bug #10 & Bug #19: corrupt MANIFEST throws CORRUPTION directly and torn MANIFEST is repaired before orphan cleanup")
    void testManifestCorruptMagicAndTornCleanupOrdering(@TempDir Path tempDir) throws Exception {
        StorageIO storageIO = new StandardStorageIO();
        DatabaseOptions options = DatabaseOptions.defaults();

        // 1. Corrupt MANIFEST magic -> CORRUPTION (not wrapped in IO by cleanupOrphanFiles)
        Path badDir = tempDir.resolve("bad-magic");
        Files.createDirectories(badDir);
        byte[] badManifest = new byte[DefaultManifestStore.HEADER_SIZE];
        badManifest[0] = 0x12;
        badManifest[1] = 0x34;
        Files.write(badDir.resolve(RecoveryManager.MANIFEST_FILE_NAME), badManifest);

        RecoveryManager badManager = new RecoveryManager(storageIO, badDir, options);
        assertThatThrownBy(badManager::recover)
                .isInstanceOf(CorruptedLogException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CORRUPTION));

        // 2. Torn MANIFEST frame at EOF -> truncated cleanly before orphan cleanup
        Path tornDir = tempDir.resolve("torn-manifest");
        Files.createDirectories(tornDir);
        RecoveryResult r1 = new RecoveryManager(storageIO, tornDir, options).recover();
        r1.activeWalWriter().close();
        r1.manifestStore().close();
        r1.lockHandle().close();

        Path manifestPath = tornDir.resolve(RecoveryManager.MANIFEST_FILE_NAME);
        byte[] committedManifest = Files.readAllBytes(manifestPath);

        // Append a torn second snapshot frame at EOF + leave an orphan .sst referenced only in uncommitted state
        byte[] tornAppend = new byte[committedManifest.length + 12];
        System.arraycopy(committedManifest, 0, tornAppend, 0, committedManifest.length);
        tornAppend[committedManifest.length] = 0x7F;
        Files.write(manifestPath, tornAppend);
        Path orphanSst = tornDir.resolve(RecoveryManager.sstFileName(99L));
        Files.write(orphanSst, bytes("uncommitted-table"));

        RecoveryResult r2 = new RecoveryManager(storageIO, tornDir, options).recover();
        try {
            assertThat(Files.exists(orphanSst)).isFalse();
            assertThat(Files.size(manifestPath)).isGreaterThanOrEqualTo(committedManifest.length);
        } finally {
            r2.activeWalWriter().close();
            r2.manifestStore().close();
            r2.lockHandle().close();
        }
    }

    @Test
    @DisplayName("Bug #12: Repeated open/close without writes retires and deletes prior empty WALs")
    void testRepeatedEmptyReopensBoundWalFiles(@TempDir Path tempDir) throws Exception {
        StorageIO storageIO = new StandardStorageIO();
        DatabaseOptions options = DatabaseOptions.defaults();

        // First boot writes 1 record into WAL 1
        RecoveryResult first = new RecoveryManager(storageIO, tempDir, options).recover();
        first.activeWalWriter().append(1L, RecordKind.PUT, bytes("k1"), bytes("v1"));
        first.activeWalWriter().close();
        first.manifestStore().close();
        first.lockHandle().close();

        // 20 subsequent empty reopens should never leave > 2 WAL files or > 2 manifest WAL entries
        for (int i = 0; i < 20; i++) {
            RecoveryResult res = new RecoveryManager(storageIO, tempDir, options).recover();
            try {
                assertThat(res.manifestSnapshot().wals()).hasSizeLessThanOrEqualTo(2);
            } finally {
                res.activeWalWriter().close();
                res.manifestStore().close();
                res.lockHandle().close();
            }
        }

        int walFiles = 0;
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(tempDir, "*.wal")) {
            for (Path ignored : ds) {
                walFiles++;
            }
        }
        assertThat(walFiles).isLessThanOrEqualTo(2);
    }

    @Test
    @DisplayName("Sabotage #08: Replays multi-WAL catalog in ascending walId order regardless of manifest list order")
    void testMultiWalReplayAscendingOrder(@TempDir Path tempDir) throws Exception {
        StorageIO storageIO = new StandardStorageIO();
        DatabaseOptions options = DatabaseOptions.defaults();
        Path manifestPath = tempDir.resolve(RecoveryManager.MANIFEST_FILE_NAME);

        // Create WAL 10 (older seq) and WAL 20 (newer seq) overwriting the same key
        try (ChannelIO ch20 = storageIO.createNew(tempDir.resolve(RecoveryManager.walFileName(20L)));
             DefaultWalWriter w20 = DefaultWalWriter.create(ch20, 20L, options.durabilityMode())) {
            w20.append(2L, RecordKind.PUT, bytes("sameKey"), bytes("newer"));
        }
        try (ChannelIO ch10 = storageIO.createNew(tempDir.resolve(RecoveryManager.walFileName(10L)));
             DefaultWalWriter w10 = DefaultWalWriter.create(ch10, 10L, options.durabilityMode())) {
            w10.append(1L, RecordKind.PUT, bytes("sameKey"), bytes("older"));
        }

        // Write manifest with WALs listed out of ascending order (20 before 10)
        ManifestSnapshot reversed = new ManifestSnapshot(
                1L, 30L, 2L,
                List.of(new WalMeta(20L, true), new WalMeta(10L, false)),
                List.of()
        );
        try (ChannelIO ch = storageIO.createNew(manifestPath);
             DefaultManifestStore store = DefaultManifestStore.open(ch, manifestPath, ManifestSnapshot.empty())) {
            store.commit(reversed);
        }

        RecoveryResult recovered = new RecoveryManager(storageIO, tempDir, options).recover();
        try {
            assertThat(recovered.highSequence()).isEqualTo(2L);
            Optional<InternalRecord> val = recovered.activeMemTable().get(key("sameKey"));
            assertThat(val).isPresent();
            assertThat(val.get().value()).isEqualTo(bytes("newer"));
        } finally {
            recovered.activeWalWriter().close();
            recovered.manifestStore().close();
            recovered.lockHandle().close();
        }
    }

    @Test
    @DisplayName("Recovery failure after opening resources closes activeWalWriter, manifestStore, and lockHandle with suppressed errors and handles out-of-order WAL sequences")
    void testRecoveryCleanupSuppressedExceptionsAndDescendingSequences(@TempDir Path tempDir) throws Exception {
        StorageIO realIO = new StandardStorageIO();
        DatabaseOptions options = DatabaseOptions.defaults();

        // 1. Out-of-order sequences across multiple records in a single WAL: seq=10 then seq=5 -> highSequence stays 10
        Path seqDir = tempDir.resolve("desc-seq");
        Files.createDirectories(seqDir);
        try (ChannelIO ch = realIO.createNew(seqDir.resolve(RecoveryManager.walFileName(1L)));
             DefaultWalWriter w = DefaultWalWriter.create(ch, 1L, options.durabilityMode())) {
            w.append(10L, RecordKind.PUT, bytes("kA"), bytes("vA"));
            w.append(5L, RecordKind.PUT, bytes("kB"), bytes("vB"));
        }
        Path mPath = seqDir.resolve(RecoveryManager.MANIFEST_FILE_NAME);
        try (ChannelIO mCh = realIO.createNew(mPath);
             DefaultManifestStore st = DefaultManifestStore.open(mCh, mPath, ManifestSnapshot.empty())) {
            st.commit(new ManifestSnapshot(1L, 2L, 0L, List.of(new WalMeta(1L, false)), List.of()));
        }
        RecoveryResult seqRes = new RecoveryManager(realIO, seqDir, options).recover();
        try {
            assertThat(seqRes.highSequence()).isEqualTo(10L);
            assertThat(seqRes.activeMemTable().get(key("kA"))).isPresent();
            assertThat(seqRes.activeMemTable().get(key("kB"))).isPresent();
        } finally {
            seqRes.activeWalWriter().close();
            seqRes.manifestStore().close();
            seqRes.lockHandle().close();
        }

        // 2. Failure during syncDirectory after activeWalWriter + manifestStore + lockHandle are opened; all three close() throw
        Path failDir = tempDir.resolve("fail-cleanup");
        Files.createDirectories(failDir);
        StorageIO failingIO = new StorageIO() {
            @Override
            public ChannelIO openRead(Path file) throws java.io.IOException {
                return realIO.openRead(file);
            }
            @Override
            public ChannelIO createNew(Path file) throws java.io.IOException {
                ChannelIO ch = realIO.createNew(file);
                if (file.getFileName().toString().endsWith(".wal")) {
                    return wrapCloseFails(ch, "wal close failed");
                }
                return ch;
            }
            @Override
            public ChannelIO openReadWrite(Path file) throws java.io.IOException {
                ChannelIO ch = realIO.openReadWrite(file);
                if (file.getFileName().toString().equals(RecoveryManager.MANIFEST_FILE_NAME)) {
                    return wrapCloseFails(ch, "manifest close failed");
                }
                return ch;
            }
            @Override
            public void atomicMove(Path src, Path dst) throws java.io.IOException {
                realIO.atomicMove(src, dst);
            }
            @Override
            public void syncDirectory(Path directory) throws java.io.IOException {
                throw new java.io.IOException("simulated syncDirectory failure");
            }
            @Override
            public void deleteIfExists(Path file) throws java.io.IOException {
                realIO.deleteIfExists(file);
            }
            @Override
            public io.jlsm.internal.io.LockHandle acquireLock(Path lockFile) throws java.io.IOException {
                io.jlsm.internal.io.LockHandle lh = realIO.acquireLock(lockFile);
                return () -> {
                    try {
                        lh.close();
                    } catch (Exception ignored) {}
                    throw new java.io.IOException("lock close failed");
                };
            }
            private ChannelIO wrapCloseFails(ChannelIO delegate, String msg) {
                return new ChannelIO() {
                    @Override public int read(java.nio.ByteBuffer dst, long pos) throws java.io.IOException { return delegate.read(dst, pos); }
                    @Override public int write(java.nio.ByteBuffer src, long pos) throws java.io.IOException { return delegate.write(src, pos); }
                    @Override public long size() throws java.io.IOException { return delegate.size(); }
                    @Override public void truncate(long size) throws java.io.IOException { delegate.truncate(size); }
                    @Override public void force(boolean metaData) throws java.io.IOException { delegate.force(metaData); }
                    @Override public void close() throws java.io.IOException {
                        delegate.close();
                        throw new java.io.IOException(msg);
                    }
                };
            }
        };

        RecoveryManager failingManager = new RecoveryManager(failingIO, failDir, options);
        assertThatThrownBy(failingManager::recover)
                .isInstanceOfSatisfying(StorageException.class, e -> {
                    assertThat(e.code()).isEqualTo(ErrorCode.IO);
                    assertThat(e.getSuppressed()).hasSize(3);
                });
    }
}

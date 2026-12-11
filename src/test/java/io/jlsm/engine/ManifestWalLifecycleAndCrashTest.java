package io.jlsm.engine;

import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.DurabilityMode;
import io.jlsm.api.ErrorCode;
import io.jlsm.api.KVDatabase;
import io.jlsm.api.StorageException;
import io.jlsm.api.WriteBatch;
import io.jlsm.internal.io.ChannelIO;
import io.jlsm.internal.io.FaultInjectingStorage;
import io.jlsm.internal.io.LockHandle;
import io.jlsm.internal.io.StandardStorageIO;
import io.jlsm.internal.io.StorageIO;
import io.jlsm.wal.DefaultWalWriter;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ManifestWalLifecycleAndCrashTest {

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static void copyDir(Path src, Path dst) throws Exception {
        Files.createDirectories(dst);
        try (var stream = Files.list(src)) {
            for (Path p : (Iterable<Path>) stream::iterator) {
                if (p.getFileName().toString().endsWith(".tmp")) {
                    continue;
                }
                if (Files.isRegularFile(p)) {
                    try {
                        Files.copy(p, dst.resolve(p.getFileName()));
                    } catch (java.nio.file.NoSuchFileException ignored) {
                        // File was atomically replaced/deleted by concurrent background maintenance.
                    }
                }
            }
        }
    }

    @Test
    @DisplayName("Database opens cleanly from crash image with torn MANIFEST tail and diagnostics stays read-only")
    void tornManifestCrashImageRecoversAndDiagnosticsDoesNotMutate(@TempDir Path root) throws Exception {
        DatabaseOptions opts = DatabaseOptions.defaults()
                .withMemtableBytes(400L)
                .withDurabilityMode(DurabilityMode.SYNC);

        Path live = root.resolve("live");
        Files.createDirectories(live);
        Path image = root.resolve("crash-image");

        try (KVDatabase db = KVDatabase.open(live, opts)) {
            for (int i = 0; i < 40; i++) {
                db.put(bytes("k-" + i), new byte[30]);
            }
        }
        copyDir(live, image);

        Files.deleteIfExists(image.resolve("LOCK"));
        Path manifest = image.resolve("MANIFEST");
        try (FileChannel ch = FileChannel.open(manifest, StandardOpenOption.WRITE)) {
            ByteBuffer tornTail = ByteBuffer.allocate(12).order(ByteOrder.BIG_ENDIAN);
            tornTail.putInt(96);
            tornTail.putLong(0x0102030405060708L);
            tornTail.flip();
            ch.write(tornTail, ch.size());
        }
        long tornSize = Files.size(manifest);

        // Bug 11: StorageDiagnostics must not mutate torn MANIFEST
        IntegrityReport report = StorageDiagnostics.inspect(image);
        assertThat(report.tornFramesDetected()).isGreaterThanOrEqualTo(1);
        assertThat(Files.size(manifest)).isEqualTo(tornSize);

        // Bug 10: KVDatabase.open must recover clean snapshot despite torn tail
        try (DefaultStorageEngine reopened = EngineTestSupport.openEngine(image, opts)) {
            assertThat(reopened.get(bytes("k-1"))).isNotNull();
            assertThat(reopened.get(bytes("k-39"))).isNotNull();
            EngineInvariantValidator.validateAll(reopened);
        }
    }

    @Test
    @DisplayName("Bug 10 live intercept: tearing every live MANIFEST frame write recovers all acknowledged puts")
    void liveManifestWritesTruncatedAtEveryFrameRecoverAllAcknowledgedWrites(@TempDir Path root) throws Exception {
        Path live = root.resolve("live");
        Files.createDirectories(live);
        Path snapshotsRoot = root.resolve("crash-images");
        Files.createDirectories(snapshotsRoot);

        Map<String, String> acknowledged = new LinkedHashMap<>();
        record CrashImage(Path dir, Map<String, String> expected) {}
        List<CrashImage> captured = new ArrayList<>();
        AtomicBoolean armed = new AtomicBoolean(false);
        StandardStorageIO delegate = new StandardStorageIO();

        StorageIO crashCapturingIo = new StorageIO() {
            @Override
            public ChannelIO openRead(Path file) throws IOException {
                return delegate.openRead(file);
            }

            @Override
            public ChannelIO createNew(Path file) throws IOException {
                return delegate.createNew(file);
            }

            @Override
            public ChannelIO openReadWrite(Path file) throws IOException {
                ChannelIO real = delegate.openReadWrite(file);
                if (!file.getFileName().toString().equals(RecoveryManager.MANIFEST_FILE_NAME)) {
                    return real;
                }
                return new ChannelIO() {
                    @Override
                    public int read(ByteBuffer dst, long position) throws IOException {
                        return real.read(dst, position);
                    }

                    @Override
                    public int write(ByteBuffer src, long position) throws IOException {
                        if (armed.get() && position > 0 && src.remaining() >= 4) {
                            int idx = captured.size();
                            Path crashDir = snapshotsRoot.resolve("img-" + idx);
                            try {
                                copyDir(live, crashDir);
                                Files.deleteIfExists(crashDir.resolve(RecoveryManager.LOCK_FILE_NAME));
                                ByteBuffer partial = src.duplicate();
                                int cutLen = Math.max(1, partial.remaining() / 2);
                                partial.limit(partial.position() + cutLen);
                                try (FileChannel mCh = FileChannel.open(
                                        crashDir.resolve(RecoveryManager.MANIFEST_FILE_NAME),
                                        StandardOpenOption.WRITE)) {
                                    while (partial.hasRemaining()) {
                                        mCh.write(partial, position + (partial.position() - src.position()));
                                    }
                                }
                                captured.add(new CrashImage(crashDir, new LinkedHashMap<>(acknowledged)));
                            } catch (Exception e) {
                                throw new IOException("Failed to capture crash image", e);
                            }
                        }
                        return real.write(src, position);
                    }

                    @Override public long size() throws IOException { return real.size(); }
                    @Override public void truncate(long size) throws IOException { real.truncate(size); }
                    @Override public void force(boolean metaData) throws IOException { real.force(metaData); }
                    @Override public void close() throws IOException { real.close(); }
                };
            }

            @Override public void atomicMove(Path source, Path target) throws IOException { delegate.atomicMove(source, target); }
            @Override public void syncDirectory(Path directory) throws IOException { delegate.syncDirectory(directory); }
            @Override public void deleteIfExists(Path file) throws IOException { delegate.deleteIfExists(file); }
            @Override public LockHandle acquireLock(Path lockFile) throws IOException { return delegate.acquireLock(lockFile); }
        };

        DatabaseOptions opts = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.SYNC)
                .withMemtableBytes(512L)
                .withCompactionTrigger(2);

        RecoveryResult rec = new RecoveryManager(crashCapturingIo, live, opts).recover();
        try (DefaultStorageEngine db = new DefaultStorageEngine(crashCapturingIo, live, opts, rec)) {
            armed.set(true);
            for (int round = 0; round < 6; round++) {
                String k = "live-k-" + round;
                String v = "live-val-" + round + "-" + "x".repeat(32);
                db.put(bytes(k), bytes(v));
                acknowledged.put(k, v);
                db.rotateMemTable();
                db.flushImmutableMemTable();
            }
            db.awaitBackgroundTasks();
        }

        assertThat(captured).isNotEmpty();
        for (CrashImage crash : captured) {
            try (KVDatabase reopened = KVDatabase.open(crash.dir(), opts)) {
                for (Map.Entry<String, String> entry : crash.expected().entrySet()) {
                    assertThat(reopened.get(bytes(entry.getKey())))
                            .as("Crash image %s must preserve acknowledged key %s", crash.dir().getFileName(), entry.getKey())
                            .isEqualTo(bytes(entry.getValue()));
                }
            }
        }
    }

    @Test
    @DisplayName("StorageDiagnostics.inspect detects torn WAL frame without modifying the WAL file")
    void inspectCountsTornWalTailWithoutMutating(@TempDir Path dir) throws Exception {
        try (KVDatabase db = KVDatabase.open(dir, DatabaseOptions.defaults())) {
            for (int i = 0; i < 5; i++) {
                db.put(bytes("k" + i), bytes("v" + i));
            }
            db.sync();
        }

        Path latestWal;
        try (var stream = Files.list(dir)) {
            latestWal = stream.filter(p -> p.getFileName().toString().endsWith(".wal"))
                    .max(java.util.Comparator.comparing(p -> p.getFileName().toString()))
                    .orElseThrow();
        }
        try (FileChannel ch = FileChannel.open(latestWal, StandardOpenOption.WRITE)) {
            ch.write(ByteBuffer.wrap(new byte[]{1, 2, 3, 4, 5, 6, 7}), ch.size());
        }
        long tornWalSize = Files.size(latestWal);

        IntegrityReport report = StorageDiagnostics.inspect(dir);
        assertThat(report.tornFramesDetected()).isEqualTo(1);
        assertThat(Files.size(latestWal)).isEqualTo(tornWalSize);
    }

    @Test
    @DisplayName("Damaged MANIFEST header magic or mid-frame byte throws ErrorCode.CORRUPTION on open")
    void damagedManifestThrowsCorruption(@TempDir Path dir) throws Exception {
        try (KVDatabase db = KVDatabase.open(dir, DatabaseOptions.defaults())) {
            db.put(bytes("k"), bytes("v"));
        }

        Path manifest = dir.resolve("MANIFEST");
        byte[] original = Files.readAllBytes(manifest);

        // Corrupt magic header byte -> CORRUPTION (Bug 19)
        byte[] badMagic = original.clone();
        badMagic[0] ^= 0x01;
        Files.write(manifest, badMagic);
        assertThatThrownBy(() -> KVDatabase.open(dir, DatabaseOptions.defaults()))
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CORRUPTION));

        // Corrupt complete first frame CRC payload -> CORRUPTION
        byte[] badPayload = original.clone();
        badPayload[12] ^= 0x55;
        Files.write(manifest, badPayload);
        assertThatThrownBy(() -> KVDatabase.open(dir, DatabaseOptions.defaults()))
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CORRUPTION));
    }

    @Test
    @DisplayName("Repeated empty open/close cycles do not accumulate WAL files (Bug 12)")
    void repeatedEmptyReopensKeepWalFileCountBounded(@TempDir Path dir) throws Exception {
        try (KVDatabase db = KVDatabase.open(dir, DatabaseOptions.defaults())) {
            db.put(bytes("seed"), bytes("1"));
        }
        for (int i = 0; i < 60; i++) {
            try (DefaultStorageEngine engine = EngineTestSupport.openEngine(dir, DatabaseOptions.defaults())) {
                EngineInvariantValidator.validateDiskManifestConsistency(engine);
            }
        }
        try (var stream = Files.list(dir)) {
            long walCount = stream.filter(p -> p.getFileName().toString().endsWith(".wal")).count();
            assertThat(walCount).isLessThanOrEqualTo(3L);
        }
    }

    @Test
    @DisplayName("WAL replay preserves chronological order across 3 open sessions (Sabotage 08)")
    void walReplayOrderAcrossMultipleReopensPreservesLatestValue(@TempDir Path dir) throws Exception {
        DatabaseOptions opts = DatabaseOptions.defaults();
        try (KVDatabase db = KVDatabase.open(dir, opts)) {
            db.put(bytes("k"), bytes("v1"));
        }
        try (KVDatabase db = KVDatabase.open(dir, opts)) {
            db.put(bytes("k"), bytes("v2"));
        }
        try (KVDatabase db = KVDatabase.open(dir, opts)) {
            db.put(bytes("other"), bytes("v3"));
            assertThat(db.get(bytes("k"))).isEqualTo(bytes("v2"));
        }
        try (DefaultStorageEngine db = EngineTestSupport.openEngine(dir, opts)) {
            assertThat(db.get(bytes("k"))).isEqualTo(bytes("v2"));
            EngineInvariantValidator.validateAll(db);
        }
    }

    @Test
    @DisplayName("Stray unreserved WAL files left at nextFileId and nextFileId+1 are cleaned before open and rotation")
    void strayUnreservedWalAtNextFileIdIsCleanedBeforeRotation(@TempDir Path dir) throws Exception {
        long nextId;
        try (DefaultStorageEngine db = EngineTestSupport.openEngine(dir, DatabaseOptions.defaults())) {
            db.put(bytes("k"), bytes("v"));
            nextId = db.manifestStore().currentSnapshot().nextFileId();
        }
        Path strayActive = dir.resolve(RecoveryManager.walFileName(nextId));
        Path strayNext = dir.resolve(RecoveryManager.walFileName(nextId + 1));
        Files.write(strayActive, new byte[]{0x11, 0x22, 0x33});
        Files.write(strayNext, new byte[]{0x44, 0x55, 0x66});

        try (DefaultStorageEngine db = EngineTestSupport.openEngine(dir, DatabaseOptions.defaults())) {
            assertThat(Files.exists(strayNext)).isFalse();
            assertThat(Files.size(strayActive)).isEqualTo(DefaultWalWriter.HEADER_SIZE);
            db.rotateMemTable();
            db.put(bytes("after"), bytes("ok"));
            EngineInvariantValidator.validateAll(db);
        }
    }

    @Test
    @DisplayName("WriteBatch WAL write failure does not apply any batch entries to MemTable (Sabotage 30)")
    void writeBatchWalFailureAppliesZeroEntriesToMemTable(@TempDir Path dir) throws Exception {
        FaultInjectingStorage storage = new FaultInjectingStorage(new StandardStorageIO());
        DatabaseOptions opts = DatabaseOptions.defaults().withDurabilityMode(DurabilityMode.BUFFERED);
        RecoveryResult recovery = new RecoveryManager(storage, dir, opts).recover();
        try (DefaultStorageEngine db = new DefaultStorageEngine(storage, dir, opts, recovery)) {
            db.put(bytes("base"), bytes("val"));
            storage.setDiskFull(true);
            try (WriteBatch batch = WriteBatch.create()) {
                batch.put(bytes("k1"), bytes("v1"));
                batch.put(bytes("k2"), bytes("v2"));
                assertThatThrownBy(() -> db.write(batch)).isInstanceOf(StorageException.class);
            } finally {
                storage.reset();
            }
            assertThat(db.get(bytes("base"))).isEqualTo(bytes("val"));
            assertThat(db.get(bytes("k1"))).isNull();
            assertThat(db.get(bytes("k2"))).isNull();
        }
    }

    @Test
    @DisplayName("Failed WAL rotation MANIFEST directory sync preserves prior MANIFEST snapshot on reopen (Sabotage 34)")
    void failedManifestCommitPreservesPreviousStateOnReopen(@TempDir Path dir) throws Exception {
        FaultInjectingStorage storage = new FaultInjectingStorage(new StandardStorageIO());
        DatabaseOptions opts = DatabaseOptions.defaults().withDurabilityMode(DurabilityMode.SYNC);
        RecoveryResult recovery = new RecoveryManager(storage, dir, opts).recover();
        DefaultStorageEngine db = new DefaultStorageEngine(storage, dir, opts, recovery);
        db.put(bytes("persisted"), bytes("before-failure"));
        db.sync();

        storage.failOnSyncDirectory(true);
        assertThatThrownBy(db::rotateMemTable)
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.POISONED));
        storage.reset();

        assertThatThrownBy(db::close)
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.POISONED));

        try (KVDatabase reopened = KVDatabase.open(dir, opts)) {
            assertThat(Arrays.equals(reopened.get(bytes("persisted")), bytes("before-failure"))).isTrue();
        }
    }
}

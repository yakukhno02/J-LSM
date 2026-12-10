package io.jlsm.engine;

import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.ErrorCode;
import io.jlsm.api.KVDatabase;
import io.jlsm.api.StorageException;
import io.jlsm.internal.io.ChannelIO;
import io.jlsm.internal.io.LockHandle;
import io.jlsm.internal.io.StandardStorageIO;
import io.jlsm.internal.io.StorageIO;
import io.jlsm.manifest.DefaultManifestStore;
import io.jlsm.manifest.ManifestSnapshot;
import io.jlsm.manifest.TableMeta;
import io.jlsm.manifest.WalMeta;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StorageDiagnosticsTest {

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("Inspect reports healthy status on valid database directory")
    void testInspectHealthyDatabase(@TempDir Path tempDir) throws Exception {
        StorageIO storageIO = new StandardStorageIO();

        // 1. Unopened / empty directory
        IntegrityReport emptyReport = StorageDiagnostics.inspect(storageIO, tempDir);
        assertThat(emptyReport.isHealthy()).isTrue();
        assertThat(emptyReport.hasWarnings()).isTrue();
        assertThat(StorageDiagnostics.cleanupOrphanFiles(tempDir)).isZero();

        // 2. Populated database with flush so SSTable verification branch executes
        DatabaseOptions opts = DatabaseOptions.defaults().withMemtableBytes(1024L * 10);
        try (KVDatabase db = KVDatabase.open(tempDir, opts)) {
            byte[] val = new byte[256];
            for (int i = 0; i < 60; i++) {
                db.put(bytes("key-" + i), val);
            }
            db.sync();
        }

        IntegrityReport report = StorageDiagnostics.inspect(storageIO, tempDir);
        assertThat(report.isHealthy()).isTrue();
        assertThat(report.hasErrors()).isFalse();
        assertThat(report.hasWarnings()).isFalse();
        assertThat(report.totalOrphanFiles()).isZero();
        assertThat(report.verifiedTablesCount()).isGreaterThanOrEqualTo(1);
        assertThat(report.verifiedWalsCount()).isGreaterThanOrEqualTo(1);
        assertThat(report.verifiedWalRecordsCount()).isGreaterThanOrEqualTo(1);
        assertThat(report.toFormattedSummary()).contains("status=HEALTHY");
        assertThat(StorageDiagnostics.isHealthyDirectory(storageIO, tempDir)).isTrue();
        Path corruptedDir = tempDir.resolve("bad-check");
        Files.createDirectories(corruptedDir);
        Files.write(corruptedDir.resolve("MANIFEST"), new byte[]{1, 2, 3});
        assertThat(StorageDiagnostics.isHealthyDirectory(storageIO, corruptedDir)).isFalse();

        IntegrityReport synthetic = new IntegrityReport(
                false, 1, 2, 3, 4, 5, 6, 2, 3, 1, List.of("warn-1"), List.of("err-1"));
        assertThat(synthetic.hasWarnings()).isTrue();
        assertThat(synthetic.totalOrphanFiles()).isEqualTo(5);
        assertThat(synthetic.toFormattedSummary())
                .contains("COMPROMISED")
                .contains("Warnings (1)")
                .contains("warn-1")
                .contains("Errors (1)")
                .contains("err-1");

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        StorageDiagnostics.printReport(report, new PrintStream(baos));
        assertThat(report.warnings()).noneMatch(w -> w.contains("Torn trailing frame"));
        String printed = baos.toString(StandardCharsets.UTF_8);
        assertThat(printed)
                .contains("=================================================================================")
                .contains("J-LSM STORAGE DIAGNOSTICS REPORT")
                .contains(report.toFormattedSummary());
    }

    @Test
    @DisplayName("Bug #11: inspect opens MANIFEST and WAL read-only without mutating torn tails")
    void testInspectIsStrictlyReadOnlyOnTornManifestAndWal(@TempDir Path tempDir) throws Exception {
        try (KVDatabase db = KVDatabase.open(tempDir, DatabaseOptions.defaults())) {
            db.put(bytes("k1"), bytes("v1"));
            db.put(bytes("k2"), bytes("v2"));
        }

        Path manifestPath = tempDir.resolve(RecoveryManager.MANIFEST_FILE_NAME);
        byte[] manifestBefore = Files.readAllBytes(manifestPath);
        byte[] manifestWithTornTail = Arrays.copyOf(manifestBefore, manifestBefore.length + 11);
        manifestWithTornTail[manifestBefore.length] = 1;
        Files.write(manifestPath, manifestWithTornTail);

        Path activeWal = null;
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(tempDir, "*.wal")) {
            for (Path p : ds) {
                activeWal = p;
                break;
            }
        }
        assertThat(activeWal).isNotNull();
        byte[] walBefore = Files.readAllBytes(activeWal);
        byte[] walWithTornTail = Arrays.copyOf(walBefore, walBefore.length + 7);
        walWithTornTail[walBefore.length] = 42;
        Files.write(activeWal, walWithTornTail);

        IntegrityReport report = StorageDiagnostics.inspect(tempDir);
        assertThat(report.isHealthy()).isTrue();
        assertThat(report.tornFramesDetected()).isEqualTo(2);
        // Physical files MUST NOT be truncated or altered by inspect()
        assertThat(Files.readAllBytes(manifestPath)).isEqualTo(manifestWithTornTail);
        assertThat(Files.readAllBytes(activeWal)).isEqualTo(walWithTornTail);
    }

    @Test
    @DisplayName("Inspect detects orphan SSTables and cleanupOrphanFiles removes them")
    void testOrphanFileDetectionAndCleanup(@TempDir Path tempDir) throws Exception {
        StorageIO storageIO = new StandardStorageIO();

        try (KVDatabase db = KVDatabase.open(tempDir, DatabaseOptions.defaults())) {
            db.put(bytes("k"), bytes("v"));
        }

        // Inject orphan files
        Path orphanSst = tempDir.resolve("999999.sst");
        Path orphanTmp = tempDir.resolve("temporary.tmp");
        Path orphanWal = tempDir.resolve("888888.wal");
        Files.write(orphanSst, new byte[100]);
        Files.write(orphanTmp, new byte[50]);
        Files.write(orphanWal, new byte[20]);

        IntegrityReport report = StorageDiagnostics.inspect(storageIO, tempDir);
        assertThat(report.orphanTablesCount()).isEqualTo(1);
        assertThat(report.orphanWalsCount()).isEqualTo(1);
        assertThat(report.hasWarnings()).isTrue();

        // Cleanup via 1-arg overload as well as 2-arg overload
        int cleaned = StorageDiagnostics.cleanupOrphanFiles(tempDir);
        assertThat(cleaned).isGreaterThanOrEqualTo(3);
        assertThat(Files.exists(orphanSst)).isFalse();
        assertThat(Files.exists(orphanTmp)).isFalse();
        assertThat(Files.exists(orphanWal)).isFalse();
    }

    @Test
    @DisplayName("Inspect handles non-existent directory and null arguments")
    void testNullAndNonExistentDir(@TempDir Path tempDir) throws Exception {
        StorageIO storageIO = new StandardStorageIO();
        Path nonExistent = tempDir.resolve("sub_does_not_exist");

        IntegrityReport report = StorageDiagnostics.inspect(storageIO, nonExistent);
        assertThat(report.isHealthy()).isFalse();
        assertThat(report.hasErrors()).isTrue();
        assertThat(report.toFormattedSummary()).contains("status=COMPROMISED");
        assertThat(StorageDiagnostics.isHealthyDirectory(nonExistent)).isFalse();

        assertThatThrownBy(() -> StorageDiagnostics.inspect(null, tempDir))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> StorageDiagnostics.inspect(storageIO, null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    @DisplayName("Inspect detects missing or corrupted referenced files in manifest")
    void testMissingReferencedFiles(@TempDir Path tempDir) throws Exception {
        StorageIO storageIO = new StandardStorageIO();
        Path manifestPath = tempDir.resolve("MANIFEST");

        ManifestSnapshot snapshot = new ManifestSnapshot(
                1,
                10,
                100,
                List.of(new WalMeta(1, true), new WalMeta(2, false)),
                List.of(new TableMeta(3, 0, 10, 5, 2048))
        );

        try (ChannelIO channel = storageIO.createNew(manifestPath);
             DefaultManifestStore store = DefaultManifestStore.open(channel, manifestPath, ManifestSnapshot.empty())) {
            store.commit(snapshot);
        }

        // Neither WAL 1, WAL 2, nor SSTable 3 exist on disk
        IntegrityReport report = StorageDiagnostics.inspect(storageIO, tempDir);
        assertThat(report.hasWarnings()).isTrue(); // missing sealed wal is warning
        assertThat(report.hasErrors()).isTrue();   // missing active wal and missing sst are errors
        assertThat(report.errors()).anyMatch(e -> e.contains("Active WAL file missing"));
        assertThat(report.errors()).anyMatch(e -> e.contains("Referenced SSTable file missing"));
    }

    @Test
    @DisplayName("Analyze disk space calculates size and file counts")
    void testAnalyzeDiskSpace(@TempDir Path tempDir) throws Exception {
        StorageDiagnostics.DiskSpaceBreakdown empty = StorageDiagnostics.analyzeDiskSpace(tempDir.resolve("missing"));
        assertThat(empty.totalBytes()).isEqualTo(0L);

        try (KVDatabase db = KVDatabase.open(tempDir, DatabaseOptions.defaults())) {
            db.put(bytes("key"), bytes("val"));
            db.sync();
        }
        Files.createDirectories(tempDir.resolve("subdir"));
        Files.write(tempDir.resolve("scratch.tmp"), new byte[32]);

        StorageDiagnostics.DiskSpaceBreakdown populated = StorageDiagnostics.analyzeDiskSpace(tempDir);
        assertThat(populated.totalBytes()).isGreaterThan(0L);
        assertThat(populated.walBytes()).isGreaterThan(0L);
        assertThat(populated.tempFileCount()).isEqualTo(1);
        assertThat(populated.tempBytes()).isEqualTo(32L);
        assertThat(StorageDiagnostics.isHealthyDirectory(tempDir)).isTrue();
    }

    @Test
    @DisplayName("Inspect and cleanup handle corrupted MANIFEST, corrupted SSTable/WAL, mismatched SSTable ID, and I/O errors")
    void testCorruptedArtifactsAndIoFailures(@TempDir Path tempDir) throws Exception {
        StorageIO realIO = new StandardStorageIO();

        // 1. Produce a real flushed SSTable in a donor DB so we can test SSTable ID mismatch cleanly
        Path donorDir = tempDir.resolve("donor");
        Files.createDirectories(donorDir);
        try (KVDatabase donor = KVDatabase.open(donorDir, DatabaseOptions.defaults().withMemtableBytes(4096L))) {
            byte[] val = new byte[256];
            for (int i = 0; i < 40; i++) {
                donor.put(bytes("k-" + i), val);
            }
        }
        Path donorSst = null;
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(donorDir, "*.sst")) {
            for (Path p : ds) {
                donorSst = p;
                break;
            }
        }
        assertThat(donorSst).isNotNull();

        // 2. Test dir with mismatched SSTable ID (tableId 999 != donor tableId), corrupted SSTable 998, and corrupted WAL 2
        Path testDir = tempDir.resolve("corrupted-artifacts");
        Files.createDirectories(testDir);
        Files.copy(donorSst, testDir.resolve("000999.sst"));
        Files.write(testDir.resolve("000998.sst"), new byte[]{1, 2, 3, 4});
        Files.write(testDir.resolve("000002.wal"), new byte[]{9, 8, 7, 6});

        Path manifestPath = testDir.resolve("MANIFEST");
        ManifestSnapshot badRefsSnapshot = new ManifestSnapshot(
                1,
                1000,
                50,
                List.of(new WalMeta(2, false)),
                List.of(
                        new TableMeta(999, 0, 1, 10, Files.size(testDir.resolve("000999.sst"))),
                        new TableMeta(998, 0, 1, 10, 4)
                )
        );
        try (ChannelIO ch = realIO.createNew(manifestPath);
             DefaultManifestStore store = DefaultManifestStore.open(ch, manifestPath, ManifestSnapshot.empty())) {
            store.commit(badRefsSnapshot);
        }

        IntegrityReport corruptedArtifactsReport = StorageDiagnostics.inspect(realIO, testDir);
        assertThat(corruptedArtifactsReport.isHealthy()).isFalse();
        assertThat(corruptedArtifactsReport.errors()).anyMatch(e -> e.contains("does not match catalog ID"));
        assertThat(corruptedArtifactsReport.errors()).anyMatch(e -> e.contains("Corrupted or unreadable SSTable"));
        assertThat(corruptedArtifactsReport.errors()).anyMatch(e -> e.contains("Corrupted WAL file"));

        // 3. StorageIO failure when deleting orphan files
        Files.write(testDir.resolve("extra.tmp"), new byte[]{1});
        StorageIO failingDeleteIO = new DelegatingStorageIO(realIO) {
            @Override
            public void deleteIfExists(Path file) throws IOException {
                throw new IOException("simulated delete failure");
            }
        };
        assertThatThrownBy(() -> StorageDiagnostics.cleanupOrphanFiles(failingDeleteIO, testDir))
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.IO));

        // 4. StorageIO failure when opening MANIFEST read-only
        StorageIO failingOpenIO = new DelegatingStorageIO(realIO) {
            @Override
            public ChannelIO openRead(Path file) throws IOException {
                throw new IOException("simulated open manifest failure");
            }
        };
        IntegrityReport ioErrorReport = StorageDiagnostics.inspect(failingOpenIO, testDir);
        assertThat(ioErrorReport.isHealthy()).isFalse();
        assertThat(ioErrorReport.errors()).anyMatch(e -> e.contains("I/O error opening MANIFEST"));

        // 5. Corrupted MANIFEST bytes
        Files.write(manifestPath, new byte[]{0, 1, 2, 3, 4, 5});
        IntegrityReport badManifestReport = StorageDiagnostics.inspect(realIO, testDir);
        assertThat(badManifestReport.isHealthy()).isFalse();
        assertThat(badManifestReport.errors()).anyMatch(e -> e.contains("Failed to read MANIFEST catalog"));
        assertThat(StorageDiagnostics.isHealthyDirectory(realIO, testDir)).isFalse();

        assertThatThrownBy(() -> StorageDiagnostics.cleanupOrphanFiles(realIO, testDir))
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.IO));
    }

    private static class DelegatingStorageIO implements StorageIO {
        private final StorageIO delegate;

        DelegatingStorageIO(StorageIO delegate) {
            this.delegate = delegate;
        }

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
            return delegate.openReadWrite(file);
        }

        @Override
        public void atomicMove(Path source, Path target) throws IOException {
            delegate.atomicMove(source, target);
        }

        @Override
        public void syncDirectory(Path directory) throws IOException {
            delegate.syncDirectory(directory);
        }

        @Override
        public void deleteIfExists(Path file) throws IOException {
            delegate.deleteIfExists(file);
        }

        @Override
        public LockHandle acquireLock(Path lockFile) throws IOException {
            return delegate.acquireLock(lockFile);
        }
    }

    @Test
    @DisplayName("analyzeDiskSpace accurately aggregates SSTables, WALs, manifests, temp files, and ignores subdirectories")
    void testAnalyzeDiskSpaceWithSstablesAndDetails(@TempDir Path tempDir) throws Exception {
        DatabaseOptions opts = DatabaseOptions.defaults()
                .withDurabilityMode(io.jlsm.api.DurabilityMode.BUFFERED)
                .withMemtableBytes(4096L);
        try (DefaultStorageEngine engine = EngineTestSupport.openEngine(tempDir, opts)) {
            for (int i = 0; i < 60; i++) {
                engine.put(bytes("dk-" + i), new byte[128]);
            }
            engine.rotateMemTable();
            engine.flushImmutableMemTable();
        }
        Files.createDirectories(tempDir.resolve("ignored-subdir"));
        Files.write(tempDir.resolve("MANIFEST.extra"), new byte[10]);
        Files.write(tempDir.resolve("other.txt"), new byte[15]);
        Files.write(tempDir.resolve("temp1.tmp"), new byte[20]);

        StorageDiagnostics.DiskSpaceBreakdown ds = StorageDiagnostics.analyzeDiskSpace(tempDir);
        assertThat(ds.sstableCount()).isGreaterThanOrEqualTo(1);
        assertThat(ds.sstableBytes()).isGreaterThan(0L);
        assertThat(ds.walCount()).isGreaterThanOrEqualTo(1);
        assertThat(ds.walBytes()).isGreaterThan(0L);
        assertThat(ds.manifestBytes()).isGreaterThanOrEqualTo(Files.size(tempDir.resolve("MANIFEST")) + 10L);
        assertThat(ds.tempFileCount()).isEqualTo(1);
        assertThat(ds.tempBytes()).isEqualTo(20L);
        assertThat(ds.totalBytes()).isGreaterThanOrEqualTo(ds.sstableBytes() + ds.walBytes() + ds.manifestBytes() + ds.tempBytes() + 15L);
    }
}

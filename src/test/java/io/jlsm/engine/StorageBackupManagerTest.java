package io.jlsm.engine;

import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.ErrorCode;
import io.jlsm.api.KVDatabase;
import io.jlsm.api.StorageException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StorageBackupManagerTest {

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("Create, verify, and restore hot backup")
    void testBackupAndRestore(@TempDir Path tempDir) throws Exception {
        Path dbDir = tempDir.resolve("db");
        Path backupDir = tempDir.resolve("backup");
        Path restoreDir = tempDir.resolve("restored");

        try (KVDatabase db = KVDatabase.open(dbDir, DatabaseOptions.defaults())) {
            db.put(bytes("key1"), bytes("value1"));
            db.put(bytes("key2"), bytes("value2"));
            db.sync();
        }

        StorageBackupManager manager = new StorageBackupManager();
        StorageBackupManager.BackupInfo info = manager.createBackup(dbDir, backupDir);

        assertThat(info.entries()).isNotEmpty();
        assertThat(info.totalBackupSizeBytes()).isGreaterThan(0L);
        assertThat(manager.verifyBackup(backupDir)).isTrue();

        manager.restoreBackup(backupDir, restoreDir);

        try (KVDatabase restoredDb = KVDatabase.open(restoreDir, DatabaseOptions.defaults())) {
            assertThat(restoredDb.get(bytes("key1"))).isEqualTo(bytes("value1"));
            assertThat(restoredDb.get(bytes("key2"))).isEqualTo(bytes("value2"));
        }

        List<StorageBackupManager.BackupInfo> list = manager.listBackups(tempDir);
        assertThat(list).hasSize(1);

        assertThat(manager.deleteBackup(backupDir)).isTrue();
        assertThat(manager.verifyBackup(backupDir)).isFalse();
    }

    @Test
    @DisplayName("Backup validation handles non-existent paths")
    void testBackupValidation(@TempDir Path tempDir) {
        StorageBackupManager manager = new StorageBackupManager();
        Path nonExistent = tempDir.resolve("missing");

        assertThatThrownBy(() -> manager.createBackup(nonExistent, tempDir.resolve("b")))
                .isInstanceOf(Exception.class);
    }

    @Test
    @DisplayName("Backup detects missing manifest, corrupted files, bad metadata, and empty backup roots")
    void testBackupErrorAndCorruptionEdgeCases(@TempDir Path tempDir) throws Exception {
        StorageBackupManager manager = new StorageBackupManager();

        // 1. Source dir exists without MANIFEST
        Path noManifestDir = tempDir.resolve("no-manifest");
        Files.createDirectories(noManifestDir);
        assertThatThrownBy(() -> manager.createBackup(noManifestDir, tempDir.resolve("b1")))
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CORRUPTION));

        // 2. Create real backup, then test verify/restore edge failures
        Path dbDir = tempDir.resolve("db-valid");
        Path backupDir = tempDir.resolve("backup-valid");
        try (KVDatabase db = KVDatabase.open(dbDir, DatabaseOptions.defaults())) {
            db.put(bytes("k"), bytes("v"));
            db.sync();
        }
        manager.createBackup(dbDir, backupDir);

        // Modify bytes of backed-up MANIFEST -> CRC mismatch
        Path backedUpManifest = backupDir.resolve("MANIFEST");
        byte[] orig = Files.readAllBytes(backedUpManifest);
        byte[] flipped = orig.clone();
        flipped[flipped.length - 1] ^= 0x01;
        Files.write(backedUpManifest, flipped);
        assertThat(manager.verifyBackup(backupDir)).isFalse();
        assertThatThrownBy(() -> manager.restoreBackup(backupDir, tempDir.resolve("restore-fail")))
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CORRUPTION));

        // Different size fails verification
        Files.write(backedUpManifest, new byte[orig.length + 1]);
        assertThat(manager.verifyBackup(backupDir)).isFalse();

        // Deleted file fails verification
        Files.deleteIfExists(backedUpManifest);
        assertThat(manager.verifyBackup(backupDir)).isFalse();

        // Corrupt BACKUP_META fails readMetadata and is skipped by listBackups
        Path badMetaDir = tempDir.resolve("bad-meta-backup");
        Files.createDirectories(badMetaDir);
        Files.writeString(badMetaDir.resolve("BACKUP_META"), "only-one-line\n");
        assertThatThrownBy(() -> StorageBackupManager.readMetadata(badMetaDir.resolve("BACKUP_META")))
                .isInstanceOf(StorageException.class);
        assertThat(manager.listBackups(tempDir.resolve("does-not-exist"))).isEmpty();

        // Truncated BACKUP_META (declared count > actual lines)
        Files.writeString(badMetaDir.resolve("BACKUP_META"), "id\n1\n1\n1\n5\nMANIFEST,10,10\n");
        assertThat(StorageBackupManager.readMetadata(badMetaDir.resolve("BACKUP_META")).entries()).hasSize(1);

        // deleteBackup on non-existent directory returns false
        assertThat(manager.deleteBackup(tempDir.resolve("non-existent-backup"))).isFalse();
    }

    @Test
    @DisplayName("Backup and verification stream multi-block (>4KB) SSTables cleanly")
    void testBackupMultiBlockSstStreamingCrc(@TempDir Path tempDir) throws Exception {
        Path dbDir = tempDir.resolve("db-large");
        Path backupDir = tempDir.resolve("backup-large");
        Path restoreDir = tempDir.resolve("restore-large");

        DatabaseOptions opts = DatabaseOptions.defaults()
                .withDurabilityMode(io.jlsm.api.DurabilityMode.BUFFERED)
                .withMemtableBytes(64L * 1024);
        try (KVDatabase db = KVDatabase.open(dbDir, opts)) {
            for (int i = 0; i < 80; i++) {
                db.put(bytes(String.format("bk-%04d", i)), bytes("payload-" + "B".repeat(200)));
            }
            ((DefaultStorageEngine) db).rotateMemTable();
            ((DefaultStorageEngine) db).flushImmutableMemTable();
        }

        StorageBackupManager manager = new StorageBackupManager();
        StorageBackupManager.BackupInfo info = manager.createBackup(dbDir, backupDir);
        assertThat(info.entries()).anyMatch(e -> e.fileName().endsWith(".sst") && e.fileSize() > 8192L);
        assertThat(manager.verifyBackup(backupDir)).isTrue();
        manager.restoreBackup(backupDir, restoreDir);
        try (KVDatabase restored = KVDatabase.open(restoreDir, opts)) {
            assertThat(restored.get(bytes("bk-0000"))).isNotNull();
            assertThat(restored.get(bytes("bk-0079"))).isNotNull();
        }
    }
}

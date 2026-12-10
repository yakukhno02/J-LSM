package io.jlsm.engine;

import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.DurabilityMode;
import io.jlsm.api.KVDatabase;
import io.jlsm.internal.io.ChannelIO;
import io.jlsm.internal.io.LockHandle;
import io.jlsm.internal.io.StandardStorageIO;
import io.jlsm.internal.io.StorageIO;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

class DurabilityAndPowerLossTest {

    private static byte[] bytes(String s) {
        return s.getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }

    /**
     * Decorator simulating volatile OS page cache vs. durable disk image on force() / syncDirectory().
     */
    private static final class PowerLossSimulatingStorageIO implements StorageIO {
        private final StorageIO delegate = new StandardStorageIO();
        private final Map<Path, byte[]> forcedSnapshot = new ConcurrentHashMap<>();
        private final List<Path> directorySyncs = new CopyOnWriteArrayList<>();

        private Path key(Path file) {
            return file.toAbsolutePath().normalize();
        }

        private void snapshotForced(Path file) throws IOException {
            Path k = key(file);
            if (Files.exists(k)) {
                forcedSnapshot.put(k, Files.readAllBytes(k));
            }
        }

        void simulatePowerLoss() throws IOException {
            for (Map.Entry<Path, byte[]> entry : forcedSnapshot.entrySet()) {
                Path target = entry.getKey();
                if (Files.exists(target)) {
                    Files.write(target, entry.getValue(),
                            StandardOpenOption.TRUNCATE_EXISTING,
                            StandardOpenOption.WRITE);
                }
            }
        }

        int directorySyncCount(Path dir) {
            Path target = key(dir);
            int count = 0;
            for (Path p : directorySyncs) {
                if (p.equals(target)) {
                    count++;
                }
            }
            return count;
        }

        void clearDirectorySyncs() {
            directorySyncs.clear();
        }

        @Override
        public ChannelIO openRead(Path file) throws IOException {
            return delegate.openRead(file);
        }

        @Override
        public ChannelIO createNew(Path file) throws IOException {
            ChannelIO real = delegate.createNew(file);
            Path k = key(file);
            forcedSnapshot.put(k, new byte[0]);
            return wrap(k, real);
        }

        @Override
        public ChannelIO openReadWrite(Path file) throws IOException {
            ChannelIO real = delegate.openReadWrite(file);
            Path k = key(file);
            forcedSnapshot.putIfAbsent(k, Files.exists(k) ? Files.readAllBytes(k) : new byte[0]);
            return wrap(k, real);
        }

        @Override
        public void atomicMove(Path source, Path target) throws IOException {
            delegate.atomicMove(source, target);
            forcedSnapshot.remove(key(source));
            snapshotForced(target);
        }

        @Override
        public void syncDirectory(Path directory) throws IOException {
            directorySyncs.add(key(directory));
            delegate.syncDirectory(directory);
        }

        @Override
        public void deleteIfExists(Path file) throws IOException {
            forcedSnapshot.remove(key(file));
            delegate.deleteIfExists(file);
        }

        @Override
        public LockHandle acquireLock(Path lockFile) throws IOException {
            return delegate.acquireLock(lockFile);
        }

        private ChannelIO wrap(Path k, ChannelIO real) {
            return new ChannelIO() {
                @Override
                public int read(ByteBuffer dst, long position) throws IOException {
                    return real.read(dst, position);
                }

                @Override
                public int write(ByteBuffer src, long position) throws IOException {
                    return real.write(src, position);
                }

                @Override
                public long size() throws IOException {
                    return real.size();
                }

                @Override
                public void truncate(long size) throws IOException {
                    real.truncate(size);
                }

                @Override
                public void force(boolean metaData) throws IOException {
                    real.force(metaData);
                    if (Files.exists(k)) {
                        forcedSnapshot.put(k, Files.readAllBytes(k));
                    }
                }

                @Override
                public void close() throws IOException {
                    real.close();
                }
            };
        }
    }

    @Test
    @DisplayName("RecoveryManager.recover() syncs database directory during startup recovery")
    void recoveryManagerSyncsDirectory(@TempDir Path dir) throws Exception {
        PowerLossSimulatingStorageIO io = new PowerLossSimulatingStorageIO();
        DatabaseOptions opts = DatabaseOptions.defaults().withDurabilityMode(DurabilityMode.BUFFERED);

        RecoveryResult result = new RecoveryManager(io, dir, opts).recover();
        try (DefaultStorageEngine db = new DefaultStorageEngine(io, dir, opts, result)) {
            assertThat(io.directorySyncCount(dir)).isGreaterThanOrEqualTo(1);
            db.put(bytes("k"), bytes("v"));
        }
    }

    @Test
    @DisplayName("Unforced BUFFERED put is lost on power loss unless engine.sync() is called")
    void bufferedWriteSurvivesPowerLossOnlyAfterEngineSync(@TempDir Path dir) throws Exception {
        PowerLossSimulatingStorageIO io = new PowerLossSimulatingStorageIO();
        DatabaseOptions opts = DatabaseOptions.defaults().withDurabilityMode(DurabilityMode.BUFFERED);

        RecoveryResult rec = new RecoveryManager(io, dir, opts).recover();
        try (DefaultStorageEngine db = new DefaultStorageEngine(io, dir, opts, rec)) {
            db.put(bytes("synced-k"), bytes("synced-v"));
            db.sync();
            db.put(bytes("buffered-unflushed-k"), bytes("lost-v"));

            // Simulate sudden OS crash dropping unforced page-cache writes
            io.simulatePowerLoss();
        }

        try (KVDatabase reopened = KVDatabase.open(dir, opts)) {
            assertThat(reopened.get(bytes("synced-k"))).isEqualTo(bytes("synced-v"));
            assertThat(reopened.get(bytes("buffered-unflushed-k"))).isNull();
        }
    }

    @Test
    @DisplayName("engine.backup() forces active WAL so buffered writes survive both source power loss and backup restore")
    void backupSyncsActiveWalAndCapturesBufferedWrites(@TempDir Path root) throws Exception {
        Path liveDir = root.resolve("live");
        Path backupDir = root.resolve("backup");
        Path restoreDir = root.resolve("restored");
        Files.createDirectories(liveDir);

        PowerLossSimulatingStorageIO io = new PowerLossSimulatingStorageIO();
        DatabaseOptions opts = DatabaseOptions.defaults().withDurabilityMode(DurabilityMode.BUFFERED);

        RecoveryResult rec = new RecoveryManager(io, liveDir, opts).recover();
        try (DefaultStorageEngine db = new DefaultStorageEngine(io, liveDir, opts, rec)) {
            db.put(bytes("backup-k"), bytes("backup-v"));
            // Buffered write was NOT synced manually yet; backup() must call walLog.syncActive()
            db.backup(backupDir);
            io.simulatePowerLoss();
        }

        // Source DB retains buffered-k because backup() called force() via walLog.syncActive()
        try (KVDatabase reopenedSource = KVDatabase.open(liveDir, opts)) {
            assertThat(reopenedSource.get(bytes("backup-k"))).isEqualTo(bytes("backup-v"));
        }

        // Restored backup also has backup-k
        StorageBackupManager backupManager = new StorageBackupManager();
        assertThat(backupManager.verifyBackup(backupDir)).isTrue();
        backupManager.restoreBackup(backupDir, restoreDir);
        try (KVDatabase reopenedBackup = KVDatabase.open(restoreDir, opts)) {
            assertThat(reopenedBackup.get(bytes("backup-k"))).isEqualTo(bytes("backup-v"));
        }
    }

    @Test
    @DisplayName("rotateMemTable() calls syncDirectory after MANIFEST update for crash durability")
    void rotateMemTableSyncsDirectoryAfterManifestCommit(@TempDir Path dir) throws Exception {
        PowerLossSimulatingStorageIO io = new PowerLossSimulatingStorageIO();
        DatabaseOptions opts = DatabaseOptions.defaults().withDurabilityMode(DurabilityMode.BUFFERED);

        RecoveryResult rec = new RecoveryManager(io, dir, opts).recover();
        try (DefaultStorageEngine db = new DefaultStorageEngine(io, dir, opts, rec)) {
            db.put(bytes("rk"), bytes("rv"));
            io.clearDirectorySyncs();
            db.rotateMemTable();
            assertThat(io.directorySyncCount(dir)).isGreaterThanOrEqualTo(1);
        }
    }
}

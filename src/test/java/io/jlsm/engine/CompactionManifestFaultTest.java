package io.jlsm.engine;

import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.ErrorCode;
import io.jlsm.api.KVDatabase;
import io.jlsm.api.StorageException;
import io.jlsm.internal.io.ChannelIO;
import io.jlsm.internal.io.LockHandle;
import io.jlsm.internal.io.StandardStorageIO;
import io.jlsm.internal.io.StorageIO;
import io.jlsm.testutil.TestSupport;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CompactionManifestFaultTest {

    @TempDir
    Path tempDir;

    @Test
    @DisplayName("Sabotage 12 & H15: MANIFEST commit write failure during compaction keeps all input .sst files intact and recovers")
    void testSabotage12CompactionManifestFailurePreservesInputs() throws Exception {
        StandardStorageIO delegate = new StandardStorageIO();
        AtomicBoolean failManifestWrite = new AtomicBoolean(false);
        StorageIO storage = new StorageIO() {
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
                ChannelIO ch = delegate.openReadWrite(file);
                if (!file.getFileName().toString().equals(RecoveryManager.MANIFEST_FILE_NAME)) {
                    return ch;
                }
                return new ChannelIO() {
                    @Override public int read(ByteBuffer dst, long position) throws IOException { return ch.read(dst, position); }
                    @Override public int write(ByteBuffer src, long position) throws IOException {
                        if (failManifestWrite.get()) {
                            throw new IOException("FaultInjection: simulated MANIFEST write failure during compaction");
                        }
                        return ch.write(src, position);
                    }
                    @Override public long size() throws IOException { return ch.size(); }
                    @Override public void truncate(long size) throws IOException { ch.truncate(size); }
                    @Override public void force(boolean metaData) throws IOException { ch.force(metaData); }
                    @Override public void close() throws IOException { ch.close(); }
                };
            }

            @Override public void atomicMove(Path source, Path target) throws IOException { delegate.atomicMove(source, target); }
            @Override public void syncDirectory(Path directory) throws IOException { delegate.syncDirectory(directory); }
            @Override public void deleteIfExists(Path file) throws IOException { delegate.deleteIfExists(file); }
            @Override public LockHandle acquireLock(Path lockFile) throws IOException { return delegate.acquireLock(lockFile); }
        };

        DatabaseOptions opts = TestSupport.bufferedOptions(4096L, 10);
        RecoveryResult recovery = new RecoveryManager(storage, tempDir, opts).recover();
        DefaultStorageEngine db = new DefaultStorageEngine(storage, tempDir, opts, recovery);
        for (int batch = 0; batch < 2; batch++) {
            for (int i = 0; i < 15; i++) {
                db.put(TestSupport.utf8(String.format("k-%d-%02d", batch, i)), TestSupport.utf8("val-" + "A".repeat(40)));
            }
            db.rotateMemTable();
            db.flushImmutableMemTable();
        }
        db.awaitBackgroundTasks();

        List<Path> beforeSsts;
        try (Stream<Path> s = Files.list(tempDir)) {
            beforeSsts = s.filter(p -> p.getFileName().toString().endsWith(".sst")).toList();
        }
        assertThat(beforeSsts).hasSizeGreaterThanOrEqualTo(2);

        // Fail MANIFEST commit write during compaction -> triggers POISONED while input SSTables stay intact on disk
        failManifestWrite.set(true);
        assertThatThrownBy(() -> db.performCompaction(true))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.POISONED));
        failManifestWrite.set(false);

        for (Path sst : beforeSsts) {
            assertThat(Files.exists(sst)).isTrue();
        }

        assertThatThrownBy(db::close)
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.POISONED));

        // Reopening recovers cleanly from the pre-compaction MANIFEST with all records intact
        try (KVDatabase reopened = KVDatabase.open(tempDir, opts)) {
            for (int batch = 0; batch < 2; batch++) {
                for (int i = 0; i < 15; i++) {
                    assertThat(reopened.get(TestSupport.utf8(String.format("k-%d-%02d", batch, i))))
                            .isEqualTo(TestSupport.utf8("val-" + "A".repeat(40)));
                }
            }
        }
    }
}

package io.jlsm.wal;

import io.jlsm.api.DurabilityMode;
import io.jlsm.api.ErrorCode;
import io.jlsm.api.StorageException;
import io.jlsm.internal.io.ChannelIO;
import io.jlsm.internal.io.FaultInjectingStorage;
import io.jlsm.internal.io.LockHandle;
import io.jlsm.internal.io.StandardStorageIO;
import io.jlsm.internal.io.StorageIO;
import io.jlsm.internal.model.BatchOperation;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RecordCursor;
import io.jlsm.internal.model.RecordKind;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WalLogTest {

    @TempDir
    Path tempDir;

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("Formats WAL file names/paths and replaces pre-existing WAL files on createActiveWriter")
    void testNamingAndCreateActiveWriterReplacesStaleFile() throws Exception {
        assertThat(WalLog.walFileName(1L)).isEqualTo("000001.wal");
        assertThat(WalLog.walFileName(42L)).isEqualTo("000042.wal");
        assertThat(WalLog.walPath(tempDir, 7L)).isEqualTo(tempDir.resolve("000007.wal"));

        Path stale = WalLog.walPath(tempDir, 3L);
        Files.write(stale, new byte[512]);
        assertThat(Files.size(stale)).isEqualTo(512L);

        StandardStorageIO storageIO = new StandardStorageIO();
        try (WalWriter writer = WalLog.createActiveWriter(storageIO, tempDir, 3L, DurabilityMode.BUFFERED)) {
            assertThat(writer.bytesWritten()).isEqualTo(DefaultWalWriter.HEADER_SIZE);
        }
        assertThat(Files.size(stale)).isEqualTo(DefaultWalWriter.HEADER_SIZE);
    }

    @Test
    @DisplayName("createActiveWriter closes channel and preserves suppressed close exception when writer initialization fails")
    void testCreateActiveWriterCleansUpChannelOnFailure() {
        AtomicBoolean closed = new AtomicBoolean(false);
        StorageIO failingChannelStorage = new StorageIO() {
            @Override
            public ChannelIO openRead(Path file) {
                throw new UnsupportedOperationException();
            }

            @Override
            public ChannelIO createNew(Path file) {
                return new ChannelIO() {
                    @Override public int read(ByteBuffer dst, long position) { return -1; }
                    @Override public int write(ByteBuffer src, long position) throws IOException {
                        throw new IOException("header write failed");
                    }
                    @Override public long size() { return 0; }
                    @Override public void truncate(long newSize) {}
                    @Override public void force(boolean metaData) {}
                    @Override public void close() throws IOException {
                        closed.set(true);
                        throw new IOException("close also failed");
                    }
                };
            }

            @Override public ChannelIO openReadWrite(Path file) { throw new UnsupportedOperationException(); }
            @Override public void atomicMove(Path source, Path target) {}
            @Override public void syncDirectory(Path directory) {}
            @Override public void deleteIfExists(Path file) {}
            @Override public LockHandle acquireLock(Path lockFile) { throw new UnsupportedOperationException(); }
        };

        assertThatThrownBy(() -> WalLog.createActiveWriter(
                failingChannelStorage, tempDir, 1L, DurabilityMode.BUFFERED))
                .isInstanceOfSatisfying(StorageException.class, e -> {
                    assertThat(e.code()).isEqualTo(ErrorCode.IO);
                    assertThat(closed).isTrue();
                    assertThat(e.getSuppressed()).hasSize(1);
                    assertThat(e.getSuppressed()[0]).hasMessageContaining("close also failed");
                });
    }

    @Test
    @DisplayName("WalLog tracks active writer, sync, rotation via sealAndOpenNext, and close idempotency")
    void testLifecycleRotationAndCloseBehavior() throws Exception {
        FaultInjectingStorage storageIO = new FaultInjectingStorage(new StandardStorageIO());
        WalWriter initial = WalLog.createActiveWriter(storageIO, tempDir, 1L, DurabilityMode.BUFFERED);
        WalLog log = new WalLog(storageIO, tempDir, DurabilityMode.BUFFERED, 1L, initial);

        assertThat(log.activeWalId()).isEqualTo(1L);
        assertThat(log.activeWriter()).isSameAs(initial);
        assertThat(log.activeBytesWritten()).isEqualTo(DefaultWalWriter.HEADER_SIZE);

        log.append(1L, RecordKind.PUT, bytes("k1"), bytes("v1"));
        log.appendRangeDelete(2L, bytes("a"), bytes("m"));
        log.appendBatch(3L, List.of(BatchOperation.put(bytes("b"), bytes("vb"))));
        assertThat(log.activeBytesWritten()).isGreaterThan(DefaultWalWriter.HEADER_SIZE);

        storageIO.failOnFsync(true);
        assertThatThrownBy(log::syncActive)
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.IO));
        storageIO.failOnFsync(false);
        log.syncActive();

        // Rotate to WAL #2; old writer must be closed
        log.sealAndOpenNext(2L);
        assertThat(log.activeWalId()).isEqualTo(2L);
        assertThat(log.activeWriter()).isNotNull().isNotSameAs(initial);
        assertThatThrownBy(() -> initial.append(99L, RecordKind.PUT, bytes("x"), bytes("y")))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CLOSED));

        // Verify records persisted in WAL #1
        Path wal1 = WalLog.walPath(tempDir, 1L);
        try (DefaultWalReader reader = DefaultWalReader.open(new StandardStorageIO().openRead(wal1), wal1);
             RecordCursor cursor = reader.openCursor()) {
            int count = 0;
            while (cursor.advance()) {
                InternalRecord rec = cursor.current();
                assertThat(rec.sequence()).isPositive();
                count++;
            }
            assertThat(count).isEqualTo(3);
        }

        // IOException during sealAndOpenNext createNew wraps cleanly in StorageException(IO)
        storageIO.failOnCreateNew(true);
        assertThatThrownBy(() -> log.sealAndOpenNext(3L))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.IO));
        assertThat(log.activeWriter()).isNull();
        assertThat(log.activeBytesWritten()).isZero();
        storageIO.failOnCreateNew(false);

        // syncActive and sealAndOpenNext tolerate null activeWriter after failure or close
        log.syncActive();
        log.sealAndOpenNext(4L);
        assertThat(log.activeWalId()).isEqualTo(4L);

        WalWriter fourth = log.activeWriter();
        log.close();
        assertThat(log.activeWriter()).isNull();
        assertThat(log.activeBytesWritten()).isZero();
        log.syncActive();
        log.close(); // idempotent

        assertThatThrownBy(() -> fourth.append(10L, RecordKind.PUT, bytes("z"), bytes("vz")))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CLOSED));
    }

    @Test
    @DisplayName("deleteRetired and deleteRetiredFiles handle empty/null inputs, skip null IDs, and count IO failures")
    void testDeleteRetiredAndFailureCounting() throws Exception {
        FaultInjectingStorage storageIO = new FaultInjectingStorage(new StandardStorageIO());
        WalWriter w1 = WalLog.createActiveWriter(storageIO, tempDir, 10L, DurabilityMode.BUFFERED);
        WalLog log = new WalLog(storageIO, tempDir, DurabilityMode.BUFFERED, 10L, w1);
        try {
            assertThat(log.deleteRetired(null)).isZero();
            assertThat(log.deleteRetired(List.of())).isZero();

            Path wal1 = WalLog.walPath(tempDir, 1L);
            Path wal2 = WalLog.walPath(tempDir, 2L);
            Files.writeString(wal1, "w1");
            Files.writeString(wal2, "w2");

            assertThat(log.deleteRetired(Arrays.asList(1L, null, 999L))).isZero();
            assertThat(Files.exists(wal1)).isFalse();

            // Inject delete failure for wal2
            storageIO.failOnDeleteIfExists(true);
            assertThat(log.deleteRetired(List.of(2L, 3L))).isEqualTo(2);
            storageIO.failOnDeleteIfExists(false);
            assertThat(Files.exists(wal2)).isTrue();

            assertThat(WalLog.deleteRetiredFiles(storageIO, tempDir, List.of(2L))).isZero();
            assertThat(Files.exists(wal2)).isFalse();
        } finally {
            log.close();
        }
    }
}

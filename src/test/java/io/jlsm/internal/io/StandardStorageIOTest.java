package io.jlsm.internal.io;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StandardStorageIOTest {

    @TempDir
    Path tempDir;

    private final StandardStorageIO storage = new StandardStorageIO();

    public static final class LockHolder {
        public static void main(String[] args) throws Exception {
            Path lockFile = Path.of(args[0]);
            try (LockHandle handle = new StandardStorageIO().acquireLock(lockFile)) {
                System.out.println("LOCKED");
                System.out.flush();
                System.in.read();
            }
        }
    }

    @Test
    @DisplayName("Covers FileChannelIO and FileLockHandle lifecycle, force, truncate, and close idempotency")
    void testFileChannelIoAndFileLockHandleLifecycle() throws IOException {
        Path file = tempDir.resolve("lifecycle.bin");
        FileChannelIO ch = (FileChannelIO) storage.createNew(file);
        ch.write(ByteBuffer.wrap(new byte[]{1, 2, 3, 4}), 0L);
        ch.force(false);
        ch.force(true);
        assertThat(ch.size()).isEqualTo(4L);
        assertThatThrownBy(() -> ch.truncate(-1L)).isInstanceOf(IllegalArgumentException.class);
        ch.truncate(2L);
        assertThat(ch.size()).isEqualTo(2L);
        assertThat(ch.fileChannel().isOpen()).isTrue();
        ch.close();
        assertThat(ch.fileChannel().isOpen()).isFalse();
        ch.close(); // idempotent

        assertThatThrownBy(() -> ch.read(ByteBuffer.allocate(1), 0L))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Channel is closed");
        assertThatThrownBy(() -> ch.write(ByteBuffer.allocate(1), 0L))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Channel is closed");
        assertThatThrownBy(ch::size)
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Channel is closed");
        assertThatThrownBy(() -> ch.truncate(0L))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Channel is closed");
        assertThatThrownBy(() -> ch.force(true))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Channel is closed");

        Path lockPath = tempDir.resolve("single.lock");
        FileLockHandle lock = (FileLockHandle) storage.acquireLock(lockPath);
        assertThat(lock.fileLock().isValid()).isTrue();
        assertThat(lock.fileLock().acquiredBy().isOpen()).isTrue();
        lock.close();
        assertThat(lock.fileLock().isValid()).isFalse();
        assertThat(lock.fileLock().acquiredBy().isOpen()).isFalse();
        lock.close(); // idempotent
        // Lock can now be reacquired immediately because channel & lock were released
        try (LockHandle reacquired = storage.acquireLock(lockPath)) {
            assertThat(reacquired).isNotNull();
        }
    }

    @Test
    @DisplayName("acquireLock throws IOException when lock is already held by another OS process")
    void testAcquireLockContendedByExternalProcess() throws Exception {
        Path lockFile = tempDir.resolve("external.lock");
        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String projectClasses = Path.of(StorageIO.class.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
        String testClasses = Path.of(StandardStorageIOTest.class.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
        String fullCp = projectClasses + java.io.File.pathSeparator + testClasses
                + java.io.File.pathSeparator + System.getProperty("java.class.path");

        Process process = new ProcessBuilder(javaBin, "-cp", fullCp, LockHolder.class.getName(), lockFile.toString()).start();
        try {
            java.io.BufferedReader out = new java.io.BufferedReader(
                    new java.io.InputStreamReader(process.getInputStream(), java.nio.charset.StandardCharsets.UTF_8));
            assertThat(out.readLine()).isEqualTo("LOCKED");
            assertThatThrownBy(() -> storage.acquireLock(lockFile))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("Lock is already held by another process");
        } finally {
            process.getOutputStream().close();
            process.waitFor();
            if (process.isAlive()) {
                process.destroyForcibly();
            }
        }
    }

    @Test
    @DisplayName("Validates null paths, non-directory syncDirectory early return, deleteIfExists dir error, and lock failures")
    void testValidationSyncNonDirAndLockFailures() throws IOException {
        Path file = tempDir.resolve("regular.txt");
        try (ChannelIO ch = storage.createNew(file)) {
            ch.write(ByteBuffer.wrap(new byte[]{1, 2}), 0L);
        }
        // syncDirectory returns early on non-existent paths and non-directory files
        storage.syncDirectory(tempDir.resolve("missing-subdir"));
        storage.syncDirectory(file);

        // Non-empty directory deletion throws IOException
        assertThatThrownBy(() -> storage.deleteIfExists(tempDir)).isInstanceOf(IOException.class);

        // acquireLock on a directory fails cleanly and translates/throws IOException
        assertThatThrownBy(() -> storage.acquireLock(tempDir)).isInstanceOf(IOException.class);

        assertThatThrownBy(() -> storage.openRead(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> storage.createNew(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> storage.openReadWrite(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> storage.atomicMove(null, file)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> storage.atomicMove(file, null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> storage.syncDirectory(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> storage.deleteIfExists(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> storage.acquireLock(null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    @DisplayName("createNew creates file and allows writing and reading")
    void testCreateNewAndRead() throws IOException {
        Path file = tempDir.resolve("test-create.bin");
        byte[] payload = "Hello LSM Storage!".getBytes(StandardCharsets.UTF_8);

        try (ChannelIO channel = storage.createNew(file)) {
            assertThat(channel.size()).isZero();
            ByteBuffer buf = ByteBuffer.wrap(payload);
            int written = channel.write(buf, 0L);
            assertThat(written).isEqualTo(payload.length);
            assertThat(channel.size()).isEqualTo(payload.length);
            channel.force(true);
        }

        // Verify read back with openRead
        try (ChannelIO readChannel = storage.openRead(file)) {
            assertThat(readChannel.size()).isEqualTo(payload.length);
            ByteBuffer readBuf = ByteBuffer.allocate(payload.length);
            int read = readChannel.read(readBuf, 0L);
            assertThat(read).isEqualTo(payload.length);
            assertThat(readBuf.array()).isEqualTo(payload);
        }
    }

    @Test
    @DisplayName("createNew fails if file already exists")
    void testCreateNewAlreadyExists() throws IOException {
        Path file = tempDir.resolve("existing.bin");
        Files.write(file, new byte[]{1, 2, 3});

        assertThatThrownBy(() -> storage.createNew(file))
                .isInstanceOf(FileAlreadyExistsException.class);
    }

    @Test
    @DisplayName("openRead fails if file does not exist")
    void testOpenReadNotExists() {
        Path file = tempDir.resolve("not-found.bin");
        assertThatThrownBy(() -> storage.openRead(file))
                .isInstanceOf(NoSuchFileException.class);
    }

    @Test
    @DisplayName("openReadWrite opens existing file or creates new")
    void testOpenReadWrite() throws IOException {
        Path file = tempDir.resolve("read-write.bin");

        // 1. Creates new
        try (ChannelIO channel = storage.openReadWrite(file)) {
            channel.write(ByteBuffer.wrap(new byte[]{10, 20}), 0L);
        }

        // 2. Opens existing without truncating
        try (ChannelIO channel = storage.openReadWrite(file)) {
            assertThat(channel.size()).isEqualTo(2L);
            channel.write(ByteBuffer.wrap(new byte[]{30, 40}), 2L);
            assertThat(channel.size()).isEqualTo(4L);
        }

        byte[] all = Files.readAllBytes(file);
        assertThat(all).containsExactly(10, 20, 30, 40);
    }

    @Test
    @DisplayName("truncate truncates file size")
    void testTruncate() throws IOException {
        Path file = tempDir.resolve("truncate.bin");
        try (ChannelIO channel = storage.createNew(file)) {
            channel.write(ByteBuffer.wrap(new byte[]{1, 2, 3, 4, 5}), 0L);
            assertThat(channel.size()).isEqualTo(5L);

            channel.truncate(3L);
            assertThat(channel.size()).isEqualTo(3L);

            assertThatThrownBy(() -> channel.truncate(-1L))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    @DisplayName("atomicMove moves source to target atomically")
    void testAtomicMove() throws IOException {
        Path source = tempDir.resolve("source.tmp");
        Path target = tempDir.resolve("target.sst");
        byte[] data = "table content".getBytes(StandardCharsets.UTF_8);

        Files.write(source, data);
        assertThat(Files.exists(source)).isTrue();
        assertThat(Files.exists(target)).isFalse();

        storage.atomicMove(source, target);

        assertThat(Files.exists(source)).isFalse();
        assertThat(Files.exists(target)).isTrue();
        assertThat(Files.readAllBytes(target)).isEqualTo(data);
    }

    @Test
    @DisplayName("deleteIfExists deletes file and returns cleanly if absent")
    void testDeleteIfExists() throws IOException {
        Path file = tempDir.resolve("to-delete.bin");
        Files.write(file, new byte[]{1});

        storage.deleteIfExists(file);
        assertThat(Files.exists(file)).isFalse();

        // Idempotent
        storage.deleteIfExists(file);
    }

    @Test
    @DisplayName("syncDirectory flushes directory metadata")
    void testSyncDirectory() throws IOException {
        Path subDir = tempDir.resolve("sub-dir");
        Files.createDirectories(subDir);
        storage.syncDirectory(subDir);

        // Non-directory path should safely return
        storage.syncDirectory(tempDir.resolve("absent"));
    }

    @Test
    @DisplayName("acquireLock acquires exclusive file lock and prevents double locking")
    void testFileLocking() throws IOException {
        Path lockFile = tempDir.resolve("LOCK");

        LockHandle lock1 = storage.acquireLock(lockFile);
        assertThat(lock1).isNotNull();

        // Second lock attempt from the same or another thread fails
        assertThatThrownBy(() -> storage.acquireLock(lockFile))
                .isInstanceOf(IOException.class);

        // Releasing lock allows subsequent acquisition
        lock1.close();
        // Idempotent close
        lock1.close();

        try (LockHandle lock2 = storage.acquireLock(lockFile)) {
            assertThat(lock2).isNotNull();
        }
    }

    @Test
    @DisplayName("Operations on closed ChannelIO throw IOException")
    void testClosedChannel() throws IOException {
        Path file = tempDir.resolve("closed.bin");
        ChannelIO channel = storage.createNew(file);
        channel.close();
        channel.close(); // idempotent

        assertThatThrownBy(() -> channel.read(ByteBuffer.allocate(1), 0L))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("closed");

        assertThatThrownBy(() -> channel.write(ByteBuffer.wrap(new byte[]{1}), 0L))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("closed");

        assertThatThrownBy(channel::size)
                .isInstanceOf(IOException.class);

        assertThatThrownBy(() -> channel.truncate(0L))
                .isInstanceOf(IOException.class);

        assertThatThrownBy(() -> channel.force(false))
                .isInstanceOf(IOException.class);
    }

    @Test
    @DisplayName("Creates missing parent directories automatically and exposes FileChannelIO and FileLockHandle accessors")
    void testMissingParentDirectoriesAndAccessors() throws IOException {
        Path nestedFile = tempDir.resolve("nested/dir/a/file.bin");
        try (ChannelIO ch = storage.createNew(nestedFile)) {
            assertThat(ch).isInstanceOf(FileChannelIO.class);
            FileChannelIO fcio = (FileChannelIO) ch;
            assertThat(fcio.path()).isEqualTo(nestedFile);
            assertThat(fcio.fileChannel()).isNotNull();
            assertThat(fcio.fileChannel().isOpen()).isTrue();
            fcio.write(ByteBuffer.wrap(new byte[]{1, 2, 3}), 0L);
            fcio.truncate(0L);
            assertThat(fcio.size()).isZero();
        }

        Path nestedRw = tempDir.resolve("nested/dir/b/rw.bin");
        try (ChannelIO ch = storage.openReadWrite(nestedRw)) {
            ch.write(ByteBuffer.wrap(new byte[]{42}), 0L);
        }

        Path nestedTarget = tempDir.resolve("nested/dir/c/moved.bin");
        storage.atomicMove(nestedRw, nestedTarget);
        assertThat(Files.exists(nestedTarget)).isTrue();

        Path nestedLock = tempDir.resolve("nested/dir/d/LOCK");
        try (LockHandle lh = storage.acquireLock(nestedLock)) {
            assertThat(lh).isInstanceOf(FileLockHandle.class);
            FileLockHandle flh = (FileLockHandle) lh;
            assertThat(flh.fileLock()).isNotNull();
            assertThat(flh.fileLock().isValid()).isTrue();
        }
    }
}

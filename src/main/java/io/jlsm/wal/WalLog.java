package io.jlsm.wal;

import io.jlsm.api.DurabilityMode;
import io.jlsm.api.ErrorCode;
import io.jlsm.api.StorageException;
import io.jlsm.internal.io.ChannelIO;
import io.jlsm.internal.io.StorageIO;
import io.jlsm.internal.model.BatchOperation;
import io.jlsm.internal.model.RecordKind;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.Objects;

/**
 * Coordinates WAL file naming, active writer rotation, and best-effort retirement cleanup.
 */
public final class WalLog {

    private final StorageIO storageIO;
    private final Path directory;
    private final DurabilityMode durabilityMode;
    private long activeWalId;
    private WalWriter activeWriter;

    public WalLog(StorageIO storageIO, Path directory, DurabilityMode durabilityMode, long activeWalId, WalWriter activeWriter) {
        this.storageIO = Objects.requireNonNull(storageIO, "storageIO cannot be null");
        this.directory = Objects.requireNonNull(directory, "directory cannot be null");
        this.durabilityMode = Objects.requireNonNull(durabilityMode, "durabilityMode cannot be null");
        this.activeWalId = activeWalId;
        this.activeWriter = Objects.requireNonNull(activeWriter, "activeWriter cannot be null");
    }

    public static String walFileName(long walId) {
        return String.format("%06d.wal", walId);
    }

    public static Path walPath(Path directory, long walId) {
        return directory.resolve(walFileName(walId));
    }

    public static WalWriter createActiveWriter(
            StorageIO storageIO,
            Path directory,
            long walId,
            DurabilityMode durabilityMode
    ) throws StorageException, IOException {
        Objects.requireNonNull(storageIO, "storageIO cannot be null");
        Objects.requireNonNull(directory, "directory cannot be null");
        Objects.requireNonNull(durabilityMode, "durabilityMode cannot be null");
        Path walPath = walPath(directory, walId);
        storageIO.deleteIfExists(walPath);
        ChannelIO channel = storageIO.createNew(walPath);
        try {
            return DefaultWalWriter.create(channel, walId, durabilityMode);
        } catch (StorageException | RuntimeException e) {
            try {
                channel.close();
            } catch (IOException closeEx) {
                e.addSuppressed(closeEx);
            }
            throw e;
        }
    }

    public long activeWalId() {
        return activeWalId;
    }

    public WalWriter activeWriter() {
        return activeWriter;
    }

    public long activeBytesWritten() {
        return activeWriter != null ? activeWriter.bytesWritten() : 0L;
    }

    public void append(long sequence, RecordKind kind, byte[] key, byte[] value) throws StorageException {
        activeWriter.append(sequence, kind, key, value);
    }

    public void appendRangeDelete(long sequence, byte[] fromKey, byte[] toKey) throws StorageException {
        activeWriter.appendRangeDelete(sequence, fromKey, toKey);
    }

    public void appendBatch(long startSequence, List<BatchOperation> operations) throws StorageException {
        activeWriter.appendBatch(startSequence, operations);
    }

    public void syncActive() throws StorageException {
        if (activeWriter != null) {
            activeWriter.sync();
        }
    }

    /**
     * Closes the current active WAL writer and opens a new active writer at {@code nextWalId}.
     * The old writer is always closed before creating the new file.
     */
    public void sealAndOpenNext(long nextWalId) throws StorageException {
        WalWriter oldWriter = activeWriter;
        activeWriter = null;
        if (oldWriter != null) {
            oldWriter.close();
        }
        try {
            activeWriter = createActiveWriter(storageIO, directory, nextWalId, durabilityMode);
            activeWalId = nextWalId;
        } catch (IOException e) {
            throw new StorageException(ErrorCode.IO, "Failed to create next WAL file: " + nextWalId, e);
        }
    }

    /**
     * Best-effort deletion of retired WAL files on disk.
     *
     * @return number of files that failed to delete due to an {@link IOException}
     */
    public int deleteRetired(Collection<Long> walIds) {
        return deleteRetiredFiles(storageIO, directory, walIds);
    }

    public static int deleteRetiredFiles(StorageIO storageIO, Path directory, Collection<Long> walIds) {
        Objects.requireNonNull(storageIO, "storageIO cannot be null");
        Objects.requireNonNull(directory, "directory cannot be null");
        if (walIds == null || walIds.isEmpty()) {
            return 0;
        }
        int failures = 0;
        for (Long walId : walIds) {
            if (walId == null) {
                continue;
            }
            Path path = walPath(directory, walId);
            try {
                storageIO.deleteIfExists(path);
            } catch (IOException e) {
                failures++;
            }
        }
        return failures;
    }

    public void close() throws StorageException {
        WalWriter writer = activeWriter;
        activeWriter = null;
        if (writer != null) {
            writer.close();
        }
    }
}

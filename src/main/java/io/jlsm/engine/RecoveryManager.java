package io.jlsm.engine;

import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.ErrorCode;
import io.jlsm.api.StorageException;
import io.jlsm.internal.io.ChannelIO;
import io.jlsm.internal.io.LockHandle;
import io.jlsm.internal.io.StorageIO;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RecordCursor;
import io.jlsm.manifest.DefaultManifestStore;
import io.jlsm.manifest.ManifestSnapshot;
import io.jlsm.manifest.ManifestStore;
import io.jlsm.manifest.WalList;
import io.jlsm.manifest.WalMeta;
import io.jlsm.mem.DefaultMemTable;
import io.jlsm.mem.MemTable;
import io.jlsm.wal.DefaultWalReader;
import io.jlsm.wal.WalLog;
import io.jlsm.wal.WalWriter;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

public final class RecoveryManager {

    public static final String LOCK_FILE_NAME = "LOCK";
    public static final String MANIFEST_FILE_NAME = "MANIFEST";

    private final StorageIO storageIO;
    private final Path directory;
    private final DatabaseOptions options;

    public RecoveryManager(StorageIO storageIO, Path directory, DatabaseOptions options) {
        this.storageIO = Objects.requireNonNull(storageIO, "storageIO cannot be null");
        this.directory = Objects.requireNonNull(directory, "directory cannot be null");
        this.options = Objects.requireNonNull(options, "options cannot be null");
    }

    public RecoveryResult recover() throws StorageException {
        LockHandle lockHandle = acquireLock();
        boolean success = false;
        ManifestStore manifestStore = null;
        WalWriter activeWalWriter = null;
        Throwable primaryFailure = null;

        try {
            Path manifestPath = directory.resolve(MANIFEST_FILE_NAME);
            boolean manifestExisted = Files.exists(manifestPath);

            manifestStore = openManifestStore();
            if (manifestExisted) {
                StorageDiagnostics.cleanupOrphanFiles(storageIO, directory);
            }

            ManifestSnapshot snapshot = manifestStore.currentSnapshot();
            MemTable memTable = new DefaultMemTable();

            ReplaySummary replay = replayWals(snapshot, memTable);
            long highSequence = Math.max(snapshot.highSequence(), replay.highestSeq());

            long activeWalId = snapshot.nextFileId();
            long nextFileId = activeWalId + 1;
            long nextEpoch = snapshot.epoch() + 1;

            memTable.attachWalId(activeWalId);
            activeWalWriter = WalLog.createActiveWriter(storageIO, directory, activeWalId, options.durabilityMode());

            WalList nextWals = snapshot.walList()
                    .withoutIds(replay.emptyPriorWalIds())
                    .sealAndAdd(activeWalId);

            ManifestSnapshot nextSnapshot = new ManifestSnapshot(
                    nextEpoch,
                    nextFileId,
                    highSequence,
                    nextWals.entries(),
                    snapshot.tables()
            );

            manifestStore.commit(nextSnapshot);
            storageIO.syncDirectory(directory);

            int cleanupFailures = WalLog.deleteRetiredFiles(storageIO, directory, replay.emptyPriorWalIds());

            success = true;
            return new RecoveryResult(
                    lockHandle,
                    manifestStore,
                    nextSnapshot,
                    memTable,
                    activeWalWriter,
                    highSequence,
                    activeWalId,
                    cleanupFailures
            );

        } catch (IOException e) {
            StorageException se = new StorageException(ErrorCode.IO, "I/O failure during recovery in " + directory, e);
            primaryFailure = se;
            throw se;
        } catch (Throwable t) {
            primaryFailure = t;
            throw t;
        } finally {
            if (!success) {
                if (activeWalWriter != null) {
                    try {
                        activeWalWriter.close();
                    } catch (Throwable closeEx) {
                        if (primaryFailure != null) {
                            primaryFailure.addSuppressed(closeEx);
                        }
                    }
                }
                if (manifestStore != null) {
                    try {
                        manifestStore.close();
                    } catch (Throwable closeEx) {
                        if (primaryFailure != null) {
                            primaryFailure.addSuppressed(closeEx);
                        }
                    }
                }
                try {
                    lockHandle.close();
                } catch (Throwable closeEx) {
                    if (primaryFailure != null) {
                        primaryFailure.addSuppressed(closeEx);
                    }
                }
            }
        }
    }

    private LockHandle acquireLock() throws StorageException {
        Path lockPath = directory.resolve(LOCK_FILE_NAME);
        try {
            return storageIO.acquireLock(lockPath);
        } catch (IOException e) {
            throw new StorageException(ErrorCode.LOCKED, "Could not acquire database lock on " + lockPath, e);
        }
    }

    private ManifestStore openManifestStore() throws StorageException {
        Path manifestPath = directory.resolve(MANIFEST_FILE_NAME);
        try {
            ChannelIO channel = storageIO.openReadWrite(manifestPath);
            return DefaultManifestStore.open(channel, manifestPath, ManifestSnapshot.empty());
        } catch (IOException e) {
            throw new StorageException(ErrorCode.IO, "Failed to open MANIFEST channel at " + manifestPath, e);
        }
    }

    private record ReplaySummary(long highestSeq, Set<Long> emptyPriorWalIds) {}

    private ReplaySummary replayWals(ManifestSnapshot snapshot, MemTable memTable) throws StorageException {
        long highestSeq = 0L;
        Set<Long> emptyPriorWalIds = new HashSet<>();

        List<WalMeta> walsToReplay = snapshot.wals().stream()
                .sorted(Comparator.comparingLong(WalMeta::walId))
                .toList();

        for (WalMeta wal : walsToReplay) {
            Path walPath = directory.resolve(walFileName(wal.walId()));
            long replayedInWal = 0L;
            try {
                ChannelIO channel = storageIO.openReadWrite(walPath);
                try (DefaultWalReader reader = DefaultWalReader.open(channel, walPath)) {
                    reader.recoverAndTruncateTail();

                    try (RecordCursor cursor = reader.openCursor()) {
                        while (cursor.advance()) {
                            InternalRecord record = cursor.current();
                            if (replayedInWal == 0L) {
                                memTable.attachWalId(wal.walId());
                            }
                            memTable.insert(record.key(), record, Long.MIN_VALUE);
                            replayedInWal++;
                            if (record.sequence() > highestSeq) {
                                highestSeq = record.sequence();
                            }
                        }
                    }
                }
            } catch (IOException e) {
                throw new StorageException(ErrorCode.IO, "Failed to replay WAL file: " + walPath, e);
            }
            if (replayedInWal == 0L) {
                emptyPriorWalIds.add(wal.walId());
            }
        }

        return new ReplaySummary(highestSeq, emptyPriorWalIds);
    }

    public static String walFileName(long fileId) {
        return WalLog.walFileName(fileId);
    }

    public static String sstFileName(long fileId) {
        return String.format("%06d.sst", fileId);
    }
}

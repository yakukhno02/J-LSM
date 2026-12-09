package io.jlsm.engine;

import io.jlsm.api.ClosableIterator;
import io.jlsm.api.CompactionStrategy;
import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.Entry;
import io.jlsm.api.ErrorCode;
import io.jlsm.api.KVDatabase;
import io.jlsm.api.Snapshot;
import io.jlsm.api.StorageException;
import io.jlsm.api.StorageMetrics;
import io.jlsm.api.WriteBatch;
import io.jlsm.compaction.CompactionPlan;
import io.jlsm.compaction.CompactionPlanner;
import io.jlsm.compaction.Compactor;
import io.jlsm.compaction.DefaultCompactor;
import io.jlsm.compaction.LeveledCompactionPlanner;
import io.jlsm.compaction.SizeTieredCompactionPlanner;
import io.jlsm.internal.io.ChannelIO;
import io.jlsm.internal.io.LockHandle;
import io.jlsm.internal.io.StorageIO;
import io.jlsm.internal.model.BatchOperation;
import io.jlsm.internal.model.ByteKey;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RecordCursor;
import io.jlsm.internal.model.RecordKind;
import io.jlsm.internal.model.RecordLimits;
import io.jlsm.manifest.DefaultManifestCompactor;
import io.jlsm.manifest.DefaultManifestStore;
import io.jlsm.manifest.ManifestSnapshot;
import io.jlsm.manifest.ManifestStore;
import io.jlsm.manifest.TableMeta;
import io.jlsm.manifest.WalList;
import io.jlsm.manifest.WalMeta;
import io.jlsm.mem.DefaultMemTable;
import io.jlsm.mem.MemTable;
import io.jlsm.sst.DefaultDiskStorageReader;
import io.jlsm.sst.DefaultSSTableFlusher;
import io.jlsm.sst.DefaultTableHandle;
import io.jlsm.sst.DiskStorageReader;
import io.jlsm.sst.SSTableFlusher;
import io.jlsm.sst.TableHandle;
import io.jlsm.wal.WalLog;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public final class DefaultStorageEngine implements KVDatabase {

    private final StorageIO storageIO;
    private final Path directory;
    private final DatabaseOptions options;
    private final LockHandle lockHandle;
    private ManifestStore manifestStore;
    private final DefaultManifestCompactor manifestCompactor;
    private final DiskStorageReader diskStorageReader;
    private final SSTableFlusher sstableFlusher;
    private final Compactor compactor;
    private final CompactionPlanner compactionPlanner;
    private final WalLog walLog;

    private final ReentrantLock stateLock = new ReentrantLock();
    private final Condition capacityAvailable = stateLock.newCondition();

    private final Set<ScanIterator> openScans = ConcurrentHashMap.newKeySet();
    private final Set<DefaultSnapshot> openSnapshots = ConcurrentHashMap.newKeySet();
    private final ExecutorService backgroundWorker;
    private final AtomicBoolean isCompacting = new AtomicBoolean(false);
    private final AtomicReference<StorageException> backgroundError = new AtomicReference<>();
    private final List<ObsoleteTable> obsoleteTables = new CopyOnWriteArrayList<>();
    private final MemoryBudgetManager memoryBudgetManager;
    private final AtomicLong putsCount = new AtomicLong(0L);
    private final AtomicLong getsCount = new AtomicLong(0L);
    private final AtomicLong deletesCount = new AtomicLong(0L);
    private final AtomicLong scansCount = new AtomicLong(0L);
    private final AtomicLong flushCount = new AtomicLong(0L);
    private final AtomicLong compactionCount = new AtomicLong(0L);
    private final AtomicLong backgroundCleanupFailures;

    private MemTable activeMemTable;
    private MemTable immutableMemTable;
    private long highSequence;
    private long maxTableSequence;
    private long nextFileId;
    private long currentEpoch;
    private long snapshotPinnedBytes;
    private int activeScanCount;

    private final List<TableHandle> liveTables;
    private volatile boolean closed;

    private record ObsoleteTable(long tableId, Path path, TableHandle handle) {
        boolean isClosed() {
            return handle.isClosed();
        }
    }

    public DefaultStorageEngine(
            StorageIO storageIO,
            Path directory,
            DatabaseOptions options,
            RecoveryResult recoveryResult
    ) throws StorageException {
        this(storageIO, directory, options, recoveryResult,
                new DefaultCompactor(directory, storageIO),
                createDefaultCompactionPlanner(options));
    }

    public DefaultStorageEngine(
            StorageIO storageIO,
            Path directory,
            DatabaseOptions options,
            RecoveryResult recoveryResult,
            Compactor compactor
    ) throws StorageException {
        this(storageIO, directory, options, recoveryResult, compactor,
                createDefaultCompactionPlanner(options));
    }

    public DefaultStorageEngine(
            StorageIO storageIO,
            Path directory,
            DatabaseOptions options,
            RecoveryResult recoveryResult,
            Compactor compactor,
            CompactionPlanner compactionPlanner
    ) throws StorageException {
        this.storageIO = Objects.requireNonNull(storageIO, "storageIO cannot be null");
        this.directory = Objects.requireNonNull(directory, "directory cannot be null");
        this.options = Objects.requireNonNull(options, "options cannot be null");
        Objects.requireNonNull(recoveryResult, "recoveryResult cannot be null");
        this.compactor = Objects.requireNonNull(compactor, "compactor cannot be null");
        this.compactionPlanner = Objects.requireNonNull(compactionPlanner, "compactionPlanner cannot be null");

        this.lockHandle = recoveryResult.lockHandle();
        this.manifestStore = recoveryResult.manifestStore();
        this.manifestCompactor = new DefaultManifestCompactor(storageIO, directory);
        this.activeMemTable = recoveryResult.activeMemTable();
        this.walLog = new WalLog(
                storageIO,
                directory,
                options.durabilityMode(),
                recoveryResult.activeWalId(),
                recoveryResult.activeWalWriter()
        );
        this.activeMemTable.attachWalId(this.walLog.activeWalId());
        this.highSequence = recoveryResult.highSequence();
        this.backgroundCleanupFailures = new AtomicLong(recoveryResult.initialCleanupFailures());
        this.memoryBudgetManager = new MemoryBudgetManager(options);
        this.memoryBudgetManager.setAllocated(this.activeMemTable.byteSize());

        ManifestSnapshot snapshot = recoveryResult.manifestSnapshot();
        this.currentEpoch = snapshot.epoch();
        this.nextFileId = snapshot.nextFileId();
        this.diskStorageReader = new DefaultDiskStorageReader();
        this.sstableFlusher = new DefaultSSTableFlusher(directory, storageIO);

        this.backgroundWorker = Executors.newSingleThreadExecutor(new ThreadFactory() {
            private final ThreadFactory defaultFactory = Executors.defaultThreadFactory();

            @Override
            public Thread newThread(Runnable r) {
                Thread t = defaultFactory.newThread(r);
                t.setName("jlsm-worker-" + directory.getFileName());
                t.setDaemon(true);
                return t;
            }
        });

        this.liveTables = new ArrayList<>();
        long maxSeq = 0L;
        for (TableMeta meta : snapshot.tables()) {
            Path sstPath = directory.resolve(RecoveryManager.sstFileName(meta.tableId()));
            TableHandle handle = DefaultTableHandle.open(storageIO, sstPath, meta);
            this.liveTables.add(handle);
            if (meta.maxSeq() > maxSeq) {
                maxSeq = meta.maxSeq();
            }
            if (this.compactionPlanner instanceof LeveledCompactionPlanner lcp) {
                int clampedLevel = Math.clamp(meta.level(), 0, lcp.maxLevels() - 1);
                lcp.assignLevel(meta.tableId(), clampedLevel);
            }
        }
        this.maxTableSequence = maxSeq;

        if (this.liveTables.size() >= options.compactionTrigger()) {
            scheduleCompaction();
        }
    }

    private static CompactionPlanner createDefaultCompactionPlanner(DatabaseOptions options) {
        if (options.compactionStrategy() == CompactionStrategy.LEVELED) {
            return new LeveledCompactionPlanner(
                    Math.max(2, options.compactionTrigger()),
                    LeveledCompactionPlanner.DEFAULT_BASE_LEVEL_SIZE_BYTES,
                    LeveledCompactionPlanner.DEFAULT_LEVEL_MULTIPLIER,
                    LeveledCompactionPlanner.DEFAULT_MAX_LEVELS,
                    Compactor.DEFAULT_TARGET_FILE_SIZE
            );
        }
        return new SizeTieredCompactionPlanner(options.compactionTrigger(), Compactor.DEFAULT_TARGET_FILE_SIZE);
    }

    @Override
    public void put(byte[] key, byte[] value) throws StorageException {
        applyMutation(key, value, RecordKind.PUT);
    }

    @Override
    public void delete(byte[] key) throws StorageException {
        applyMutation(key, null, RecordKind.DELETE);
    }

    @Override
    public void deleteRange(byte[] fromKey, byte[] toKey) throws StorageException {
        RecordLimits.validateNonEmptyKey(fromKey, "fromKey");
        RecordLimits.validateNonEmptyKey(toKey, "toKey");
        RecordLimits.validateRangeBoundsLength(fromKey.length, toKey.length);
        ByteKey bFrom = ByteKey.copyOf(fromKey);
        ByteKey bTo = ByteKey.copyOf(toKey);
        if (bFrom.compareTo(bTo) >= 0) {
            throw new IllegalArgumentException("fromKey must be strictly smaller than toKey: ["
                    + bFrom + ", " + bTo + ")");
        }

        deletesCount.incrementAndGet();
        memoryBudgetManager.checkBackpressure();
        enforceStorageLimits();

        stateLock.lock();
        try {
            ensureOpen();
            checkAndRotateMemTable();
            long seq = ++highSequence;
            walLog.appendRangeDelete(seq, fromKey, toKey);
            InternalRecord record = new InternalRecord.RangeDelete(bFrom, bTo, seq);
            long delta = activeMemTable.insert(bFrom, record, maxOpenSnapshotSequenceLocked());
            memoryBudgetManager.update(delta);
        } finally {
            stateLock.unlock();
        }
    }

    private void applyMutation(byte[] key, byte[] value, RecordKind kind) throws StorageException {
        boolean isDelete = kind == RecordKind.DELETE;
        validateKeyValue(key, value, isDelete);
        if (isDelete) {
            deletesCount.incrementAndGet();
        } else {
            putsCount.incrementAndGet();
        }
        memoryBudgetManager.checkBackpressure();
        enforceStorageLimits();

        stateLock.lock();
        try {
            ensureOpen();
            checkAndRotateMemTable();
            long seq = ++highSequence;
            walLog.append(seq, kind, key, value);
            ByteKey byteKey = ByteKey.copyOf(key);
            InternalRecord record = isDelete
                    ? new InternalRecord.Delete(byteKey, seq)
                    : new InternalRecord.Put(byteKey, value, seq);
            long delta = activeMemTable.insert(byteKey, record, maxOpenSnapshotSequenceLocked());
            memoryBudgetManager.update(delta);
        } finally {
            stateLock.unlock();
        }
    }

    @Override
    public byte[] get(byte[] key) throws StorageException {
        RecordLimits.validateNonEmptyKey(key, "key");
        RecordLimits.validateKeyValueLength(key.length, 0);
        getsCount.incrementAndGet();

        ByteKey byteKey = ByteKey.copyOf(key);
        MemTable activeSnap;
        MemTable immSnap;
        List<TableHandle> pinnedTables;

        stateLock.lock();
        try {
            ensureOpen();
            activeSnap = activeMemTable;
            immSnap = immutableMemTable;

            InternalRecord bestMem = bestMemTableRecord(activeSnap, immSnap, byteKey, Long.MAX_VALUE);
            if (bestMem != null && bestMem.sequence() > maxTableSequence) {
                return extractValue(bestMem);
            }
            pinnedTables = pinLiveTables();
        } finally {
            stateLock.unlock();
        }

        try {
            Optional<InternalRecord> resolved = resolveRecord(
                    activeSnap,
                    immSnap,
                    pinnedTables,
                    diskStorageReader,
                    byteKey,
                    Long.MAX_VALUE
            );
            return resolved.map(this::extractValue).orElse(null);
        } finally {
            unpinTables(pinnedTables);
        }
    }

    static Optional<InternalRecord> resolveRecord(
            MemTable active,
            MemTable immutable,
            List<TableHandle> pinnedTables,
            DiskStorageReader diskReader,
            ByteKey key,
            long maxSequence
    ) throws StorageException {
        InternalRecord best = bestMemTableRecord(active, immutable, key, maxSequence);
        Optional<InternalRecord> diskRec = diskReader.search(pinnedTables, key, maxSequence);
        if (diskRec.isPresent() && (best == null || diskRec.get().sequence() > best.sequence())) {
            best = diskRec.get();
        }
        return Optional.ofNullable(best);
    }

    private static InternalRecord bestMemTableRecord(
            MemTable active,
            MemTable immutable,
            ByteKey key,
            long maxSequence
    ) {
        InternalRecord best = null;
        if (active != null) {
            Optional<InternalRecord> activeRec = active.get(key, maxSequence);
            if (activeRec.isPresent()) {
                best = activeRec.get();
            }
        }
        if (immutable != null) {
            Optional<InternalRecord> immRec = immutable.get(key, maxSequence);
            if (immRec.isPresent() && (best == null || immRec.get().sequence() > best.sequence())) {
                best = immRec.get();
            }
        }
        return best;
    }

    @Override
    public void write(WriteBatch batch) throws StorageException {
        if (batch == null) {
            throw new IllegalArgumentException("batch cannot be null");
        }
        if (batch.isEmpty()) {
            throw new IllegalArgumentException("batch cannot be empty");
        }
        DefaultWriteBatch defaultBatch = (DefaultWriteBatch) batch;
        List<BatchOperation> ops = List.copyOf(defaultBatch.operations());

        memoryBudgetManager.checkBackpressure();
        enforceStorageLimits();

        stateLock.lock();
        try {
            ensureOpen();
            checkAndRotateMemTable();

            int count = ops.size();
            long startSeq = highSequence + 1;

            walLog.appendBatch(startSeq, ops);
            highSequence += count;

            long maxSnapSeq = maxOpenSnapshotSequenceLocked();
            for (int i = 0; i < count; i++) {
                BatchOperation op = ops.get(i);
                long seq = startSeq + i;
                ByteKey byteKey = ByteKey.copyOf(op.rawKey());
                InternalRecord record;
                if (op.kind() == RecordKind.PUT) {
                    record = new InternalRecord.Put(byteKey, op.rawValue(), seq);
                    putsCount.incrementAndGet();
                } else if (op.kind() == RecordKind.RANGE_DELETE) {
                    record = new InternalRecord.RangeDelete(byteKey, ByteKey.copyOf(op.rawValue()), seq);
                    deletesCount.incrementAndGet();
                } else {
                    record = new InternalRecord.Delete(byteKey, seq);
                    deletesCount.incrementAndGet();
                }
                long delta = activeMemTable.insert(byteKey, record, maxSnapSeq);
                memoryBudgetManager.update(delta);
            }

            checkAndRotateMemTable();
        } finally {
            stateLock.unlock();
        }
    }

    @Override
    public ClosableIterator<Entry> scan(byte[] fromKey, byte[] toKey) throws StorageException {
        if (fromKey != null) {
            RecordLimits.validateNonEmptyKey(fromKey, "fromKey");
            RecordLimits.validateKeyValueLength(fromKey.length, 0);
        }
        if (toKey != null) {
            RecordLimits.validateNonEmptyKey(toKey, "toKey");
            RecordLimits.validateKeyValueLength(toKey.length, 0);
        }
        scansCount.incrementAndGet();

        DefaultSnapshot snap;
        stateLock.lock();
        try {
            ensureOpen();
            if (activeScanCount >= options.maxOpenScans()) {
                throw new StorageException(ErrorCode.LIMIT_EXCEEDED,
                        "Maximum concurrent scans limit reached: " + options.maxOpenScans());
            }
            activeScanCount++;
            try {
                snap = openSnapshotLocked();
            } catch (Throwable t) {
                activeScanCount--;
                throw t;
            }
        } finally {
            stateLock.unlock();
        }

        ScanIterator scanIterator = null;
        try {
            ClosableIterator<Entry> inner = snap.scan(fromKey, toKey);
            scanIterator = new ScanIterator(inner, snap);
            openScans.add(scanIterator);
            if (closed) {
                scanIterator.markDatabaseClosed();
                scanIterator.close();
                throw new StorageException(ErrorCode.CLOSED, "Database is closed");
            }
            return scanIterator;
        } catch (StorageException | RuntimeException e) {
            if (scanIterator != null) {
                try {
                    scanIterator.close();
                } catch (Exception closeEx) {
                    e.addSuppressed(closeEx);
                }
            } else {
                snap.close();
                releaseScanSlot();
            }
            throw e;
        } catch (Exception e) {
            if (scanIterator != null) {
                try {
                    scanIterator.close();
                } catch (Exception closeEx) {
                    e.addSuppressed(closeEx);
                }
            } else {
                snap.close();
                releaseScanSlot();
            }
            throw new StorageException(ErrorCode.IO, "Failed to initialize scan iterator", e);
        }
    }

    @Override
    public Snapshot snapshot() throws StorageException {
        stateLock.lock();
        try {
            return openSnapshotLocked();
        } finally {
            stateLock.unlock();
        }
    }

    private DefaultSnapshot openSnapshotLocked() throws StorageException {
        ensureOpen();
        long memPinned = activeMemTable.byteSize()
                + (immutableMemTable != null ? immutableMemTable.byteSize() : 0L);
        long pinnedForSnap = memPinned + totalIndexBytesLocked();
        if (snapshotPinnedBytes + pinnedForSnap > options.maxSnapshotBytes()) {
            throw new StorageException(ErrorCode.LIMIT_EXCEEDED,
                    "Pinned snapshot memory (" + (snapshotPinnedBytes + pinnedForSnap)
                            + " bytes) exceeds maxSnapshotBytes (" + options.maxSnapshotBytes() + " bytes)");
        }
        long seq = highSequence;
        List<TableHandle> pinned = pinLiveTables();
        DefaultSnapshot snap = new DefaultSnapshot(
                this,
                seq,
                activeMemTable,
                immutableMemTable,
                pinned,
                diskStorageReader,
                pinnedForSnap
        );
        snapshotPinnedBytes += pinnedForSnap;
        openSnapshots.add(snap);
        return snap;
    }

    void onSnapshotClosed(DefaultSnapshot snapshot) {
        openSnapshots.remove(snapshot);
        stateLock.lock();
        try {
            snapshotPinnedBytes = Math.max(0L, snapshotPinnedBytes - snapshot.pinnedBytes());
            long[] sortedSeqs = sortedOpenSnapshotSequencesLocked();
            long freedActive = activeMemTable != null ? activeMemTable.pruneHistory(sortedSeqs) : 0L;
            if (freedActive > 0L) {
                memoryBudgetManager.release(freedActive);
            }
            if (immutableMemTable != null) {
                long freedImm = immutableMemTable.pruneHistory(sortedSeqs);
                if (freedImm > 0L) {
                    memoryBudgetManager.release(freedImm);
                }
            }
            cleanObsoleteTables();
        } finally {
            stateLock.unlock();
        }
    }

    private long maxOpenSnapshotSequenceLocked() {
        long max = Long.MIN_VALUE;
        for (DefaultSnapshot snap : openSnapshots) {
            if (!snap.isClosed() && snap.sequenceNumber() > max) {
                max = snap.sequenceNumber();
            }
        }
        return max;
    }

    private long[] sortedOpenSnapshotSequencesLocked() {
        if (openSnapshots.isEmpty()) {
            return new long[0];
        }
        long[] seqs = new long[openSnapshots.size()];
        int count = 0;
        for (DefaultSnapshot snap : openSnapshots) {
            if (!snap.isClosed()) {
                seqs[count++] = snap.sequenceNumber();
            }
        }
        if (count == 0) {
            return new long[0];
        }
        if (count < seqs.length) {
            seqs = Arrays.copyOf(seqs, count);
        }
        Arrays.sort(seqs);
        return seqs;
    }

    private void releaseScanSlot() {
        stateLock.lock();
        try {
            if (activeScanCount > 0) {
                activeScanCount--;
            }
        } finally {
            stateLock.unlock();
        }
    }

    @Override
    public void sync() throws StorageException {
        stateLock.lock();
        try {
            ensureOpen();
            walLog.syncActive();
        } finally {
            stateLock.unlock();
        }
    }

    @Override
    public void backup(Path backupDirectory) throws StorageException {
        Objects.requireNonNull(backupDirectory, "backupDirectory cannot be null");
        stateLock.lock();
        try {
            ensureOpen();
            walLog.syncActive();
            StorageBackupManager backupManager = new StorageBackupManager(storageIO);
            backupManager.createBackup(directory, backupDirectory);
        } finally {
            stateLock.unlock();
        }
    }

    @Override
    public void close() throws StorageException {
        stateLock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;

            backgroundWorker.shutdown();
            memoryBudgetManager.close();
        } finally {
            stateLock.unlock();
        }

        try {
            if (!backgroundWorker.awaitTermination(5, TimeUnit.SECONDS)) {
                backgroundWorker.shutdownNow();
            }
        } catch (InterruptedException e) {
            backgroundWorker.shutdownNow();
            Thread.currentThread().interrupt();
        }

        stateLock.lock();
        try {
            StorageException firstException = null;
            StorageException bgError = backgroundError.get();
            if (bgError != null) {
                firstException = new StorageException(
                        bgError.code(),
                        "Database closed with previous failure: " + bgError.getMessage(),
                        bgError
                );
            }

            for (ScanIterator it : List.copyOf(openScans)) {
                it.markDatabaseClosed();
            }
            for (DefaultSnapshot snap : List.copyOf(openSnapshots)) {
                snap.markDatabaseClosed();
            }

            for (DefaultSnapshot snap : List.copyOf(openSnapshots)) {
                snap.close();
            }
            openSnapshots.clear();

            for (ScanIterator it : List.copyOf(openScans)) {
                try {
                    it.close();
                } catch (Exception e) {
                    StorageException se = (e instanceof StorageException existing)
                            ? existing
                            : new StorageException(ErrorCode.IO, "Failed to close ScanIterator", e);
                    if (firstException == null) firstException = se;
                    else firstException.addSuppressed(se);
                }
            }
            openScans.clear();
            activeScanCount = 0;

            cleanObsoleteTables();

            try {
                walLog.close();
            } catch (StorageException e) {
                if (firstException == null) firstException = e;
                else if (firstException != e) firstException.addSuppressed(e);
            }

            for (TableHandle handle : liveTables) {
                try {
                    handle.close();
                } catch (Exception e) {
                    StorageException se = new StorageException(ErrorCode.IO, "Failed to close TableHandle", e);
                    if (firstException == null) firstException = se;
                    else firstException.addSuppressed(se);
                }
            }
            liveTables.clear();

            try {
                manifestStore.close();
            } catch (StorageException e) {
                if (firstException == null) firstException = e;
                else if (firstException != e) firstException.addSuppressed(e);
            }

            try {
                lockHandle.close();
            } catch (Exception e) {
                StorageException se = new StorageException(ErrorCode.IO, "Failed to release LOCK", e);
                if (firstException == null) firstException = se;
                else firstException.addSuppressed(se);
            }

            if (firstException != null) {
                throw firstException;
            }
        } finally {
            stateLock.unlock();
        }
    }

    private void checkAndRotateMemTable() throws StorageException {
        if (immutableMemTable != null) {
            flushImmutableMemTable();
        }
        if (!activeMemTable.isEmpty() && (activeMemTable.byteSize() >= options.memtableBytes()
                || walLog.activeBytesWritten() >= options.memtableBytes()
                || memoryBudgetManager.isUnderMemoryPressure())) {
            rotateMemTable();
            flushImmutableMemTable();
        }
    }

    void rotateMemTable() throws StorageException {
        stateLock.lock();
        try {
            ensureOpen();
            if (immutableMemTable != null) {
                flushImmutableMemTable();
            }

            long newWalId = nextFileId++;
            walLog.sealAndOpenNext(newWalId);

            ManifestSnapshot currentSnapshot = manifestStore.currentSnapshot();
            WalList updatedWals = currentSnapshot.walList().sealAndAdd(newWalId);

            try {
                commitManifest(updatedWals.entries(), currentSnapshot.tables(), "WAL rotation");
            } catch (Throwable t) {
                throw failMaintenance("wal rotation", true, t);
            }

            immutableMemTable = activeMemTable;
            activeMemTable = new DefaultMemTable();
            activeMemTable.attachWalId(newWalId);
        } catch (StorageException e) {
            throw e;
        } catch (Exception e) {
            throw new StorageException(ErrorCode.IO, "Failed to rotate memtable", e);
        } finally {
            stateLock.unlock();
        }
    }

    void flushImmutableMemTable() throws StorageException {
        stateLock.lock();
        try {
            ensureOpen();
            if (immutableMemTable == null) {
                return;
            }

            long sstFileId = nextFileId++;
            TableMeta tableMeta;
            TableHandle newTableHandle;
            try {
                try (RecordCursor cursor = immutableMemTable.scan(null, null)) {
                    tableMeta = sstableFlusher.build(sstFileId, cursor);
                }
                Path sstPath = directory.resolve(RecoveryManager.sstFileName(sstFileId));
                newTableHandle = DefaultTableHandle.open(storageIO, sstPath, tableMeta);
            } catch (Throwable t) {
                try {
                    sstableFlusher.deleteTableIfExists(sstFileId);
                } catch (IOException deleteEx) {
                    t.addSuppressed(deleteEx);
                }
                throw failMaintenance("flush", false, t);
            }

            ManifestSnapshot currentSnapshot = manifestStore.currentSnapshot();
            Set<Long> walIdsToFlush = immutableMemTable.attachedWalIds();
            WalList updatedWals = currentSnapshot.walList().withoutIds(walIdsToFlush);

            List<TableMeta> updatedTables = new ArrayList<>(currentSnapshot.tables());
            updatedTables.add(tableMeta);

            try {
                commitManifest(updatedWals.entries(), updatedTables, "flush commit");
            } catch (Throwable t) {
                try {
                    newTableHandle.close();
                } catch (Exception closeEx) {
                    t.addSuppressed(closeEx);
                }
                throw failMaintenance("flush", true, t);
            }

            liveTables.add(newTableHandle);
            if (tableMeta.maxSeq() > maxTableSequence) {
                maxTableSequence = tableMeta.maxSeq();
            }

            long flushedMem = immutableMemTable.byteSize();
            immutableMemTable = null;
            flushCount.incrementAndGet();
            memoryBudgetManager.release(flushedMem);
            capacityAvailable.signalAll();

            int walDeleteFailures = walLog.deleteRetired(walIdsToFlush);
            if (walDeleteFailures > 0) {
                backgroundCleanupFailures.addAndGet(walDeleteFailures);
            }

            if (liveTables.size() >= options.compactionTrigger()) {
                scheduleCompaction();
            }
        } finally {
            stateLock.unlock();
        }
    }

    void scheduleCompaction() {
        if (closed || isCompacting.get() || backgroundError.get() != null) {
            return;
        }
        backgroundWorker.submit(() -> {
            try {
                performCompaction(false);
            } catch (StorageException ignored) {
                // performCompaction routes failures through failMaintenance
            } catch (Throwable t) {
                failMaintenance("background compaction", true, t);
            }
        });
    }

    private record PlannedCompaction(CompactionPlan plan, List<TableHandle> pinnedInputs) {}

    private record BuiltCompaction(List<TableMeta> metas, List<TableHandle> handles) {}

    void performCompaction(boolean force) throws StorageException {
        if (!isCompacting.compareAndSet(false, true)) {
            return;
        }

        PlannedCompaction planned = null;
        BuiltCompaction built = null;
        boolean committedOrFailedInCommit = false;
        try {
            planned = planAndPinCompaction(force);
            if (planned == null) {
                return;
            }
            built = buildCompactionOutputs(planned);
            committedOrFailedInCommit = true;
            commitCompactionOutputs(planned, built);
        } finally {
            if (!committedOrFailedInCommit) {
                List<TableHandle> handles = built != null ? built.handles() : List.of();
                List<TableMeta> metas = built != null ? built.metas() : List.of();
                List<TableHandle> inputs = planned != null ? planned.pinnedInputs() : List.of();
                abortCompaction(handles, metas, inputs);
            }
            isCompacting.set(false);
        }

        stateLock.lock();
        try {
            if (!closed && backgroundError.get() == null && liveTables.size() >= options.compactionTrigger()) {
                scheduleCompaction();
            }
        } finally {
            stateLock.unlock();
        }
    }

    private PlannedCompaction planAndPinCompaction(boolean force) throws StorageException {
        stateLock.lock();
        try {
            if (force) {
                ensureOpen();
            } else if (closed || backgroundError.get() != null) {
                return null;
            }

            int minTables = force ? 1 : options.compactionTrigger();
            if (closed || liveTables.size() < minTables) {
                return null;
            }

            Optional<CompactionPlan> planOpt = force
                    ? compactionPlanner.planFullCompaction(liveTables)
                    : compactionPlanner.plan(liveTables);
            if (planOpt.isEmpty()) {
                return null;
            }

            CompactionPlan plan = planOpt.get();
            verifyBaseGenerationInvariantLocked(plan);

            List<TableHandle> pinnedInputs = new ArrayList<>(plan.selectedTables().size());
            for (TableHandle handle : plan.selectedTables()) {
                handle.pin();
                pinnedInputs.add(handle);
            }
            return new PlannedCompaction(plan, pinnedInputs);
        } finally {
            stateLock.unlock();
        }
    }

    private void verifyBaseGenerationInvariantLocked(CompactionPlan plan) throws StorageException {
        if (plan.retainTombstones()) {
            return;
        }
        Set<Long> selectedIds = new HashSet<>(plan.selectedTables().size() * 2);
        long maxSelectedMaxSeq = Long.MIN_VALUE;
        for (TableHandle selected : plan.selectedTables()) {
            selectedIds.add(selected.id());
            if (selected.maxSequence() > maxSelectedMaxSeq) {
                maxSelectedMaxSeq = selected.maxSequence();
            }
        }
        for (TableHandle live : liveTables) {
            if (!selectedIds.contains(live.id()) && live.minSequence() <= maxSelectedMaxSeq) {
                throw failMaintenance(
                        "compaction",
                        true,
                        new IllegalStateException(
                                "Compaction plan drops tombstones while unselected older table " + live.id()
                                        + " exists (minSeq=" + live.minSequence()
                                        + ", maxSelectedMaxSeq=" + maxSelectedMaxSeq + ")"
                        )
                );
            }
        }
    }

    private BuiltCompaction buildCompactionOutputs(PlannedCompaction planned) throws StorageException {
        CompactionPlan plan = planned.plan();
        List<TableMeta> compactedMetas;
        try {
            compactedMetas = compactor.buildSplit(
                    () -> {
                        stateLock.lock();
                        try {
                            return nextFileId++;
                        } finally {
                            stateLock.unlock();
                        }
                    },
                    planned.pinnedInputs(),
                    plan.retainTombstones(),
                    plan.targetFileSizeBytes()
            );
        } catch (Throwable t) {
            abortCompaction(List.of(), List.of(), planned.pinnedInputs());
            throw failMaintenance("compaction", false, t);
        }

        List<TableHandle> newTableHandles = new ArrayList<>(compactedMetas.size());
        for (TableMeta meta : compactedMetas) {
            Path newSstPath = directory.resolve(RecoveryManager.sstFileName(meta.tableId()));
            try {
                newTableHandles.add(DefaultTableHandle.open(storageIO, newSstPath, meta));
            } catch (Throwable t) {
                abortCompaction(newTableHandles, compactedMetas, planned.pinnedInputs());
                throw failMaintenance("compaction", false, t);
            }
        }
        return new BuiltCompaction(compactedMetas, newTableHandles);
    }

    private void commitCompactionOutputs(PlannedCompaction planned, BuiltCompaction built) throws StorageException {
        CompactionPlan plan = planned.plan();
        List<TableHandle> pinnedInputs = planned.pinnedInputs();
        List<TableMeta> compactedMetas = built.metas();
        List<TableHandle> newTableHandles = built.handles();

        Set<Long> compactedTableIds = new HashSet<>(pinnedInputs.size() * 2);
        for (TableHandle handle : pinnedInputs) {
            compactedTableIds.add(handle.id());
        }

        int outputLevel = 0;
        if (compactionPlanner instanceof LeveledCompactionPlanner lcp) {
            outputLevel = Math.min(plan.tierIndex() + 1, lcp.maxLevels() - 1);
        }
        List<TableMeta> persistedCompactedMetas = new ArrayList<>(compactedMetas.size());
        for (TableMeta meta : compactedMetas) {
            persistedCompactedMetas.add(new TableMeta(
                    meta.tableId(),
                    meta.minSeq(),
                    meta.maxSeq(),
                    meta.recordCount(),
                    meta.fileSize(),
                    outputLevel
            ));
        }

        stateLock.lock();
        try {
            if (closed) {
                abortCompaction(newTableHandles, compactedMetas, pinnedInputs);
                return;
            }

            ManifestSnapshot currentSnapshot = manifestStore.currentSnapshot();
            List<TableMeta> updatedTables = new ArrayList<>();
            for (TableMeta meta : currentSnapshot.tables()) {
                if (!compactedTableIds.contains(meta.tableId())) {
                    updatedTables.add(meta);
                }
            }
            updatedTables.addAll(persistedCompactedMetas);

            try {
                commitManifest(currentSnapshot.wals(), updatedTables, "compaction commit");
            } catch (Throwable t) {
                for (TableHandle opened : newTableHandles) {
                    try {
                        opened.close();
                    } catch (Exception closeEx) {
                        t.addSuppressed(closeEx);
                    }
                }
                unpinTables(pinnedInputs);
                throw failMaintenance("compaction", true, t);
            }

            liveTables.removeIf(t -> compactedTableIds.contains(t.id()));
            liveTables.addAll(newTableHandles);
            for (TableMeta meta : persistedCompactedMetas) {
                if (meta.maxSeq() > maxTableSequence) {
                    maxTableSequence = meta.maxSeq();
                }
            }
            compactionPlanner.recordCompaction(plan, newTableHandles);
            compactionCount.incrementAndGet();

            for (TableHandle handle : pinnedInputs) {
                Path sstPath = directory.resolve(RecoveryManager.sstFileName(handle.id()));
                obsoleteTables.add(new ObsoleteTable(handle.id(), sstPath, handle));
                try {
                    handle.close();
                } catch (Exception closeEx) {
                    backgroundCleanupFailures.incrementAndGet();
                } finally {
                    handle.unpin();
                }
            }

            cleanObsoleteTables();
            capacityAvailable.signalAll();
        } finally {
            stateLock.unlock();
        }
    }

    private void abortCompaction(
            List<TableHandle> openedOutputs,
            List<TableMeta> outputMetas,
            List<TableHandle> pinnedInputs
    ) {
        for (TableHandle opened : openedOutputs) {
            try {
                opened.close();
            } catch (Exception e) {
                backgroundCleanupFailures.incrementAndGet();
            }
        }
        for (TableMeta meta : outputMetas) {
            try {
                storageIO.deleteIfExists(directory.resolve(RecoveryManager.sstFileName(meta.tableId())));
            } catch (IOException e) {
                backgroundCleanupFailures.incrementAndGet();
            }
        }
        unpinTables(pinnedInputs);
    }

    private StorageException failMaintenance(String operation, boolean durableStateUnknown, Throwable cause) {
        if (durableStateUnknown) {
            StorageException poisoned = (cause instanceof StorageException se && se.code() == ErrorCode.POISONED)
                    ? se
                    : new StorageException(
                            ErrorCode.POISONED,
                            "Storage engine poisoned after " + operation + " failure in unknown durable state",
                            cause
                    );
            backgroundError.compareAndSet(null, poisoned);
            return poisoned;
        }
        if (cause instanceof StorageException se) {
            return se;
        }
        return new StorageException(ErrorCode.IO, "Failed during " + operation, cause);
    }

    private void commitManifest(List<WalMeta> wals, List<TableMeta> tables, String context) throws StorageException {
        ManifestSnapshot nextSnapshot = new ManifestSnapshot(
                ++currentEpoch,
                nextFileId,
                highSequence,
                wals,
                tables
        );
        manifestStore.commit(nextSnapshot);
        try {
            storageIO.syncDirectory(directory);
        } catch (IOException e) {
            throw new StorageException(ErrorCode.IO, "Failed to sync directory after " + context, e);
        }
        maybeCompactManifest(nextSnapshot);
    }

    private void maybeCompactManifest(ManifestSnapshot snapshot) throws StorageException {
        if (snapshot.epoch() > 0 && snapshot.epoch() % 50 == 0) {
            try {
                manifestStore.close();
                manifestCompactor.compact(snapshot);
                Path manifestPath = directory.resolve(RecoveryManager.MANIFEST_FILE_NAME);
                ChannelIO channel = storageIO.openReadWrite(manifestPath);
                manifestStore = DefaultManifestStore.open(channel, manifestPath, snapshot);
            } catch (IOException e) {
                throw new StorageException(ErrorCode.IO, "Failed to reopen manifest store after compaction", e);
            }
        }
    }

    void awaitBackgroundTasks() throws InterruptedException {
        try {
            backgroundWorker.submit(() -> {}).get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            if (e instanceof InterruptedException ie) {
                throw ie;
            }
            backgroundCleanupFailures.incrementAndGet();
        }
    }

    void triggerCompactionSync() throws StorageException {
        try {
            awaitBackgroundTasks();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        performCompaction(true);
    }

    private void cleanObsoleteTables() {
        obsoleteTables.removeIf(obs -> {
            if (obs.isClosed()) {
                try {
                    storageIO.deleteIfExists(obs.path());
                    return true;
                } catch (IOException e) {
                    backgroundCleanupFailures.incrementAndGet();
                    return false;
                }
            }
            return false;
        });
    }

    private List<TableHandle> pinLiveTables() {
        List<TableHandle> pinned = new ArrayList<>(liveTables.size());
        for (TableHandle handle : liveTables) {
            handle.pin();
            pinned.add(handle);
        }
        return pinned;
    }

    private static void unpinTables(List<TableHandle> tables) {
        for (TableHandle handle : tables) {
            handle.unpin();
        }
    }

    @Override
    public StorageMetrics metrics() throws StorageException {
        stateLock.lock();
        try {
            ensureOpen();
            long activeMem = activeMemTable != null ? activeMemTable.byteSize() : 0L;
            long immMem = immutableMemTable != null ? immutableMemTable.byteSize() : 0L;
            long totalMem = activeMem + immMem;

            long totalSstBytes = 0L;
            for (TableHandle handle : liveTables) {
                totalSstBytes += handle.fileSize();
            }

            long totalWalBytes = 0L;
            ManifestSnapshot snapshot = manifestStore.currentSnapshot();
            for (WalMeta wal : snapshot.walList()) {
                Path walPath = WalLog.walPath(directory, wal.walId());
                try {
                    if (Files.exists(walPath)) {
                        totalWalBytes += Files.size(walPath);
                    }
                } catch (IOException e) {
                    backgroundCleanupFailures.incrementAndGet();
                }
            }

            return new StorageMetrics(
                    putsCount.get(),
                    getsCount.get(),
                    deletesCount.get(),
                    scansCount.get(),
                    activeMem,
                    immMem,
                    totalMem,
                    memoryBudgetManager.maxBudgetBytes(),
                    liveTables.size(),
                    totalSstBytes,
                    totalWalBytes,
                    activeScanCount,
                    flushCount.get(),
                    compactionCount.get(),
                    memoryBudgetManager.backpressureWaitNanos(),
                    highSequence,
                    backgroundCleanupFailures.get()
            );
        } finally {
            stateLock.unlock();
        }
    }

    MemoryBudgetManager memoryBudgetManager() {
        return memoryBudgetManager;
    }

    MemTable activeMemTable() {
        return activeMemTable;
    }

    MemTable immutableMemTable() {
        return immutableMemTable;
    }

    long activeWalId() {
        return walLog.activeWalId();
    }

    List<TableHandle> liveTables() {
        return List.copyOf(liveTables);
    }

    ManifestStore manifestStore() {
        return manifestStore;
    }

    CompactionPlanner compactionPlanner() {
        return compactionPlanner;
    }

    Path directory() {
        return directory;
    }

    long maxTableSequence() {
        stateLock.lock();
        try {
            return maxTableSequence;
        } finally {
            stateLock.unlock();
        }
    }

    List<Path> obsoleteTablePaths() {
        List<Path> paths = new ArrayList<>();
        for (ObsoleteTable table : obsoleteTables) {
            paths.add(table.path());
        }
        return paths;
    }

    long totalIndexBytes() {
        stateLock.lock();
        try {
            return totalIndexBytesLocked();
        } finally {
            stateLock.unlock();
        }
    }

    private long totalIndexBytesLocked() {
        long total = 0L;
        for (TableHandle handle : liveTables) {
            if (handle instanceof DefaultTableHandle dth) {
                total += dth.footer().indexLength();
                if (dth.bloomFilter() != null) {
                    total += dth.bloomFilter().serializedSizeBytes();
                }
            }
        }
        return total;
    }

    private int countSmallUncompactedTablesLocked() {
        long threshold = (Compactor.DEFAULT_TARGET_FILE_SIZE * 3L) / 4L;
        int count = 0;
        for (TableHandle handle : liveTables) {
            if (handle.fileSize() < threshold) {
                count++;
            }
        }
        return count;
    }

    private void enforceStorageLimits() throws StorageException {
        boolean shouldAwait;
        boolean overIndex;
        boolean checkCompaction;

        stateLock.lock();
        try {
            if (closed) {
                return;
            }
            boolean rotatingNow = (!activeMemTable.isEmpty() && (activeMemTable.byteSize() >= options.memtableBytes()
                    || walLog.activeBytesWritten() >= options.memtableBytes()
                    || memoryBudgetManager.isUnderMemoryPressure()))
                    || immutableMemTable != null;
            overIndex = totalIndexBytesLocked() > options.maxIndexBytes();
            boolean overLiveTables = rotatingNow && liveTables.size() >= options.maxLiveTables();
            shouldAwait = (overLiveTables || overIndex) && isCompacting.get();
            checkCompaction = overIndex
                    || (overLiveTables && countSmallUncompactedTablesLocked() >= options.compactionTrigger());
        } finally {
            stateLock.unlock();
        }

        if (!shouldAwait && !checkCompaction) {
            return;
        }

        if (shouldAwait) {
            try {
                awaitBackgroundTasks();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new StorageException(ErrorCode.INTERRUPTED, "Interrupted while awaiting storage limit compaction", e);
            }
        }

        boolean runCompaction = false;
        boolean forceFull = false;
        stateLock.lock();
        try {
            if (closed) {
                return;
            }
            boolean stillOverIndex = totalIndexBytesLocked() > options.maxIndexBytes();
            boolean stillOverSmallTables = liveTables.size() >= options.maxLiveTables()
                    && countSmallUncompactedTablesLocked() >= options.compactionTrigger();
            if (stillOverIndex) {
                runCompaction = !liveTables.isEmpty();
                forceFull = true;
            } else if (stillOverSmallTables) {
                runCompaction = compactionPlanner.plan(liveTables).isPresent();
            }
        } finally {
            stateLock.unlock();
        }

        if (runCompaction) {
            performCompaction(forceFull);
        }

        stateLock.lock();
        try {
            if (!closed) {
                long currentIndexBytes = totalIndexBytesLocked();
                if (currentIndexBytes > options.maxIndexBytes()) {
                    throw new StorageException(ErrorCode.LIMIT_EXCEEDED,
                            "Total SSTable index bytes (" + currentIndexBytes
                                    + ") exceed maxIndexBytes (" + options.maxIndexBytes() + ")");
                }
            }
        } finally {
            stateLock.unlock();
        }
    }

    void ensureEngineOpen() throws StorageException {
        ensureOpen();
    }

    private void ensureOpen() throws StorageException {
        StorageException bg = backgroundError.get();
        if (bg != null) {
            throw new StorageException(ErrorCode.POISONED, bg.getMessage(), bg);
        }
        if (closed) {
            throw new StorageException(ErrorCode.CLOSED, "Database is closed");
        }
    }

    private byte[] extractValue(InternalRecord record) {
        if (record == null || record.isTombstone()) {
            return null;
        }
        return record.value();
    }

    private static void validateKeyValue(byte[] key, byte[] value, boolean isDelete) {
        RecordLimits.validateNonEmptyKey(key, "key");
        if (!isDelete && value == null) {
            throw new IllegalArgumentException("value cannot be null for put()");
        }
        int valLen = value != null ? value.length : 0;
        RecordLimits.validateKeyValueLength(key.length, valLen);
    }

    private final class ScanIterator implements ClosableIterator<Entry> {
        private final ClosableIterator<Entry> delegate;
        private final Snapshot snapshot;
        private boolean iterClosed;
        private volatile boolean databaseClosed;

        ScanIterator(ClosableIterator<Entry> delegate, Snapshot snapshot) {
            this.delegate = delegate;
            this.snapshot = snapshot;
        }

        synchronized void markDatabaseClosed() {
            if (!iterClosed) {
                databaseClosed = true;
            }
        }

        @Override
        public synchronized boolean hasNext() throws StorageException {
            if (databaseClosed) {
                throw new StorageException(ErrorCode.CLOSED, "Database is closed");
            }
            if (iterClosed) {
                return false;
            }
            return delegate.hasNext();
        }

        @Override
        public synchronized Entry next() throws StorageException {
            if (databaseClosed) {
                throw new StorageException(ErrorCode.CLOSED, "Database is closed");
            }
            if (iterClosed) {
                throw new NoSuchElementException("Iterator is closed");
            }
            return delegate.next();
        }

        @Override
        public synchronized void close() throws StorageException {
            if (!iterClosed) {
                iterClosed = true;
                openScans.remove(this);
                try {
                    delegate.close();
                } finally {
                    snapshot.close();
                    releaseScanSlot();
                }
            }
        }
    }
}

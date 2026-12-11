package io.jlsm.engine;

import io.jlsm.api.ClosableIterator;
import io.jlsm.api.Entry;
import io.jlsm.api.ErrorCode;
import io.jlsm.api.Snapshot;
import io.jlsm.api.StorageException;
import io.jlsm.internal.model.ByteKey;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RangeTombstone;
import io.jlsm.internal.model.RecordCursor;
import io.jlsm.internal.model.RecordLimits;
import io.jlsm.mem.MemTable;
import io.jlsm.merge.DefaultMergedIterator;
import io.jlsm.sst.DiskStorageReader;
import io.jlsm.sst.TableHandle;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Standard implementation of {@link Snapshot} providing point-in-time consistent reads
 * isolated at a fixed sequence number.
 */
public final class DefaultSnapshot implements Snapshot {

    private final DefaultStorageEngine engine;
    private final long sequenceNumber;
    private final MemTable activeMemTable;
    private final MemTable immutableMemTable;
    private final List<TableHandle> pinnedTables;
    private final DiskStorageReader diskStorageReader;
    private final long pinnedBytes;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final Set<ManagedIterator> openIterators = ConcurrentHashMap.newKeySet();
    private volatile boolean databaseClosed;

    DefaultSnapshot(
            DefaultStorageEngine engine,
            long sequenceNumber,
            MemTable activeMemTable,
            MemTable immutableMemTable,
            List<TableHandle> pinnedTables,
            DiskStorageReader diskStorageReader
    ) {
        this(engine, sequenceNumber, activeMemTable, immutableMemTable, pinnedTables, diskStorageReader, 0L);
    }

    DefaultSnapshot(
            DefaultStorageEngine engine,
            long sequenceNumber,
            MemTable activeMemTable,
            MemTable immutableMemTable,
            List<TableHandle> pinnedTables,
            DiskStorageReader diskStorageReader,
            long pinnedBytes
    ) {
        this.engine = Objects.requireNonNull(engine, "engine cannot be null");
        this.sequenceNumber = sequenceNumber;
        this.activeMemTable = Objects.requireNonNull(activeMemTable, "activeMemTable cannot be null");
        this.immutableMemTable = immutableMemTable;
        this.pinnedTables = Objects.requireNonNull(pinnedTables, "pinnedTables cannot be null");
        this.diskStorageReader = Objects.requireNonNull(diskStorageReader, "diskStorageReader cannot be null");
        this.pinnedBytes = Math.max(0L, pinnedBytes);
    }

    @Override
    public byte[] get(byte[] key) throws StorageException {
        RecordLimits.validateNonEmptyKey(key, "key");
        RecordLimits.validateKeyValueLength(key.length, 0);
        ensureOpen();
        engine.ensureEngineOpen();

        ByteKey byteKey = ByteKey.copyOf(key);
        Optional<InternalRecord> resolved = DefaultStorageEngine.resolveRecord(
                activeMemTable,
                immutableMemTable,
                pinnedTables,
                diskStorageReader,
                byteKey,
                sequenceNumber
        );
        return resolved.map(this::extractValue).orElse(null);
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
        ensureOpen();
        engine.ensureEngineOpen();

        ByteKey from = fromKey != null ? ByteKey.copyOf(fromKey) : null;
        ByteKey to = toKey != null ? ByteKey.copyOf(toKey) : null;

        if (from != null && to != null && from.compareTo(to) >= 0) {
            SnapshotEmptyIterator emptyIt = new SnapshotEmptyIterator(openIterators);
            openIterators.add(emptyIt);
            if (databaseClosed) {
                emptyIt.markDatabaseClosed();
                throw new StorageException(ErrorCode.CLOSED, "Database is closed");
            }
            return emptyIt;
        }

        List<RecordCursor> cursors = new ArrayList<>();
        cursors.add(activeMemTable.scan(from, to, sequenceNumber));
        if (immutableMemTable != null) {
            cursors.add(immutableMemTable.scan(from, to, sequenceNumber));
        }

        List<RangeTombstone> rangeTombstones = new ArrayList<>();
        for (InternalRecord.RangeDelete rd : activeMemTable.rangeTombstones()) {
            if (rd.sequence() <= sequenceNumber) {
                rangeTombstones.add(rd.toRangeTombstone());
            }
        }
        if (immutableMemTable != null) {
            for (InternalRecord.RangeDelete rd : immutableMemTable.rangeTombstones()) {
                if (rd.sequence() <= sequenceNumber) {
                    rangeTombstones.add(rd.toRangeTombstone());
                }
            }
        }
        for (TableHandle handle : pinnedTables) {
            if (handle.minSequence() <= sequenceNumber) {
                for (RangeTombstone rt : handle.rangeTombstones()) {
                    if (rt.sequenceNumber() <= sequenceNumber) {
                        rangeTombstones.add(rt);
                    }
                }
            }
        }

        RecordCursor diskCursor = diskStorageReader.scanDisk(pinnedTables, from, to, sequenceNumber);
        cursors.add(diskCursor);

        DefaultMergedIterator merged = new DefaultMergedIterator(cursors, false, rangeTombstones);
        SnapshotScanIterator scanIterator = new SnapshotScanIterator(merged, openIterators);
        openIterators.add(scanIterator);
        if (databaseClosed) {
            scanIterator.markDatabaseClosed();
            throw new StorageException(ErrorCode.CLOSED, "Database is closed");
        }
        return scanIterator;
    }

    @Override
    public long sequenceNumber() {
        return sequenceNumber;
    }

    long pinnedBytes() {
        return pinnedBytes;
    }

    void markDatabaseClosed() {
        databaseClosed = true;
        for (ManagedIterator it : List.copyOf(openIterators)) {
            it.markDatabaseClosed();
        }
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            RuntimeException firstFailure = null;
            try {
                for (ManagedIterator it : List.copyOf(openIterators)) {
                    try {
                        it.close();
                    } catch (RuntimeException e) {
                        if (firstFailure == null) {
                            firstFailure = e;
                        } else {
                            firstFailure.addSuppressed(e);
                        }
                    } catch (StorageException e) {
                        IllegalStateException wrapped = new IllegalStateException(
                                "Failed closing snapshot iterator", e);
                        if (firstFailure == null) {
                            firstFailure = wrapped;
                        } else {
                            firstFailure.addSuppressed(e);
                        }
                    }
                }
            } finally {
                for (TableHandle handle : pinnedTables) {
                    try {
                        handle.unpin();
                    } catch (RuntimeException e) {
                        if (firstFailure == null) {
                            firstFailure = e;
                        } else {
                            firstFailure.addSuppressed(e);
                        }
                    }
                }
                engine.onSnapshotClosed(this);
            }
            if (firstFailure != null) {
                throw firstFailure;
            }
        }
    }

    public boolean isClosed() {
        return closed.get();
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException("Snapshot is closed");
        }
    }

    private byte[] extractValue(InternalRecord record) {
        if (record.isTombstone()) {
            return null;
        }
        byte[] val = record.value();
        return val != null ? Arrays.copyOf(val, val.length) : new byte[0];
    }

    private sealed interface ManagedIterator extends ClosableIterator<Entry>
            permits SnapshotScanIterator, SnapshotEmptyIterator {
        void markDatabaseClosed();
    }

    private static final class SnapshotScanIterator implements ManagedIterator {
        private final DefaultMergedIterator merged;
        private final Set<ManagedIterator> openIterators;
        private Entry nextEntry;
        private boolean iterClosed;
        private volatile boolean databaseClosed;

        private SnapshotScanIterator(DefaultMergedIterator merged, Set<ManagedIterator> openIterators) {
            this.merged = merged;
            this.openIterators = openIterators;
        }

        @Override
        public synchronized void markDatabaseClosed() {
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
            if (nextEntry != null) {
                return true;
            }
            while (merged.advance()) {
                InternalRecord rec = merged.current();
                if (!rec.isTombstone()) {
                    nextEntry = new Entry(rec.key().bytes(), rec.value(), false);
                    return true;
                }
            }
            return false;
        }

        @Override
        public synchronized Entry next() throws StorageException {
            if (databaseClosed) {
                throw new StorageException(ErrorCode.CLOSED, "Database is closed");
            }
            if (!hasNext()) {
                throw new NoSuchElementException("No more entries in scan");
            }
            Entry entry = nextEntry;
            nextEntry = null;
            return entry;
        }

        @Override
        public synchronized void close() throws StorageException {
            if (!iterClosed) {
                iterClosed = true;
                openIterators.remove(this);
                merged.close();
            }
        }
    }

    private static final class SnapshotEmptyIterator implements ManagedIterator {
        private final Set<ManagedIterator> openIterators;
        private boolean iterClosed;
        private volatile boolean databaseClosed;

        private SnapshotEmptyIterator(Set<ManagedIterator> openIterators) {
            this.openIterators = openIterators;
        }

        @Override
        public synchronized void markDatabaseClosed() {
            if (!iterClosed) {
                databaseClosed = true;
            }
        }

        @Override
        public synchronized boolean hasNext() throws StorageException {
            if (databaseClosed) {
                throw new StorageException(ErrorCode.CLOSED, "Database is closed");
            }
            return false;
        }

        @Override
        public synchronized Entry next() throws StorageException {
            if (databaseClosed) {
                throw new StorageException(ErrorCode.CLOSED, "Database is closed");
            }
            throw new NoSuchElementException("Iterator is empty");
        }

        @Override
        public synchronized void close() {
            if (!iterClosed) {
                iterClosed = true;
                openIterators.remove(this);
            }
        }
    }
}

package io.jlsm.api;

import java.nio.file.Path;

/**
 * Embedded key-value storage engine interface backed by a Log-Structured Merge-tree.
 *
 * <p><strong>API Contracts:</strong>
 * <ul>
 *   <li><strong>Keys:</strong> All keys and range-delete bounds must be non-null and non-empty
 *       ({@code key.length > 0}); passing {@code null} or {@code new byte[0]} throws
 *       {@link IllegalArgumentException}. (Null scan bounds mean unbounded start/end, while
 *       non-null scan bounds must be non-empty.)</li>
 *   <li><strong>Size limit:</strong> Combined {@code key.length + value.length} (for {@code put}) and
 *       {@code fromKey.length + toKey.length} (for {@code deleteRange}) must not exceed 4063 bytes.</li>
 *   <li><strong>Resource management:</strong> Both {@link Snapshot} and {@link ClosableIterator}
 *       returned by {@link #scan(byte[], byte[])} and {@link Snapshot#scan(byte[], byte[])} pin
 *       engine resources and must be closed (e.g. via try-with-resources). Exceeding
 *       {@link DatabaseOptions#maxOpenScans()} or {@link DatabaseOptions#maxSnapshotBytes()} throws
 *       {@link StorageException} with {@link ErrorCode#LIMIT_EXCEEDED}.</li>
 *   <li><strong>Behavior after {@link #close()}:</strong> Database methods throw
 *       {@link StorageException} with {@link ErrorCode#CLOSED}. Any still-open scan iterators also
 *       fail with {@link StorageException} ({@link ErrorCode#CLOSED}) on subsequent {@code hasNext()}
 *       or {@code next()} calls.</li>
 *   <li><strong>Poisoned state:</strong> If a background maintenance operation fails after a
 *       {@code MANIFEST} commit has started, the engine transitions to a poisoned state and subsequent
 *       operations throw {@link StorageException} with {@link ErrorCode#POISONED}.</li>
 * </ul>
 */
public interface KVDatabase extends AutoCloseable {
    static KVDatabase open(Path directory, DatabaseOptions options) throws StorageException {
        return io.jlsm.engine.DatabaseFactory.open(directory, options);
    }

    void put(byte[] key, byte[] value) throws StorageException;
    byte[] get(byte[] key) throws StorageException;
    void delete(byte[] key) throws StorageException;

    /**
     * Deletes all keys in the half-open range {@code [fromKey, toKey)}.
     */
    void deleteRange(byte[] fromKey, byte[] toKey) throws StorageException;

    /**
     * Atomically applies all operations in the given batch.
     */
    void write(WriteBatch batch) throws StorageException;

    /**
     * Opens a point-in-time range scan over {@code [fromKey, toKey)} seeing the state at scan open time.
     * Callers must close the returned iterator.
     */
    ClosableIterator<Entry> scan(byte[] fromKey, byte[] toKey) throws StorageException;

    /**
     * Opens a consistent point-in-time MVCC snapshot. Callers must close the returned snapshot.
     */
    Snapshot snapshot() throws StorageException;

    void sync() throws StorageException;

    /**
     * Creates an online hot backup of the database to the specified target directory.
     */
    default void backup(Path backupDirectory) throws StorageException {
        throw new UnsupportedOperationException("Backup not supported");
    }

    default StorageMetrics metrics() throws StorageException {
        return null;
    }

    @Override
    void close() throws StorageException;
}

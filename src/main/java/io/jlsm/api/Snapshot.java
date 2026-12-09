package io.jlsm.api;

/**
 * A consistent point-in-time MVCC view of the database.
 *
 * <p>Callers must close the snapshot (e.g. via try-with-resources) to release pinned SSTable
 * handles and snapshot memory budget. Keys must be non-null and non-empty ({@code IllegalArgumentException}).
 * Iterators opened from a closed snapshot or after {@link KVDatabase#close()} fail with
 * {@link StorageException} ({@link ErrorCode#CLOSED}).
 */
public interface Snapshot extends AutoCloseable {

    byte[] get(byte[] key) throws StorageException;

    ClosableIterator<Entry> scan(byte[] fromKey, byte[] toKey) throws StorageException;

    long sequenceNumber();

    @Override
    void close();
}

package io.jlsm.sst;

import io.jlsm.api.StorageException;
import io.jlsm.internal.model.ByteKey;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RangeTombstone;
import io.jlsm.internal.model.RecordCursor;

import java.util.List;
import java.util.Optional;

public interface TableHandle extends AutoCloseable {
    long id();
    long minSequence();
    long maxSequence();
    long recordCount();
    long fileSize();
    long indexBytes();

    void pin();
    void unpin();
    boolean isClosed();

    Optional<InternalRecord> get(ByteKey key) throws StorageException;
    RecordCursor scan(ByteKey fromKey, ByteKey toKey) throws StorageException;

    /**
     * Fast-path membership hint (typically backed by a Bloom filter). Implementations without
     * a Bloom filter may fall back to {@code true}.
     */
    default boolean mightContain(ByteKey key) {
        return true;
    }

    default Optional<ByteKey> firstKey() {
        return Optional.empty();
    }

    default Optional<ByteKey> lastKey() throws StorageException {
        return Optional.empty();
    }

    List<RangeTombstone> rangeTombstones() throws StorageException;

    @Override
    void close();
}

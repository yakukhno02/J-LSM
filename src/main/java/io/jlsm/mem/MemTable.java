package io.jlsm.mem;

import io.jlsm.internal.model.ByteKey;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RecordCursor;
import java.util.List;
import java.util.Optional;
import java.util.Set;

public interface MemTable {
    long insert(ByteKey key, InternalRecord record);

    /**
     * Inserts a record while retaining overwritten versions whose sequence is at or below
     * {@code maxOpenSnapshotSequence} for active point-in-time snapshots.
     * Pass {@link Long#MIN_VALUE} when no snapshots are open, or {@link Long#MAX_VALUE}
     * to retain all overwritten history.
     */
    default long insert(ByteKey key, InternalRecord record, long maxOpenSnapshotSequence) {
        return insert(key, record);
    }

    /**
     * Prunes historical versions not needed by any currently open snapshot sequence
     * (sorted ascending) and returns the number of reclaimed bytes.
     */
    default long pruneHistory(long[] sortedOpenSnapshotSeqs) {
        return 0L;
    }

    /**
     * Recomputes tracked byte size from the underlying structures for invariant verification.
     */
    default long recomputeByteSize() {
        return byteSize();
    }

    Optional<InternalRecord> get(ByteKey key);

    Optional<InternalRecord> get(ByteKey key, long maxSequence);

    RecordCursor scan(ByteKey fromKey, ByteKey toKey);

    RecordCursor scan(ByteKey fromKey, ByteKey toKey, long maxSequence);

    default long deleteRange(ByteKey fromKey, ByteKey toKey, long sequence) {
        return insert(fromKey, InternalRecord.rangeDelete(fromKey, toKey, sequence));
    }

    List<InternalRecord.RangeDelete> rangeTombstones();

    long byteSize();
    boolean isEmpty();
    void clear();
    void attachWalId(long walId);
    Set<Long> attachedWalIds();
}

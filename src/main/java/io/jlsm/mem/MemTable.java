package io.jlsm.mem;

import io.jlsm.internal.model.ByteKey;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RecordCursor;
import java.util.List;
import java.util.Optional;
import java.util.Set;

public interface MemTable {
    long insert(ByteKey key, InternalRecord record);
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

package io.jlsm.engine;

import io.jlsm.api.WriteBatch;
import io.jlsm.internal.model.BatchOperation;
import io.jlsm.internal.model.RecordLimits;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public final class DefaultWriteBatch implements WriteBatch {

    private final List<BatchOperation> operations = new ArrayList<>();
    private long totalBytes = 0L;
    private boolean closed = false;

    public DefaultWriteBatch() {}

    @Override
    public WriteBatch put(byte[] key, byte[] value) {
        ensureOpen();
        RecordLimits.validateNonEmptyKey(key, "key");
        if (value == null) {
            throw new IllegalArgumentException("value cannot be null for put()");
        }
        RecordLimits.validateKeyValueLength(key.length, value.length);
        BatchOperation op = BatchOperation.put(key, value);
        operations.add(op);
        totalBytes += op.byteSize();
        return this;
    }

    @Override
    public WriteBatch delete(byte[] key) {
        ensureOpen();
        RecordLimits.validateNonEmptyKey(key, "key");
        RecordLimits.validateKeyValueLength(key.length, 0);
        BatchOperation op = BatchOperation.delete(key);
        operations.add(op);
        totalBytes += op.byteSize();
        return this;
    }

    @Override
    public WriteBatch deleteRange(byte[] fromKey, byte[] toKey) {
        ensureOpen();
        RecordLimits.validateNonEmptyKey(fromKey, "fromKey");
        RecordLimits.validateNonEmptyKey(toKey, "toKey");
        RecordLimits.validateRangeBoundsLength(fromKey.length, toKey.length);
        BatchOperation op = BatchOperation.deleteRange(fromKey, toKey);
        operations.add(op);
        totalBytes += op.byteSize();
        return this;
    }

    @Override
    public int operationCount() {
        ensureOpen();
        return operations.size();
    }

    @Override
    public long byteSize() {
        ensureOpen();
        return totalBytes;
    }

    @Override
    public boolean isEmpty() {
        ensureOpen();
        return operations.isEmpty();
    }

    @Override
    public void clear() {
        ensureOpen();
        operations.clear();
        totalBytes = 0L;
    }

    public List<BatchOperation> operations() {
        ensureOpen();
        return Collections.unmodifiableList(operations);
    }

    @Override
    public void close() {
        if (!closed) {
            operations.clear();
            totalBytes = 0L;
            closed = true;
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("WriteBatch is closed");
        }
    }
}

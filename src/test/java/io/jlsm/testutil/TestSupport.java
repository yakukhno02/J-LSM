package io.jlsm.testutil;

import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.DurabilityMode;
import io.jlsm.internal.model.ByteKey;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RangeTombstone;
import io.jlsm.internal.model.RecordCursor;
import io.jlsm.sst.TableHandle;

import java.nio.charset.StandardCharsets;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;

/**
 * Shared test helpers for cursors, table stubs, and common options.
 */
public final class TestSupport {

    private TestSupport() {}

    public static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    public static ByteKey byteKey(String s) {
        return ByteKey.copyOf(utf8(s));
    }

    public static RecordCursor listCursor(List<InternalRecord> records) {
        return new ListRecordCursor(records);
    }

    public static DatabaseOptions bufferedOptions(long memtableBytes, int compactionTrigger) {
        return DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withMemtableBytes(memtableBytes)
                .withCompactionTrigger(compactionTrigger)
                .withMaxLiveTables(Math.max(16, compactionTrigger * 2));
    }

    public static TableHandle stubTable(
            long id,
            long minSeq,
            long maxSeq,
            long recordCount,
            long fileSize
    ) {
        return stubTable(id, minSeq, maxSeq, recordCount, fileSize, null, null);
    }

    public static TableHandle stubTable(
            long id,
            long minSeq,
            long maxSeq,
            long recordCount,
            long fileSize,
            String firstKey,
            String lastKey
    ) {
        return new TableHandle() {
            @Override public long id() { return id; }
            @Override public long minSequence() { return minSeq; }
            @Override public long maxSequence() { return maxSeq; }
            @Override public long recordCount() { return recordCount; }
            @Override public long fileSize() { return fileSize; }
            @Override public long indexBytes() { return 0L; }
            @Override public void pin() {}
            @Override public void unpin() {}
            @Override public boolean isClosed() { return false; }
            @Override public Optional<InternalRecord> get(ByteKey key) { return Optional.empty(); }
            @Override public RecordCursor scan(ByteKey fromKey, ByteKey toKey) { return listCursor(List.of()); }
            @Override public List<RangeTombstone> rangeTombstones() { return List.of(); }
            @Override public Optional<ByteKey> firstKey() {
                return firstKey == null ? Optional.empty() : Optional.of(byteKey(firstKey));
            }
            @Override public Optional<ByteKey> lastKey() {
                return lastKey == null ? Optional.empty() : Optional.of(byteKey(lastKey));
            }
            @Override public void close() {}
        };
    }

    private static final class ListRecordCursor implements RecordCursor {
        private final Iterator<InternalRecord> it;
        private InternalRecord current;

        private ListRecordCursor(List<InternalRecord> records) {
            this.it = records.iterator();
        }

        @Override
        public boolean advance() {
            if (it.hasNext()) {
                current = it.next();
                return true;
            }
            current = null;
            return false;
        }

        @Override
        public InternalRecord current() {
            if (current == null) {
                throw new IllegalStateException("Cursor has no current record");
            }
            return current;
        }

        @Override
        public void close() {}
    }
}

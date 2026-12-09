package io.jlsm.merge;

import io.jlsm.api.ErrorCode;
import io.jlsm.api.StorageException;
import io.jlsm.internal.model.ByteKey;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RangeTombstone;
import io.jlsm.internal.model.RecordCursor;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.Queue;

/**
 * Standard K-way merge iterator implementing {@link MergedIterator}.
 * <p>
 * Merges multiple sorted {@link RecordCursor} streams using a priority heap:
 * 1. Primary order: ascending by unsigned key byte order.
 * 2. Secondary order: descending by sequence number (latest version wins).
 * 3. Deduplication: multiple versions of the same key are collapsed to the highest sequence.
 * 4. Tombstone handling: point and range tombstones can be filtered out (for scans) or retained (for compaction).
 *    Active range tombstones are maintained via a sweep-line window sorted by {@code fromKey} and evicted once
 *    the key cursor reaches {@code toKey}.
 */
public final class DefaultMergedIterator implements MergedIterator {

    private final List<RecordCursor> inputs;
    private final PriorityQueue<CursorHead> heap;
    private final boolean retainTombstones;
    private final List<RangeTombstone> sortedInitialTombstones;
    private int nextInitialTombstoneIndex;
    private final PriorityQueue<RangeTombstone> activeTombstones;
    private final Queue<InternalRecord> deferredRecords;
    private InternalRecord currentRecord;
    private boolean closed;

    public DefaultMergedIterator(List<RecordCursor> inputs, boolean retainTombstones) throws StorageException {
        this(inputs, retainTombstones, List.of());
    }

    public DefaultMergedIterator(List<RecordCursor> inputs, boolean retainTombstones, List<RangeTombstone> rangeTombstones) throws StorageException {
        Objects.requireNonNull(inputs, "inputs cannot be null");
        Objects.requireNonNull(rangeTombstones, "rangeTombstones cannot be null");
        this.inputs = new ArrayList<>(inputs);
        this.heap = new PriorityQueue<>();
        this.retainTombstones = retainTombstones;
        this.sortedInitialTombstones = new ArrayList<>(rangeTombstones);
        this.sortedInitialTombstones.sort(Comparator.comparing(RangeTombstone::fromKey));
        this.activeTombstones = new PriorityQueue<>(Comparator.comparing(RangeTombstone::toKey));
        this.deferredRecords = new ArrayDeque<>();

        for (int i = 0; i < this.inputs.size(); i++) {
            RecordCursor cursor = this.inputs.get(i);
            if (cursor != null && cursor.advance()) {
                heap.add(new CursorHead(cursor, i));
            }
        }
    }

    @Override
    public boolean advance() throws StorageException {
        ensureOpen();

        if (!deferredRecords.isEmpty()) {
            this.currentRecord = deferredRecords.poll();
            return true;
        }

        while (!heap.isEmpty()) {
            CursorHead winnerHead = heap.poll();
            if (winnerHead == null) {
                break;
            }
            InternalRecord winner = winnerHead.current();
            ByteKey currentKey = winner.key();

            advanceTombstoneWindow(currentKey);

            // Advance the winning cursor
            advanceCursorAndReinsert(winnerHead);

            // Deduplicate all cursors at winner.key(), but preserve any RangeDelete records since
            // they cover [fromKey, toKey) beyond the single point key.
            List<InternalRecord.RangeDelete> duplicateRangeDeletes = null;
            while (!heap.isEmpty() && heap.peek().current().key().equals(currentKey)) {
                CursorHead duplicateHead = heap.poll();
                if (duplicateHead != null) {
                    InternalRecord duplicate = duplicateHead.current();
                    if (duplicate instanceof InternalRecord.RangeDelete rd) {
                        activeTombstones.add(rd.toRangeTombstone());
                        if (retainTombstones) {
                            if (duplicateRangeDeletes == null) {
                                duplicateRangeDeletes = new ArrayList<>();
                            }
                            duplicateRangeDeletes.add(rd);
                        }
                    }
                    advanceCursorAndReinsert(duplicateHead);
                }
            }

            // Dynamically register range tombstone if winner is a RangeDelete
            if (winner instanceof InternalRecord.RangeDelete rd) {
                activeTombstones.add(rd.toRangeTombstone());
            }

            if (duplicateRangeDeletes != null) {
                for (InternalRecord.RangeDelete rd : duplicateRangeDeletes) {
                    if (!isRangeDeleteSubsumed(rd, activeTombstones)) {
                        deferredRecords.add(rd);
                    }
                }
            }

            boolean shadowedByRangeTombstone = (winner instanceof InternalRecord.RangeDelete rd)
                    ? isRangeDeleteSubsumed(rd, activeTombstones)
                    : isPointRecordShadowed(winner, activeTombstones);

            if (shadowedByRangeTombstone || (winner.isTombstone() && !retainTombstones)) {
                if (!deferredRecords.isEmpty()) {
                    this.currentRecord = deferredRecords.poll();
                    return true;
                }
                continue;
            }

            this.currentRecord = winner;
            return true;
        }

        this.currentRecord = null;
        return false;
    }

    private void advanceTombstoneWindow(ByteKey currentKey) {
        while (nextInitialTombstoneIndex < sortedInitialTombstones.size()
                && sortedInitialTombstones.get(nextInitialTombstoneIndex).fromKey().compareTo(currentKey) <= 0) {
            RangeTombstone rt = sortedInitialTombstones.get(nextInitialTombstoneIndex++);
            if (rt.toKey().compareTo(currentKey) > 0) {
                activeTombstones.add(rt);
            }
        }
        while (!activeTombstones.isEmpty() && activeTombstones.peek().toKey().compareTo(currentKey) <= 0) {
            activeTombstones.poll();
        }
    }

    private static boolean isPointRecordShadowed(InternalRecord record, Collection<RangeTombstone> tombstones) {
        for (RangeTombstone rt : tombstones) {
            if (rt.covers(record.key(), record.sequence())) {
                return true;
            }
        }
        return false;
    }

    private static boolean isRangeDeleteSubsumed(InternalRecord.RangeDelete rd, Collection<RangeTombstone> tombstones) {
        for (RangeTombstone rt : tombstones) {
            if (rt.sequenceNumber() > rd.sequence()
                    && rt.fromKey().compareTo(rd.fromKey()) <= 0
                    && rt.toKey().compareTo(rd.toKey()) >= 0) {
                return true;
            }
        }
        return false;
    }

    @Override
    public InternalRecord current() {
        if (closed) {
            throw new IllegalStateException("MergedIterator is closed");
        }
        if (currentRecord == null) {
            throw new IllegalStateException("Cursor current() called before advance() or after EOF");
        }
        return currentRecord;
    }

    @Override
    public void close() throws StorageException {
        if (closed) {
            return;
        }
        closed = true;
        currentRecord = null;
        heap.clear();
        deferredRecords.clear();

        StorageException firstException = null;
        for (RecordCursor cursor : inputs) {
            if (cursor != null) {
                try {
                    cursor.close();
                } catch (StorageException e) {
                    if (firstException == null) {
                        firstException = e;
                    } else {
                        firstException.addSuppressed(e);
                    }
                } catch (Exception e) {
                    StorageException wrapped = new StorageException(ErrorCode.IO, "Error closing input cursor", e);
                    if (firstException == null) {
                        firstException = wrapped;
                    } else {
                        firstException.addSuppressed(wrapped);
                    }
                }
            }
        }
        if (firstException != null) {
            throw firstException;
        }
    }

    private void advanceCursorAndReinsert(CursorHead head) throws StorageException {
        if (head.advance()) {
            heap.add(head);
        }
    }

    private void ensureOpen() throws StorageException {
        if (closed) {
            throw new StorageException(ErrorCode.CLOSED, "MergedIterator is closed");
        }
    }

    private record CursorHead(RecordCursor cursor, int index) implements Comparable<CursorHead> {
        boolean advance() throws StorageException {
            return cursor.advance();
        }

        InternalRecord current() {
            return cursor.current();
        }

        @Override
        public int compareTo(CursorHead other) {
            InternalRecord r1 = this.current();
            InternalRecord r2 = other.current();

            // 1. Ascending by key
            int cmp = r1.key().compareTo(r2.key());
            if (cmp != 0) {
                return cmp;
            }

            // 2. Descending by sequence (highest sequence wins)
            int seqCmp = Long.compare(r2.sequence(), r1.sequence());
            if (seqCmp != 0) {
                return seqCmp;
            }

            // 3. Deterministic tie-breaker
            return Integer.compare(this.index, other.index);
        }
    }
}

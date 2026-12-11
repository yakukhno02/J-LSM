package io.jlsm.mem;

import io.jlsm.internal.model.ByteKey;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RangeTombstone;
import io.jlsm.internal.model.RecordCursor;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Concurrent, sorted in-memory representation of entries backed by a {@link ConcurrentSkipListMap}.
 * Keys are ordered lexicographically by their unsigned byte values via {@link ByteKey#compareTo(ByteKey)}.
 * Maintains historical versions for point-in-time snapshot reads and range tombstones.
 */
public final class DefaultMemTable implements MemTable {

    // Estimated per-entry overhead in skip list (node pointers, wrapper objects)
    private static final int ENTRY_OVERHEAD_BYTES = 32;

    private final ConcurrentSkipListMap<ByteKey, InternalRecord> map;
    private final ConcurrentSkipListMap<InternalKey, InternalRecord> historyMap;
    private final List<InternalRecord.RangeDelete> rangeTombstones;
    private final AtomicLong byteSize;
    private final Set<Long> attachedWalIds;

    public DefaultMemTable() {
        this.map = new ConcurrentSkipListMap<>();
        this.historyMap = new ConcurrentSkipListMap<>();
        this.rangeTombstones = new CopyOnWriteArrayList<>();
        this.byteSize = new AtomicLong(0L);
        this.attachedWalIds = ConcurrentHashMap.newKeySet();
    }

    @Override
    public long insert(ByteKey key, InternalRecord record) {
        return insert(key, record, Long.MAX_VALUE);
    }

    @Override
    public synchronized long insert(ByteKey key, InternalRecord record, long maxOpenSnapshotSequence) {
        Objects.requireNonNull(key, "key cannot be null");
        Objects.requireNonNull(record, "record cannot be null");

        if (record instanceof InternalRecord.RangeDelete rd) {
            rangeTombstones.add(rd);
            return account(calculateRecordBytes(key, record));
        }

        long recordBytes = calculateRecordBytes(key, record);
        // Record previous version in historyMap before map.put swaps it when needed by open snapshots
        // so concurrent readers scanning map -> historyMap never miss a retained version.
        InternalRecord existing = map.get(key);
        long historyDelta = 0L;
        if (existing != null && existing.sequence() <= maxOpenSnapshotSequence) {
            InternalRecord prevHist = historyMap.put(new InternalKey(key, existing.sequence()), existing);
            historyDelta = calculateRecordBytes(key, existing)
                    - (prevHist != null ? calculateRecordBytes(key, prevHist) : 0L);
        }
        InternalRecord oldRecord = map.put(key, record);

        long liveDelta = (oldRecord != null)
                ? recordBytes - calculateRecordBytes(key, oldRecord)
                : recordBytes;
        return account(liveDelta + historyDelta);
    }

    @Override
    public long deleteRange(ByteKey fromKey, ByteKey toKey, long sequence) {
        return insert(fromKey, InternalRecord.rangeDelete(fromKey, toKey, sequence));
    }

    @Override
    public synchronized long pruneHistory(long[] sortedOpenSnapshotSeqs) {
        if (historyMap.isEmpty()) {
            return 0L;
        }
        long freedBytes = 0L;
        if (sortedOpenSnapshotSeqs == null || sortedOpenSnapshotSeqs.length == 0) {
            for (Map.Entry<InternalKey, InternalRecord> entry : historyMap.entrySet()) {
                freedBytes += calculateRecordBytes(entry.getKey().key(), entry.getValue());
            }
            historyMap.clear();
            account(-freedBytes);
            return freedBytes;
        }

        ByteKey currentKey = null;
        long newerSeq = Long.MAX_VALUE;
        Iterator<Map.Entry<InternalKey, InternalRecord>> it = historyMap.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<InternalKey, InternalRecord> entry = it.next();
            ByteKey entryKey = entry.getKey().key();
            long entrySeq = entry.getKey().sequence();
            if (!entryKey.equals(currentKey)) {
                currentKey = entryKey;
                InternalRecord live = map.get(entryKey);
                newerSeq = (live != null) ? live.sequence() : Long.MAX_VALUE;
            }
            if (!hasSnapshotInRange(sortedOpenSnapshotSeqs, entrySeq, newerSeq)) {
                freedBytes += calculateRecordBytes(entryKey, entry.getValue());
                it.remove();
            }
            newerSeq = entrySeq;
        }
        account(-freedBytes);
        return freedBytes;
    }

    @Override
    public synchronized long recomputeByteSize() {
        long total = 0L;
        for (Map.Entry<ByteKey, InternalRecord> entry : map.entrySet()) {
            total += calculateRecordBytes(entry.getKey(), entry.getValue());
        }
        for (Map.Entry<InternalKey, InternalRecord> entry : historyMap.entrySet()) {
            total += calculateRecordBytes(entry.getKey().key(), entry.getValue());
        }
        for (InternalRecord.RangeDelete rd : rangeTombstones) {
            total += calculateRecordBytes(rd.key(), rd);
        }
        return total;
    }

    private static boolean hasSnapshotInRange(long[] sortedSeqs, long minInclusive, long maxExclusive) {
        int idx = Arrays.binarySearch(sortedSeqs, minInclusive);
        if (idx < 0) {
            idx = -(idx + 1);
        }
        return idx < sortedSeqs.length && sortedSeqs[idx] < maxExclusive;
    }

    private long account(long deltaBytes) {
        if (deltaBytes != 0L) {
            byteSize.addAndGet(deltaBytes);
        }
        return deltaBytes;
    }

    @Override
    public Optional<InternalRecord> get(ByteKey key) {
        return get(key, Long.MAX_VALUE);
    }

    @Override
    public Optional<InternalRecord> get(ByteKey key, long maxSequence) {
        Objects.requireNonNull(key, "key cannot be null");

        // 1. Find highest sequence matching range tombstone
        InternalRecord.RangeDelete matchingRangeDelete = null;
        for (InternalRecord.RangeDelete rd : rangeTombstones) {
            if (rd.sequence() <= maxSequence && RangeTombstone.containsKey(rd.fromKey(), rd.toKey(), key)) {
                if (matchingRangeDelete == null || rd.sequence() > matchingRangeDelete.sequence()) {
                    matchingRangeDelete = rd;
                }
            }
        }

        // 2. Find point record at or before maxSequence
        InternalRecord pointRecord = null;
        InternalRecord latest = map.get(key);
        if (latest != null && latest.sequence() <= maxSequence) {
            pointRecord = latest;
        } else if (!historyMap.isEmpty()) {
            Map.Entry<InternalKey, InternalRecord> entry =
                    historyMap.ceilingEntry(new InternalKey(key, maxSequence));
            if (entry != null && entry.getKey().key().equals(key)) {
                pointRecord = entry.getValue();
            }
        }

        // 3. Resolve conflict
        if (pointRecord != null && matchingRangeDelete != null) {
            if (matchingRangeDelete.sequence() > pointRecord.sequence()) {
                return Optional.of(new InternalRecord.Delete(key, matchingRangeDelete.sequence()));
            } else {
                return Optional.of(pointRecord);
            }
        } else if (pointRecord != null) {
            return Optional.of(pointRecord);
        } else if (matchingRangeDelete != null) {
            return Optional.of(new InternalRecord.Delete(key, matchingRangeDelete.sequence()));
        }

        return Optional.empty();
    }

    @Override
    public RecordCursor scan(ByteKey fromKey, ByteKey toKey) {
        return scan(fromKey, toKey, Long.MAX_VALUE);
    }

    @Override
    public RecordCursor scan(ByteKey fromKey, ByteKey toKey, long maxSequence) {
        if (fromKey != null && toKey != null && fromKey.compareTo(toKey) >= 0) {
            return new EmptyRecordCursor();
        }

        ConcurrentNavigableMap<ByteKey, InternalRecord> keyView = rangeView(map, fromKey, toKey);
        List<InternalRecord.RangeDelete> matchingRangeDeletes = collectMatchingRangeDeletes(fromKey, toKey, maxSequence);
        return new StreamingMemTableCursor(keyView.entrySet().iterator(), matchingRangeDeletes, maxSequence);
    }

    private List<InternalRecord.RangeDelete> collectMatchingRangeDeletes(
            ByteKey fromKey, ByteKey toKey, long maxSequence) {
        if (rangeTombstones.isEmpty()) {
            return List.of();
        }
        List<InternalRecord.RangeDelete> matched = new ArrayList<>();
        for (InternalRecord.RangeDelete rd : rangeTombstones) {
            if (rd.sequence() <= maxSequence) {
                if (fromKey != null && rd.toKey().compareTo(fromKey) <= 0) {
                    continue;
                }
                if (toKey != null && rd.fromKey().compareTo(toKey) >= 0) {
                    continue;
                }
                matched.add(rd);
            }
        }
        if (matched.size() > 1) {
            matched.sort((r1, r2) -> {
                int cmp = r1.key().compareTo(r2.key());
                return cmp != 0 ? cmp : Long.compare(r2.sequence(), r1.sequence());
            });
        }
        return matched;
    }

    @Override
    public List<InternalRecord.RangeDelete> rangeTombstones() {
        return Collections.unmodifiableList(rangeTombstones);
    }

    @Override
    public long byteSize() {
        return Math.max(0L, byteSize.get());
    }

    @Override
    public boolean isEmpty() {
        return map.isEmpty() && rangeTombstones.isEmpty();
    }

    @Override
    public synchronized void clear() {
        map.clear();
        historyMap.clear();
        rangeTombstones.clear();
        byteSize.set(0L);
        attachedWalIds.clear();
    }

    @Override
    public void attachWalId(long walId) {
        attachedWalIds.add(walId);
    }

    @Override
    public Set<Long> attachedWalIds() {
        return Set.copyOf(attachedWalIds);
    }

    private static <K, V> ConcurrentNavigableMap<K, V> rangeView(
            ConcurrentNavigableMap<K, V> navMap, K from, K to) {
        if (from == null && to == null) {
            return navMap;
        } else if (from == null) {
            return navMap.headMap(to, false);
        } else if (to == null) {
            return navMap.tailMap(from, true);
        } else {
            return navMap.subMap(from, true, to, false);
        }
    }

    private static long calculateRecordBytes(ByteKey key, InternalRecord record) {
        byte[] val = record.value();
        int valLen = (val != null) ? val.length : 0;
        return ENTRY_OVERHEAD_BYTES + (long) key.length() + valLen;
    }

    private record InternalKey(ByteKey key, long sequence) implements Comparable<InternalKey> {
        @Override
        public int compareTo(InternalKey other) {
            int cmp = this.key.compareTo(other.key);
            if (cmp != 0) {
                return cmp;
            }
            // Descending by sequence number
            return Long.compare(other.sequence, this.sequence);
        }
    }

    private final class StreamingMemTableCursor implements RecordCursor {
        private final Iterator<Map.Entry<ByteKey, InternalRecord>> mapIterator;
        private final Iterator<InternalRecord.RangeDelete> rangeDeleteIterator;
        private final long maxSequence;
        private InternalRecord nextPointRecord;
        private InternalRecord.RangeDelete nextRangeDelete;
        private InternalRecord currentRecord;
        private boolean closed;

        private StreamingMemTableCursor(
                Iterator<Map.Entry<ByteKey, InternalRecord>> mapIterator,
                List<InternalRecord.RangeDelete> matchingRangeDeletes,
                long maxSequence
        ) {
            this.mapIterator = mapIterator;
            this.rangeDeleteIterator = matchingRangeDeletes.iterator();
            this.maxSequence = maxSequence;
            advancePoint();
            advanceRangeDelete();
        }

        private void advancePoint() {
            nextPointRecord = null;
            while (mapIterator.hasNext()) {
                Map.Entry<ByteKey, InternalRecord> entry = mapIterator.next();
                ByteKey k = entry.getKey();
                InternalRecord latest = entry.getValue();
                Optional<InternalRecord> resolved = (latest.sequence() <= maxSequence && rangeTombstones.isEmpty())
                        ? Optional.of(latest)
                        : get(k, maxSequence);
                if (resolved.isPresent()) {
                    nextPointRecord = resolved.get();
                    return;
                }
            }
        }

        private void advanceRangeDelete() {
            nextRangeDelete = rangeDeleteIterator.hasNext() ? rangeDeleteIterator.next() : null;
        }

        @Override
        public boolean advance() {
            if (closed) {
                currentRecord = null;
                return false;
            }
            if (nextPointRecord == null && nextRangeDelete == null) {
                currentRecord = null;
                return false;
            }
            if (nextRangeDelete == null) {
                currentRecord = nextPointRecord;
                advancePoint();
                return true;
            }
            if (nextPointRecord == null) {
                currentRecord = nextRangeDelete;
                advanceRangeDelete();
                return true;
            }
            int cmp = nextPointRecord.key().compareTo(nextRangeDelete.key());
            if (cmp < 0 || (cmp == 0 && nextPointRecord.sequence() >= nextRangeDelete.sequence())) {
                currentRecord = nextPointRecord;
                advancePoint();
            } else {
                currentRecord = nextRangeDelete;
                advanceRangeDelete();
            }
            return true;
        }

        @Override
        public InternalRecord current() {
            if (closed || currentRecord == null) {
                throw new IllegalStateException("Cursor is either not positioned on a valid record or already closed");
            }
            return currentRecord;
        }

        @Override
        public void close() {
            closed = true;
            currentRecord = null;
            nextPointRecord = null;
            nextRangeDelete = null;
        }
    }

    private static final class EmptyRecordCursor implements RecordCursor {
        @Override
        public boolean advance() {
            return false;
        }

        @Override
        public InternalRecord current() {
            throw new IllegalStateException("Cursor is empty");
        }

        @Override
        public void close() {
        }
    }
}

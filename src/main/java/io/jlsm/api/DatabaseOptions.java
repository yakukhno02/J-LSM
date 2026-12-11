package io.jlsm.api;

import java.util.Objects;

/**
 * Immutable configuration options for opening a {@link KVDatabase}.
 *
 * <p>Uses immutable record {@code with...} copy methods instead of a mutable builder;
 * every intermediate record validates all invariants eagerly (for example,
 * {@code maxLiveTables >= compactionTrigger}, so adjust {@code maxLiveTables} before
 * raising {@code compactionTrigger} above it).
 *
 * @param durabilityMode      WAL fsync mode ({@link DurabilityMode#SYNC} or {@link DurabilityMode#BUFFERED})
 * @param memtableBytes       flush threshold for the active MemTable in bytes
 * @param compactionTrigger   minimum live SSTable count that triggers compaction
 * @param maxOpenScans        hard cap on concurrently open {@link ClosableIterator} scan cursors
 * @param maxSnapshotBytes    hard cap in bytes for memory pinned by open {@link Snapshot} instances
 * @param maxIndexBytes       threshold for total sparse-index bytes before write throttling/compaction
 * @param maxLiveTables       trigger threshold in {@code enforceStorageLimits} for live SSTables; writers
 *                            throttle and schedule compaction once reached
 * @param compactionStrategy  compaction planning strategy ({@link CompactionStrategy#SIZE_TIERED} by default)
 */
public record DatabaseOptions(
        DurabilityMode durabilityMode,
        long memtableBytes,
        int compactionTrigger,
        int maxOpenScans,
        long maxSnapshotBytes,
        long maxIndexBytes,
        int maxLiveTables,
        CompactionStrategy compactionStrategy
) {

    public DatabaseOptions {
        Objects.requireNonNull(durabilityMode, "durabilityMode cannot be null");
        Objects.requireNonNull(compactionStrategy, "compactionStrategy cannot be null");
        if (memtableBytes <= 0) {
            throw new IllegalArgumentException("memtableBytes must be positive: " + memtableBytes);
        }
        if (compactionTrigger < 2) {
            throw new IllegalArgumentException("compactionTrigger must be at least 2: " + compactionTrigger);
        }
        if (maxOpenScans <= 0) {
            throw new IllegalArgumentException("maxOpenScans must be positive: " + maxOpenScans);
        }
        if (maxSnapshotBytes <= 0) {
            throw new IllegalArgumentException("maxSnapshotBytes must be positive: " + maxSnapshotBytes);
        }
        if (maxIndexBytes <= 0) {
            throw new IllegalArgumentException("maxIndexBytes must be positive: " + maxIndexBytes);
        }
        if (maxLiveTables < compactionTrigger) {
            throw new IllegalArgumentException("maxLiveTables cannot be less than compactionTrigger");
        }
    }

    public DatabaseOptions(
            DurabilityMode durabilityMode,
            long memtableBytes,
            int compactionTrigger,
            int maxOpenScans,
            long maxSnapshotBytes,
            long maxIndexBytes,
            int maxLiveTables
    ) {
        this(
                durabilityMode,
                memtableBytes,
                compactionTrigger,
                maxOpenScans,
                maxSnapshotBytes,
                maxIndexBytes,
                maxLiveTables,
                CompactionStrategy.SIZE_TIERED
        );
    }

    public static DatabaseOptions defaults() {
        return new DatabaseOptions(
                DurabilityMode.SYNC,
                4L * 1024 * 1024,
                4,
                4,
                8L * 1024 * 1024,
                32L * 1024 * 1024,
                16,
                CompactionStrategy.SIZE_TIERED
        );
    }

    public DatabaseOptions withDurabilityMode(DurabilityMode durabilityMode) {
        return new DatabaseOptions(durabilityMode, memtableBytes, compactionTrigger, maxOpenScans, maxSnapshotBytes, maxIndexBytes, maxLiveTables, compactionStrategy);
    }

    public DatabaseOptions withMemtableBytes(long memtableBytes) {
        return new DatabaseOptions(durabilityMode, memtableBytes, compactionTrigger, maxOpenScans, maxSnapshotBytes, maxIndexBytes, maxLiveTables, compactionStrategy);
    }

    public DatabaseOptions withCompactionTrigger(int compactionTrigger) {
        return new DatabaseOptions(durabilityMode, memtableBytes, compactionTrigger, maxOpenScans, maxSnapshotBytes, maxIndexBytes, maxLiveTables, compactionStrategy);
    }

    public DatabaseOptions withMaxOpenScans(int maxOpenScans) {
        return new DatabaseOptions(durabilityMode, memtableBytes, compactionTrigger, maxOpenScans, maxSnapshotBytes, maxIndexBytes, maxLiveTables, compactionStrategy);
    }

    public DatabaseOptions withMaxLiveTables(int maxLiveTables) {
        return new DatabaseOptions(durabilityMode, memtableBytes, compactionTrigger, maxOpenScans, maxSnapshotBytes, maxIndexBytes, maxLiveTables, compactionStrategy);
    }

    public DatabaseOptions withMaxSnapshotBytes(long maxSnapshotBytes) {
        return new DatabaseOptions(durabilityMode, memtableBytes, compactionTrigger, maxOpenScans, maxSnapshotBytes, maxIndexBytes, maxLiveTables, compactionStrategy);
    }

    public DatabaseOptions withMaxIndexBytes(long maxIndexBytes) {
        return new DatabaseOptions(durabilityMode, memtableBytes, compactionTrigger, maxOpenScans, maxSnapshotBytes, maxIndexBytes, maxLiveTables, compactionStrategy);
    }

    public DatabaseOptions withCompactionStrategy(CompactionStrategy compactionStrategy) {
        return new DatabaseOptions(durabilityMode, memtableBytes, compactionTrigger, maxOpenScans, maxSnapshotBytes, maxIndexBytes, maxLiveTables, compactionStrategy);
    }

    public boolean isSyncDurability() {
        return durabilityMode == DurabilityMode.SYNC;
    }

    public long totalEstimatedMemoryUsage() {
        return (memtableBytes * 2) + maxSnapshotBytes + maxIndexBytes;
    }
}

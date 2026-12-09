package io.jlsm.api;

/**
 * Compaction planning strategy used by the storage engine.
 */
public enum CompactionStrategy {
    /** Size-tiered compaction (default). */
    SIZE_TIERED,
    /** Leveled compaction with non-overlapping key ranges on L1+. */
    LEVELED
}

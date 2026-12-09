package io.jlsm.manifest;

public record TableMeta(
        long tableId,
        long minSeq,
        long maxSeq,
        long recordCount,
        long fileSize,
        int level
) {
    public TableMeta {
        if (level < 0) {
            throw new IllegalArgumentException("level cannot be negative: " + level);
        }
    }

    public TableMeta(
            long tableId,
            long minSeq,
            long maxSeq,
            long recordCount,
            long fileSize
    ) {
        this(tableId, minSeq, maxSeq, recordCount, fileSize, 0);
    }
}

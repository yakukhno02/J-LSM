package io.jlsm.internal.model;

import java.util.Objects;

/**
 * Immutable range tombstone covering all keys in [fromKey, toKey) older than sequenceNumber.
 */
public record RangeTombstone(ByteKey fromKey, ByteKey toKey, long sequenceNumber) {

    public RangeTombstone {
        Objects.requireNonNull(fromKey, "fromKey cannot be null");
        Objects.requireNonNull(toKey, "toKey cannot be null");
        if (fromKey.compareTo(toKey) >= 0) {
            throw new IllegalArgumentException("fromKey must be strictly smaller than toKey: ["
                    + fromKey + ", " + toKey + ")");
        }
        if (sequenceNumber < 0) {
            throw new IllegalArgumentException("sequenceNumber cannot be negative: " + sequenceNumber);
        }
    }

    public boolean covers(ByteKey targetKey, long targetSequence) {
        return containsKey(fromKey, toKey, targetKey) && sequenceNumber > targetSequence;
    }

    public boolean containsKey(ByteKey targetKey) {
        return containsKey(fromKey, toKey, targetKey);
    }

    public static boolean containsKey(ByteKey fromKey, ByteKey toKey, ByteKey targetKey) {
        Objects.requireNonNull(fromKey, "fromKey cannot be null");
        Objects.requireNonNull(toKey, "toKey cannot be null");
        Objects.requireNonNull(targetKey, "targetKey cannot be null");
        return fromKey.compareTo(targetKey) <= 0 && targetKey.compareTo(toKey) < 0;
    }
}

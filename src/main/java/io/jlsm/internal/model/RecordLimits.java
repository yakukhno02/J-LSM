package io.jlsm.internal.model;

/**
 * Shared record size limits and validation utilities used across WAL, SSTable, WriteBatch, and Engine layers.
 */
public final class RecordLimits {

    /**
     * Maximum combined length in bytes of key + value (or fromKey + toKey) for a single record
     * so that it fits within a 4096-byte SSTable data block (4092 payload - 8B header - 4B CRC - 17B record header = 4063).
     */
    public static final int MAX_KEY_VALUE_TOTAL_BYTES = 4063;

    private RecordLimits() {}

    public static void validateNonEmptyKey(byte[] key, String paramName) {
        if (key == null) {
            throw new IllegalArgumentException(paramName + " cannot be null");
        }
        if (key.length == 0) {
            throw new IllegalArgumentException(paramName + " cannot be empty");
        }
    }

    public static void validateKeyValueLength(int keyLen, int valLen) {
        if (keyLen < 0 || valLen < 0) {
            throw new IllegalArgumentException("Lengths cannot be negative: keyLen=" + keyLen + ", valLen=" + valLen);
        }
        long combined = (long) keyLen + valLen;
        if (combined > MAX_KEY_VALUE_TOTAL_BYTES) {
            throw new IllegalArgumentException("Combined key and value length (" + combined
                    + ") exceeds maximum allowed limit of " + MAX_KEY_VALUE_TOTAL_BYTES + " bytes");
        }
    }

    public static void validateRangeBoundsLength(int fromLen, int toLen) {
        if (fromLen < 0 || toLen < 0) {
            throw new IllegalArgumentException("Bound lengths cannot be negative: fromLen=" + fromLen + ", toLen=" + toLen);
        }
        long combined = (long) fromLen + toLen;
        if (combined > MAX_KEY_VALUE_TOTAL_BYTES) {
            throw new IllegalArgumentException("Combined range bounds length (" + combined
                    + ") exceeds maximum allowed limit of " + MAX_KEY_VALUE_TOTAL_BYTES + " bytes");
        }
    }
}

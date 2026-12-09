package io.jlsm.sst;

import io.jlsm.api.ErrorCode;
import io.jlsm.api.StorageException;
import io.jlsm.internal.model.ByteKey;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.zip.CRC32;

/**
 * Representation and codec for SSTable Sparse Index block.
 */
public record SparseIndex(List<BlockMeta> blocks) {

    public SparseIndex {
        Objects.requireNonNull(blocks, "blocks cannot be null");
        blocks = List.copyOf(blocks);
    }

    /**
     * Serializes this sparse index into a byte array formatted according to specification.
     * Includes blockCount, block entries, and trailing indexCRC32.
     *
     * @return byte array containing the full encoded sparse index block
     */
    public byte[] encode() {
        return encode(blocks);
    }

    /**
     * Finds the index of the last block whose {@code firstKey} is less than or equal to {@code key}.
     *
     * @param key lookup key
     * @return matching block index, or {@code -1} if blocks are empty or {@code key < blocks.getFirst().firstKey()}
     */
    public int findCandidateBlockIndex(ByteKey key) {
        return findCandidateBlockIndex(key, blocks);
    }

    /**
     * Binary-searches a sorted list of block descriptors for the candidate block containing {@code key}.
     *
     * @param key    lookup key
     * @param blocks sorted block descriptors
     * @return matching block index, or {@code -1} if none can contain {@code key}
     */
    public static int findCandidateBlockIndex(ByteKey key, List<BlockMeta> blocks) {
        Objects.requireNonNull(key, "key cannot be null");
        Objects.requireNonNull(blocks, "blocks cannot be null");
        int low = 0;
        int high = blocks.size();
        while (low < high) {
            int mid = (low + high) >>> 1;
            int cmp = ByteKey.copyOf(blocks.get(mid).firstKey()).compareTo(key);
            if (cmp < 0) {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        if (low < blocks.size() && ByteKey.copyOf(blocks.get(low).firstKey()).equals(key)) {
            return low;
        }
        return low - 1;
    }

    /**
     * Returns the first block index that can possibly contain records or range tombstones for {@code key}.
     * If the first block with {@code firstKey >= key} has {@code firstKey == key}, steps back one block so
     * earlier records of the same key (such as a {@code RangeDelete} preceding {@code Put} across a 4KB block
     * boundary) are never skipped.
     */
    public static int findFirstPossibleBlockIndex(ByteKey key, List<BlockMeta> blocks) {
        int candidate = findCandidateBlockIndex(key, blocks);
        if (candidate > 0 && ByteKey.copyOf(blocks.get(candidate).firstKey()).equals(key)) {
            return candidate - 1;
        }
        return candidate;
    }

    /**
     * Encodes a list of {@link BlockMeta} entries into a byte array.
     *
     * @param blocks list of block metadata
     * @return byte array containing encoded index
     */
    public static byte[] encode(List<BlockMeta> blocks) {
        Objects.requireNonNull(blocks, "blocks cannot be null");

        int payloadSize = 4; // blockCount (int)
        for (BlockMeta meta : blocks) {
            payloadSize += 8; // blockOffset (long)
            payloadSize += 4; // blockSize (int)
            payloadSize += 4; // firstKeyLen (int)
            payloadSize += meta.firstKey().length; // firstKeyBytes
        }

        ByteBuffer buffer = ByteBuffer.allocate(payloadSize + 4).order(ByteOrder.BIG_ENDIAN);
        buffer.putInt(blocks.size());

        for (BlockMeta meta : blocks) {
            byte[] keyBytes = meta.firstKey();
            buffer.putLong(meta.blockOffset());
            buffer.putInt(meta.blockSize());
            buffer.putInt(keyBytes.length);
            buffer.put(keyBytes);
        }

        CRC32 crc32 = new CRC32();
        crc32.update(buffer.array(), 0, payloadSize);
        buffer.putInt((int) crc32.getValue());

        return buffer.array();
    }

    /**
     * Deserializes a sparse index from a byte buffer.
     * Validates CRC32 checksum.
     *
     * @param buffer buffer positioned at the start of the sparse index
     * @return decoded {@link SparseIndex}
     * @throws StorageException if data is corrupted or truncated
     */
    public static SparseIndex decode(ByteBuffer buffer) throws StorageException {
        Objects.requireNonNull(buffer, "buffer cannot be null");
        buffer.order(ByteOrder.BIG_ENDIAN);

        int startPos = buffer.position();
        int limit = buffer.limit();
        int remaining = buffer.remaining();
        if (remaining < 8) { // at least blockCount (4) + CRC32 (4)
            throw new StorageException(ErrorCode.CORRUPTION,
                    "Insufficient bytes for sparse index: " + remaining);
        }

        int blockCount = buffer.getInt(startPos);
        if (blockCount < 0 || (long) blockCount * 16L > remaining - 8L) {
            throw new StorageException(ErrorCode.CORRUPTION,
                    "Invalid block count in sparse index: " + blockCount);
        }

        // Dry-scan entry boundaries without allocating collections or key arrays before verifying CRC32.
        int scanPos = startPos + 4;
        for (int i = 0; i < blockCount; i++) {
            if ((long) scanPos + 16L > limit - 4L) {
                throw new StorageException(ErrorCode.CORRUPTION,
                        "Truncated block metadata entry in sparse index at block " + i);
            }
            int firstKeyLen = buffer.getInt(scanPos + 12);
            if (firstKeyLen < 0 || (long) scanPos + 16L + firstKeyLen > limit - 4L) {
                throw new StorageException(ErrorCode.CORRUPTION,
                        "Invalid key length or truncated first key in sparse index at block " + i);
            }
            scanPos += 16 + firstKeyLen;
        }

        int payloadEndPos = scanPos;
        if (payloadEndPos + 4 > limit) {
            throw new StorageException(ErrorCode.CORRUPTION, "Missing indexCRC32 in sparse index");
        }

        int expectedCrc = buffer.getInt(payloadEndPos);
        CRC32 crc32 = new CRC32();
        crc32.update(buffer.slice(startPos, payloadEndPos - startPos));
        int actualCrc = (int) crc32.getValue();

        if (actualCrc != expectedCrc) {
            throw new StorageException(ErrorCode.CORRUPTION,
                    String.format("Sparse index CRC32 mismatch: expected 0x%08X, actual 0x%08X",
                            expectedCrc, actualCrc));
        }

        buffer.getInt(); // blockCount
        List<BlockMeta> blocks = new ArrayList<>(blockCount);
        for (int i = 0; i < blockCount; i++) {
            long blockOffset = buffer.getLong();
            int blockSize = buffer.getInt();
            int firstKeyLen = buffer.getInt();
            if (blockOffset < 0 || blockSize <= 0) {
                throw new StorageException(ErrorCode.CORRUPTION,
                        "Invalid block metadata bounds in sparse index at block " + i);
            }
            byte[] firstKey = new byte[firstKeyLen];
            buffer.get(firstKey);
            blocks.add(new BlockMeta(blockOffset, blockSize, firstKey));
        }
        buffer.getInt(); // expectedCrc (already validated)

        return new SparseIndex(blocks);
    }
}

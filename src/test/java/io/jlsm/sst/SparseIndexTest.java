package io.jlsm.sst;

import io.jlsm.api.ErrorCode;
import io.jlsm.api.StorageException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SparseIndexTest {

    @Test
    @DisplayName("Encode and decode roundtrip succeeds for multiple blocks")
    void testEncodeDecodeRoundtrip() throws Exception {
        BlockMeta b0 = new BlockMeta(32L, 4096, "apple".getBytes(StandardCharsets.UTF_8));
        BlockMeta b1 = new BlockMeta(4128L, 4096, "banana".getBytes(StandardCharsets.UTF_8));
        BlockMeta b2 = new BlockMeta(8224L, 4096, "cherry".getBytes(StandardCharsets.UTF_8));

        SparseIndex original = new SparseIndex(List.of(b0, b1, b2));
        byte[] bytes = original.encode();

        SparseIndex decoded = SparseIndex.decode(ByteBuffer.wrap(bytes));
        assertThat(decoded.blocks()).hasSize(3);
        assertThat(decoded.blocks().get(0)).isEqualTo(b0);
        assertThat(decoded.blocks().get(1)).isEqualTo(b1);
        assertThat(decoded.blocks().get(2)).isEqualTo(b2);
    }

    @Test
    @DisplayName("Encode matches fixture sparse index from sstable-minimal.bin")
    void testFixtureSparseIndexCRC() throws Exception {
        // sstable-minimal: 1 block, offset 32L, size 4096, firstKey "key1"
        // expected index CRC = 0x50539E2F
        BlockMeta b0 = new BlockMeta(32L, 4096, "key1".getBytes(StandardCharsets.UTF_8));
        byte[] bytes = SparseIndex.encode(List.of(b0));

        assertThat(bytes).hasSize(28); // 4 + 8 + 4 + 4 + 4 + 4 = 28

        ByteBuffer bb = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        assertThat(bb.getInt(0)).isEqualTo(1); // blockCount
        assertThat(bb.getLong(4)).isEqualTo(32L); // blockOffset
        assertThat(bb.getInt(12)).isEqualTo(4096); // blockSize
        assertThat(bb.getInt(16)).isEqualTo(4); // firstKeyLen
        byte[] keyBytes = new byte[4];
        bb.position(20);
        bb.get(keyBytes);
        assertThat(keyBytes).isEqualTo("key1".getBytes(StandardCharsets.UTF_8));
        assertThat(bb.getInt(24)).isEqualTo(0x50539E2F); // indexCRC32

        SparseIndex decoded = SparseIndex.decode(ByteBuffer.wrap(bytes));
        assertThat(decoded.blocks()).containsExactly(b0);
    }

    @Test
    @DisplayName("Encode and decode empty sparse index")
    void testEmptySparseIndex() throws Exception {
        SparseIndex empty = new SparseIndex(List.of());
        byte[] bytes = empty.encode();
        assertThat(bytes).hasSize(8); // 4B blockCount + 4B CRC32

        SparseIndex decoded = SparseIndex.decode(ByteBuffer.wrap(bytes));
        assertThat(decoded.blocks()).isEmpty();
    }

    @Test
    @DisplayName("Decode fails on corrupted CRC")
    void testCorruptedCRC() {
        BlockMeta b0 = new BlockMeta(32L, 4096, "key1".getBytes(StandardCharsets.UTF_8));
        byte[] bytes = SparseIndex.encode(List.of(b0));
        bytes[5] ^= 0x01; // Corrupt block offset

        assertThatThrownBy(() -> SparseIndex.decode(ByteBuffer.wrap(bytes)))
                .isInstanceOfSatisfying(StorageException.class, e -> {
                    assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION);
                    assertThat(e.getMessage()).contains("Sparse index CRC32 mismatch");
                });
    }

    @Test
    @DisplayName("Decode fails on truncated payload")
    void testTruncatedPayload() {
        ByteBuffer buf = ByteBuffer.allocate(6); // less than 8 bytes
        assertThatThrownBy(() -> SparseIndex.decode(buf))
                .isInstanceOfSatisfying(StorageException.class, e -> {
                    assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION);
                    assertThat(e.getMessage()).contains("Insufficient bytes");
                });
    }

    @Test
    @DisplayName("BlockMeta ensures defensive copy of firstKey")
    void testBlockMetaDefensiveCopy() {
        byte[] key = new byte[]{1, 2, 3};
        BlockMeta meta = new BlockMeta(0L, 4096, key);

        key[0] = 99;
        assertThat(meta.firstKey()[0]).isEqualTo((byte) 1);

        byte[] returned = meta.firstKey();
        returned[0] = 77;
        assertThat(meta.firstKey()[0]).isEqualTo((byte) 1);

        BlockMeta same = new BlockMeta(0L, 4096, new byte[]{1, 2, 3});
        BlockMeta diffOffset = new BlockMeta(4096L, 4096, new byte[]{1, 2, 3});
        BlockMeta diffSize = new BlockMeta(0L, 8192, new byte[]{1, 2, 3});
        BlockMeta diffKey = new BlockMeta(0L, 4096, new byte[]{9, 9, 9});

        assertThat(meta).isEqualTo(meta);
        assertThat(meta).isEqualTo(same);
        assertThat(meta.hashCode()).isEqualTo(same.hashCode());
        assertThat(meta).isNotEqualTo(null);
        assertThat(meta).isNotEqualTo("str");
        assertThat(meta).isNotEqualTo(diffOffset);
        assertThat(meta).isNotEqualTo(diffSize);
        assertThat(meta).isNotEqualTo(diffKey);
        assertThat(meta.hashCode()).isNotEqualTo(diffOffset.hashCode());
        assertThat(meta.toString()).contains("BlockMeta[offset=0, size=4096, firstKeyLen=3]");

        assertThatThrownBy(() -> new BlockMeta(-1L, 4096, new byte[]{1})).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new BlockMeta(0L, 0, new byte[]{1})).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("findCandidateBlockIndex locates exact and floor block or -1 before first key")
    void testFindCandidateBlockIndex() {
        io.jlsm.internal.model.ByteKey kB = io.jlsm.internal.model.ByteKey.copyOf("b".getBytes(StandardCharsets.UTF_8));
        io.jlsm.internal.model.ByteKey kD = io.jlsm.internal.model.ByteKey.copyOf("d".getBytes(StandardCharsets.UTF_8));
        io.jlsm.internal.model.ByteKey kF = io.jlsm.internal.model.ByteKey.copyOf("f".getBytes(StandardCharsets.UTF_8));

        SparseIndex empty = new SparseIndex(List.of());
        assertThat(empty.findCandidateBlockIndex(kB)).isEqualTo(-1);

        SparseIndex index = new SparseIndex(List.of(
                new BlockMeta(32L, 4096, kB.bytes()),
                new BlockMeta(4128L, 4096, kD.bytes()),
                new BlockMeta(8224L, 4096, kF.bytes())
        ));

        assertThat(index.findCandidateBlockIndex(io.jlsm.internal.model.ByteKey.copyOf("a".getBytes(StandardCharsets.UTF_8))))
                .isEqualTo(-1);
        assertThat(index.findCandidateBlockIndex(kB)).isEqualTo(0);
        assertThat(index.findCandidateBlockIndex(io.jlsm.internal.model.ByteKey.copyOf("c".getBytes(StandardCharsets.UTF_8))))
                .isEqualTo(0);
        assertThat(index.findCandidateBlockIndex(kD)).isEqualTo(1);
        assertThat(index.findCandidateBlockIndex(io.jlsm.internal.model.ByteKey.copyOf("e".getBytes(StandardCharsets.UTF_8))))
                .isEqualTo(1);
        assertThat(index.findCandidateBlockIndex(kF)).isEqualTo(2);
        assertThat(index.findCandidateBlockIndex(io.jlsm.internal.model.ByteKey.copyOf("z".getBytes(StandardCharsets.UTF_8))))
                .isEqualTo(2);

        // Duplicate firstKey across blocks: findCandidateBlockIndex picks first equal block,
        // findFirstPossibleBlockIndex steps back to preceding block where earlier records of that key may reside.
        io.jlsm.internal.model.ByteKey kA = io.jlsm.internal.model.ByteKey.copyOf("a".getBytes(StandardCharsets.UTF_8));
        SparseIndex dupIndex = new SparseIndex(List.of(
                new BlockMeta(32L, 4096, kA.bytes()),
                new BlockMeta(4128L, 4096, kD.bytes()),
                new BlockMeta(8224L, 4096, kD.bytes()),
                new BlockMeta(12320L, 4096, kF.bytes())
        ));
        assertThat(dupIndex.findCandidateBlockIndex(kD)).isEqualTo(1);
        assertThat(SparseIndex.findFirstPossibleBlockIndex(kD, dupIndex.blocks())).isEqualTo(0);
    }

    @Test
    @DisplayName("Decode rejects forged huge blockCount before allocation and catches signed offset bit-flips via CRC")
    void testCorruptionBeforeAllocationAndSignedOffsetFlip() {
        BlockMeta b0 = new BlockMeta(32L, 4096, "key1".getBytes(StandardCharsets.UTF_8));
        byte[] valid = SparseIndex.encode(List.of(b0));

        // 1. Huge blockCount (would OOM ArrayList if unchecked before CRC/bounds) -> CORRUPTION
        byte[] hugeCount = valid.clone();
        ByteBuffer.wrap(hugeCount).order(ByteOrder.BIG_ENDIAN).putInt(0, 1_000_000_000);
        assertThatThrownBy(() -> SparseIndex.decode(ByteBuffer.wrap(hugeCount)))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));

        // 2. Flip sign bit of blockOffset (byte 4, mask 0x80) -> CORRUPTION (CRC mismatch)
        byte[] signedFlip = valid.clone();
        signedFlip[4] ^= (byte) 0x80;
        assertThatThrownBy(() -> SparseIndex.decode(ByteBuffer.wrap(signedFlip)))
                .isInstanceOfSatisfying(StorageException.class, e -> {
                    assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION);
                    assertThat(e.getMessage()).contains("Sparse index CRC32 mismatch");
                });
    }
}

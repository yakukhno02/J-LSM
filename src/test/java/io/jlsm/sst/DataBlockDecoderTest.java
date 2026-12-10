package io.jlsm.sst;

import io.jlsm.api.ErrorCode;
import io.jlsm.api.StorageException;
import io.jlsm.internal.model.ByteKey;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RecordKind;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DataBlockDecoderTest {

    @Test
    @DisplayName("Decode matches records encoded by DataBlockEncoder")
    void testEncodeDecodeRoundtrip() throws Exception {
        DataBlockEncoder encoder = new DataBlockEncoder();
        encoder.append(100L, RecordKind.PUT, "alpha".getBytes(StandardCharsets.UTF_8), "val-alpha".getBytes(StandardCharsets.UTF_8));
        encoder.append(101L, RecordKind.DELETE, "beta".getBytes(StandardCharsets.UTF_8), null);
        encoder.append(102L, RecordKind.PUT, "gamma".getBytes(StandardCharsets.UTF_8), "val-gamma".getBytes(StandardCharsets.UTF_8));

        FinishedBlock finished = encoder.finishBlock();
        List<InternalRecord> records = DataBlockDecoder.decode(finished.blockBytes());

        assertThat(records).hasSize(3);

        InternalRecord r0 = records.getFirst();
        assertThat(r0.key()).isEqualTo(ByteKey.copyOf("alpha".getBytes(StandardCharsets.UTF_8)));
        assertThat(r0.value()).isEqualTo("val-alpha".getBytes(StandardCharsets.UTF_8));
        assertThat(r0.kind()).isEqualTo(RecordKind.PUT);
        assertThat(r0.sequence()).isEqualTo(100L);

        InternalRecord r1 = records.get(1);
        assertThat(r1.key()).isEqualTo(ByteKey.copyOf("beta".getBytes(StandardCharsets.UTF_8)));
        assertThat(r1.value()).isNull();
        assertThat(r1.kind()).isEqualTo(RecordKind.DELETE);
        assertThat(r1.sequence()).isEqualTo(101L);

        InternalRecord r2 = records.get(2);
        assertThat(r2.key()).isEqualTo(ByteKey.copyOf("gamma".getBytes(StandardCharsets.UTF_8)));
        assertThat(r2.value()).isEqualTo("val-gamma".getBytes(StandardCharsets.UTF_8));
        assertThat(r2.kind()).isEqualTo(RecordKind.PUT);
        assertThat(r2.sequence()).isEqualTo(102L);
    }

    @Test
    @DisplayName("Decodes sstable-minimal.bin fixture data block correctly")
    void testDecodeFixtureDataBlock() throws Exception {
        byte[] fixtureBytes;
        try (InputStream in = getClass().getResourceAsStream("/fixtures/sstable-minimal.bin")) {
            assertThat(in).isNotNull();
            fixtureBytes = in.readAllBytes();
        }

        // Data block is at offset 32 with size 4096
        byte[] blockBytes = Arrays.copyOfRange(fixtureBytes, 32, 32 + 4096);
        List<InternalRecord> records = DataBlockDecoder.decode(blockBytes);

        assertThat(records).hasSize(2);

        InternalRecord r1 = records.getFirst();
        assertThat(r1.sequence()).isEqualTo(1L);
        assertThat(r1.key()).isEqualTo(ByteKey.copyOf("key1".getBytes(StandardCharsets.UTF_8)));
        assertThat(r1.value()).isEqualTo("value1".getBytes(StandardCharsets.UTF_8));
        assertThat(r1.kind()).isEqualTo(RecordKind.PUT);

        InternalRecord r2 = records.get(1);
        assertThat(r2.sequence()).isEqualTo(2L);
        assertThat(r2.key()).isEqualTo(ByteKey.copyOf("key2".getBytes(StandardCharsets.UTF_8)));
        assertThat(r2.value()).isNull();
        assertThat(r2.kind()).isEqualTo(RecordKind.DELETE);
    }

    @Test
    @DisplayName("searchInBlock finds existing key and returns empty for absent key")
    void testSearchInBlock() throws Exception {
        DataBlockEncoder encoder = new DataBlockEncoder();
        encoder.append(1L, RecordKind.PUT, "k1".getBytes(StandardCharsets.UTF_8), "v1".getBytes(StandardCharsets.UTF_8));
        encoder.append(2L, RecordKind.PUT, "k2".getBytes(StandardCharsets.UTF_8), "v2".getBytes(StandardCharsets.UTF_8));
        FinishedBlock finished = encoder.finishBlock();

        Optional<InternalRecord> found = DataBlockDecoder.searchInBlock(
                ByteBuffer.wrap(finished.blockBytes()),
                ByteKey.copyOf("k2".getBytes(StandardCharsets.UTF_8))
        );
        assertThat(found).isPresent();
        assertThat(found.get().sequence()).isEqualTo(2L);

        Optional<InternalRecord> notFound = DataBlockDecoder.searchInBlock(
                ByteBuffer.wrap(finished.blockBytes()),
                ByteKey.copyOf("k999".getBytes(StandardCharsets.UTF_8))
        );
        assertThat(notFound).isEmpty();
    }

    @Test
    @DisplayName("Fails with CORRUPTION on CRC mismatch")
    void testDecodeCorruptedCRC() {
        DataBlockEncoder encoder = new DataBlockEncoder();
        encoder.append(1L, RecordKind.PUT, "k".getBytes(StandardCharsets.UTF_8), "v".getBytes(StandardCharsets.UTF_8));
        byte[] block = encoder.finishBlock().blockBytes();

        // Invert bit in data payload
        block[10] ^= 0x01;

        assertThatThrownBy(() -> DataBlockDecoder.decode(block))
                .isInstanceOfSatisfying(StorageException.class, e -> {
                    assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION);
                    assertThat(e.getMessage()).contains("CRC32 mismatch");
                });
    }

    @Test
    @DisplayName("Fails with CORRUPTION on invalid usedBytes header")
    void testDecodeInvalidUsedBytes() {
        DataBlockEncoder encoder = new DataBlockEncoder();
        encoder.append(1L, RecordKind.PUT, "k".getBytes(StandardCharsets.UTF_8), "v".getBytes(StandardCharsets.UTF_8));
        byte[] block = encoder.finishBlock().blockBytes();

        // Corrupt usedBytes to 5000 (> 4092) and recalculate CRC
        ByteBuffer bb = ByteBuffer.wrap(block);
        bb.putInt(4, 5000);
        java.util.zip.CRC32 crc = new java.util.zip.CRC32();
        crc.update(block, 0, 4092);
        bb.putInt(4092, (int) crc.getValue());

        assertThatThrownBy(() -> DataBlockDecoder.decode(block))
                .isInstanceOfSatisfying(StorageException.class, e -> {
                    assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION);
                    assertThat(e.getMessage()).contains("Invalid usedBytes");
                });
    }

    @Test
    @DisplayName("Fails with CORRUPTION on unknown record flags")
    void testDecodeUnknownFlags() {
        DataBlockEncoder encoder = new DataBlockEncoder();
        encoder.append(1L, RecordKind.PUT, "k".getBytes(StandardCharsets.UTF_8), "v".getBytes(StandardCharsets.UTF_8));
        byte[] block = encoder.finishBlock().blockBytes();

        // Record flags is at offset 8 + 8 + 4 + 4 = 24
        block[24] = 0x05; // unknown flag
        java.util.zip.CRC32 crc = new java.util.zip.CRC32();
        crc.update(block, 0, 4092);
        ByteBuffer.wrap(block).putInt(4092, (int) crc.getValue());

        assertThatThrownBy(() -> DataBlockDecoder.decode(block))
                .isInstanceOfSatisfying(StorageException.class, e -> {
                    assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION);
                    assertThat(e.getMessage()).contains("Unknown record flags");
                });
    }

    @Test
    @DisplayName("Fails with CORRUPTION on truncated or non-4096 block buffers")
    void testDecodeTruncatedBuffer() {
        ByteBuffer buf = ByteBuffer.allocate(100);
        assertThatThrownBy(() -> DataBlockDecoder.decode(buf))
                .isInstanceOfSatisfying(StorageException.class, e -> {
                    assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION);
                    assertThat(e.getMessage()).contains("Insufficient bytes");
                });

        assertThatThrownBy(() -> DataBlockDecoder.decode(new byte[DataBlockEncoder.BLOCK_SIZE - 1]))
                .isInstanceOfSatisfying(StorageException.class, e -> {
                    assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION);
                    assertThat(e.getMessage()).contains("Invalid data block length");
                });
        assertThatThrownBy(() -> DataBlockDecoder.decode(new byte[DataBlockEncoder.BLOCK_SIZE + 1]))
                .isInstanceOfSatisfying(StorageException.class, e -> {
                    assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION);
                    assertThat(e.getMessage()).contains("Invalid data block length");
                });
    }

    @Test
    @DisplayName("DataBlockDecoder successfully decodes RANGE_DELETE records")
    void testDecodeRangeDelete() throws Exception {
        DataBlockEncoder encoder = new DataBlockEncoder();
        encoder.append(50L, RecordKind.RANGE_DELETE, "alpha".getBytes(StandardCharsets.UTF_8), "omega".getBytes(StandardCharsets.UTF_8));
        byte[] block = encoder.finishBlock().blockBytes();

        List<InternalRecord> records = DataBlockDecoder.decode(block);
        assertThat(records).hasSize(1);
        assertThat(records.getFirst()).isInstanceOf(InternalRecord.RangeDelete.class);
        InternalRecord.RangeDelete rd = (InternalRecord.RangeDelete) records.getFirst();
        assertThat(rd.sequence()).isEqualTo(50L);
        assertThat(rd.fromKey()).isEqualTo(ByteKey.copyOf("alpha".getBytes(StandardCharsets.UTF_8)));
        assertThat(rd.toKey()).isEqualTo(ByteKey.copyOf("omega".getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    @DisplayName("Validates recordCount OOM guard, exact usedBytes boundary, sequence sign, DELETE valLen, and RANGE_DELETE bounds")
    void testExactCorruptionBoundaries() throws Exception {
        DataBlockEncoder encoder = new DataBlockEncoder();
        encoder.append(0L, RecordKind.PUT, "k".getBytes(StandardCharsets.UTF_8), "v".getBytes(StandardCharsets.UTF_8));
        byte[] valid = encoder.finishBlock().blockBytes();
        assertThat(DataBlockDecoder.decode(valid).getFirst().sequence()).isZero();

        // 1. Huge recordCount & just-over usedBytes recordCount guard (2 records need >= 34 bytes; usedBytes=41 permits 2, usedBytes=40 rejects 2)
        byte[] hugeCount = valid.clone();
        recomputeBlockCrc(hugeCount, bb -> bb.putInt(0, Integer.MAX_VALUE));
        assertThatThrownBy(() -> DataBlockDecoder.decode(hugeCount))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));

        byte[] tightCountOverflow = valid.clone();
        recomputeBlockCrc(tightCountOverflow, bb -> {
            bb.putInt(0, 2);
            bb.putInt(4, 41); // 2 * 17 = 34 > 41 - 8 = 33
        });
        assertThatThrownBy(() -> DataBlockDecoder.decode(tightCountOverflow))
                .isInstanceOfSatisfying(StorageException.class, e -> {
                    assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION);
                    assertThat(e.getMessage()).contains("exceeds data block payload bounds");
                });

        // 2. Mismatched usedBytes (larger than actual parsed end) -> CORRUPTION
        byte[] badUsed = valid.clone();
        recomputeBlockCrc(badUsed, bb -> bb.putInt(4, 100));
        assertThatThrownBy(() -> DataBlockDecoder.decode(badUsed))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));

        // 3. Negative sequence -> CORRUPTION
        byte[] negSeq = valid.clone();
        recomputeBlockCrc(negSeq, bb -> bb.putLong(8, -1L));
        assertThatThrownBy(() -> DataBlockDecoder.decode(negSeq))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));

        // 4. DELETE with non-zero valLen at exact usedBytes == pos + keyLen (25 + 1 = 26):
        // passes bounds check only because DELETE ignores valLen, then hits explicit valLen != 0 guard
        DataBlockEncoder delEnc = new DataBlockEncoder();
        delEnc.append(1L, RecordKind.DELETE, "k".getBytes(StandardCharsets.UTF_8), null);
        byte[] badDel = delEnc.finishBlock().blockBytes();
        recomputeBlockCrc(badDel, bb -> bb.putInt(20, 3)); // usedBytes remains 26
        assertThatThrownBy(() -> DataBlockDecoder.decode(badDel))
                .isInstanceOfSatisfying(StorageException.class, e -> {
                    assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION);
                    assertThat(e.getMessage()).contains("Non-zero valLen");
                });

        // 5. RANGE_DELETE with inverted bounds (fromKey >= toKey) and exact boundary payload overflow
        DataBlockEncoder rdEnc = new DataBlockEncoder();
        rdEnc.append(1L, RecordKind.RANGE_DELETE, "a".getBytes(StandardCharsets.UTF_8), "z".getBytes(StandardCharsets.UTF_8));
        byte[] badRange = rdEnc.finishBlock().blockBytes();
        recomputeBlockCrc(badRange, bb -> bb.put(25, (byte) 'z')); // fromKey becomes "z" >= toKey "z"
        assertThatThrownBy(() -> DataBlockDecoder.decode(badRange))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));

        // RANGE_DELETE with valLen bumped by +1 exceeding usedBytes
        byte[] rdOverflow = rdEnc.finishBlock().blockBytes();
        recomputeBlockCrc(rdOverflow, bb -> bb.putInt(20, 2)); // pos(25) + key(1) + val(2) = 28 > usedBytes(27)
        assertThatThrownBy(() -> DataBlockDecoder.decode(rdOverflow))
                .isInstanceOfSatisfying(StorageException.class, e -> {
                    assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION);
                    assertThat(e.getMessage()).contains("exceeds usedBytes boundary");
                });

        // Record header truncated at index 1 when recordCount=2 and usedBytes=42 (header(8) + rec0(19) + 17 = 44 > 42)
        byte[] twoRecTrunc = valid.clone();
        recomputeBlockCrc(twoRecTrunc, bb -> {
            bb.putInt(0, 2);
            bb.putInt(4, 42); // passes 2 * 17 = 34 <= 42 - 8 = 34! Fails in loop at i=1: pos(27)+17=44 > 42
        });
        assertThatThrownBy(() -> DataBlockDecoder.decode(twoRecTrunc))
                .isInstanceOfSatisfying(StorageException.class, e -> {
                    assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION);
                    assertThat(e.getMessage()).contains("Truncated record header");
                });
    }

    private static void recomputeBlockCrc(byte[] block, java.util.function.Consumer<ByteBuffer> mutator) {
        ByteBuffer bb = ByteBuffer.wrap(block);
        mutator.accept(bb);
        java.util.zip.CRC32 crc = new java.util.zip.CRC32();
        crc.update(block, 0, DataBlockEncoder.BLOCK_DATA_PAYLOAD_LIMIT);
        bb.putInt(DataBlockEncoder.BLOCK_DATA_PAYLOAD_LIMIT, (int) crc.getValue());
    }

    @Test
    @DisplayName("Boundary conditions: zero-record block (usedBytes=8), max-packed block (usedBytes=4092), and exact length overflows")
    void testExactDataBlockBoundsAndZeroRecordEmptyBlock() throws Exception {
        // 1. Valid empty block: recordCount=0, usedBytes=8
        byte[] emptyBlock = new byte[DataBlockEncoder.BLOCK_SIZE];
        recomputeBlockCrc(emptyBlock, bb -> {
            bb.putInt(0, 0);
            bb.putInt(4, DataBlockEncoder.BLOCK_HEADER_SIZE);
        });
        assertThat(DataBlockDecoder.decode(emptyBlock)).isEmpty();

        // 2. recordCount == -1 -> CORRUPTION
        byte[] negCount = emptyBlock.clone();
        recomputeBlockCrc(negCount, bb -> bb.putInt(0, -1));
        assertThatThrownBy(() -> DataBlockDecoder.decode(negCount))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));

        // 3. usedBytes == 7 (< 8) -> CORRUPTION; usedBytes == 4093 (> 4092) -> CORRUPTION
        byte[] used7 = emptyBlock.clone();
        recomputeBlockCrc(used7, bb -> bb.putInt(4, 7));
        assertThatThrownBy(() -> DataBlockDecoder.decode(used7))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));

        byte[] used4093 = emptyBlock.clone();
        recomputeBlockCrc(used4093, bb -> bb.putInt(4, 4093));
        assertThatThrownBy(() -> DataBlockDecoder.decode(used4093))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));

        // 4. Max-packed block (usedBytes == 4092): 2 records (17+4+2000 = 2021) + (17+4+2042 = 2063) = 4084 payload + 8 header = 4092
        byte[] k1 = "k001".getBytes(StandardCharsets.UTF_8);
        byte[] v1 = new byte[2000];
        Arrays.fill(v1, (byte) 'M');
        byte[] k2 = "k002".getBytes(StandardCharsets.UTF_8);
        byte[] v2 = new byte[2042];
        Arrays.fill(v2, (byte) 'N');
        DataBlockEncoder maxEnc = new DataBlockEncoder();
        maxEnc.append(1L, RecordKind.PUT, k1, v1);
        maxEnc.append(2L, RecordKind.PUT, k2, v2);
        byte[] maxBlock = maxEnc.finishBlock().blockBytes();
        assertThat(ByteBuffer.wrap(maxBlock).getInt(4)).isEqualTo(4092);
        List<InternalRecord> decodedMax = DataBlockDecoder.decode(maxBlock);
        assertThat(decodedMax).hasSize(2);
        assertThat(decodedMax.getFirst().value()).hasSize(2000);
        assertThat(decodedMax.get(1).value()).hasSize(2042);

        // 5. Payload length +1 over usedBytes (4093 > 4092) and negative keyLen/valLen -> CORRUPTION
        byte[] badValLen = maxBlock.clone();
        recomputeBlockCrc(badValLen, bb -> bb.putInt(20, 2001)); // pushes total decoded bytes to 4093 > usedBytes(4092)
        assertThatThrownBy(() -> DataBlockDecoder.decode(badValLen))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));

        byte[] negKeyLen = maxBlock.clone();
        recomputeBlockCrc(negKeyLen, bb -> bb.putInt(16, -1));
        assertThatThrownBy(() -> DataBlockDecoder.decode(negKeyLen))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));

        byte[] negValLen = maxBlock.clone();
        recomputeBlockCrc(negValLen, bb -> bb.putInt(20, -1));
        assertThatThrownBy(() -> DataBlockDecoder.decode(negValLen))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));

        // 6. Truncated record header boundary: recordCount=1, usedBytes=24 (1*17 > 24-8)
        byte[] truncHdr = emptyBlock.clone();
        recomputeBlockCrc(truncHdr, bb -> {
            bb.putInt(0, 1);
            bb.putInt(4, 24);
        });
        assertThatThrownBy(() -> DataBlockDecoder.decode(truncHdr))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));
    }
}

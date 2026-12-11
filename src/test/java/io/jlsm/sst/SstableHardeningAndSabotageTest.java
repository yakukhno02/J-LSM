package io.jlsm.sst;

import io.jlsm.api.ErrorCode;
import io.jlsm.api.StorageException;
import io.jlsm.internal.io.ChannelIO;
import io.jlsm.internal.io.FaultInjectingStorage;
import io.jlsm.internal.io.StandardStorageIO;
import io.jlsm.internal.model.ByteKey;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RangeTombstone;
import io.jlsm.internal.model.RecordCursor;
import io.jlsm.internal.model.RecordKind;
import io.jlsm.manifest.TableMeta;
import io.jlsm.testutil.TestSupport;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.zip.CRC32;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SstableHardeningAndSabotageTest {

    @TempDir
    Path tempDir;

    @Test
    @DisplayName("Sabotage 23: manual golden SSTable with 156B Bloom + RangeTombstone validates independently and rejects any byte flip in Bloom block")
    void testManualGoldenSstBloom156AndSabotage23() throws Exception {
        byte[] golden = buildManualGoldenSst(77L);
        try (var fixtureStream = SstableHardeningAndSabotageTest.class.getResourceAsStream("/fixtures/sstable-bloom-range.bin")) {
            assertThat(fixtureStream).as("Golden resource /fixtures/sstable-bloom-range.bin must exist").isNotNull();
            assertThat(fixtureStream.readAllBytes()).isEqualTo(golden);
        }
        int bloomOffset = 32 + 4096;
        int bloomLength = 156;

        // 1. Parse and verify every byte and CRC32 using a completely independent raw parser
        parseAndAssertGoldenSstIndependently(golden, 77L, bloomOffset, bloomLength);

        // 2. Verify DefaultTableHandle reads the golden SSTable accurately
        StandardStorageIO io = new StandardStorageIO();
        Path sstPath = tempDir.resolve("000077.sst");
        Files.write(sstPath, golden);
        try (DefaultTableHandle handle = DefaultTableHandle.open(io, sstPath)) {
            assertThat(handle.id()).isEqualTo(77L);
            assertThat(handle.mightContain(TestSupport.byteKey("apple"))).isTrue();
            assertThat(handle.mightContain(TestSupport.byteKey("pear"))).isTrue();
            assertThat(handle.get(TestSupport.byteKey("apple")))
                    .contains(InternalRecord.put(TestSupport.byteKey("apple"), TestSupport.utf8("red"), 10L));
            assertThat(handle.get(TestSupport.byteKey("pear")))
                    .contains(InternalRecord.delete(TestSupport.byteKey("pear"), 30L));
            assertThat(handle.rangeTombstones())
                    .containsExactly(new RangeTombstone(TestSupport.byteKey("cherry"), TestSupport.byteKey("grape"), 20L));
        }

        // 3. Sabotage 23: flip bit across ALL 156 bytes of Bloom block -> must always throw CORRUPTION (never UNSUPPORTED_FORMAT / OOM)
        byte[] masks = new byte[]{0x01, (byte) 0x80};
        for (int relOffset = 0; relOffset < bloomLength; relOffset++) {
            for (byte mask : masks) {
                byte[] mutated = golden.clone();
                mutated[bloomOffset + relOffset] ^= mask;
                assertThatThrownBy(() -> DefaultTableHandle.open(inMemoryChannel(mutated), null))
                        .as("Bloom byte %d with mask 0x%02X must yield CORRUPTION", relOffset, mask & 0xFF)
                        .isInstanceOfSatisfying(StorageException.class,
                                e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));
            }
        }
    }

    @Test
    @DisplayName("Bugs 16 & 17: full .sst bit-flip sweep across all offsets with masks 0x01, 0x40, 0x80, 0xFF throws CORRUPTION")
    void testFullSstBitFlipSweep() {
        byte[] golden = buildManualGoldenSst(78L);
        byte[] masks = new byte[]{0x01, 0x40, (byte) 0x80, (byte) 0xFF};

        for (int offset = 0; offset < golden.length; offset++) {
            for (byte mask : masks) {
                byte[] mutated = golden.clone();
                mutated[offset] ^= mask;

                assertThatThrownBy(() -> {
                    try (DefaultTableHandle handle = DefaultTableHandle.open(inMemoryChannel(mutated), null)) {
                        handle.get(TestSupport.byteKey("apple"));
                        handle.get(TestSupport.byteKey("cherry"));
                        handle.get(TestSupport.byteKey("pear"));
                        handle.lastKey();
                        handle.rangeTombstones();
                        try (RecordCursor cursor = handle.scan(null, null)) {
                            while (cursor.advance()) {
                                cursor.current();
                            }
                        }
                    }
                })
                        .as("Bit flip at offset %d (mask 0x%02X) must raise StorageException(CORRUPTION)", offset, mask & 0xFF)
                        .isInstanceOfSatisfying(StorageException.class,
                                e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));
            }
        }
    }

    @Test
    @DisplayName("H16/17: DefaultTableHandle.open rejects signed/overflowing footer offsets and counts with CORRUPTION")
    void testOpenRejectsSignedAndOverflowingFooterBounds() {
        byte[] header = SSTableHeader.encode(1L);
        byte[] emptyIndex = SparseIndex.encode(List.of());

        // 1. Negative indexLength -> CORRUPTION (never IllegalArgumentException in ByteBuffer.allocate)
        byte[] negIdxLenFooter = rawFooter(32L, -8L, 0L, 0);
        byte[] negFile = concat(header, emptyIndex, negIdxLenFooter);
        assertThatThrownBy(() -> DefaultTableHandle.open(inMemoryChannel(negFile), null))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));

        // 2. Overflowing indexOffset + indexLength (wraparound long) -> CORRUPTION
        byte[] overflowFooter = new Footer(32L, Long.MAX_VALUE - 5L, 0L, 0, Footer.CURRENT_VERSION).encode();
        byte[] overflowFile = concat(header, emptyIndex, overflowFooter);
        assertThatThrownBy(() -> DefaultTableHandle.open(inMemoryChannel(overflowFile), null))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));

        // 3. Negative blockCount -> CORRUPTION
        byte[] negBlocksFooter = rawFooter(32L, emptyIndex.length, 0L, -1);
        byte[] negBlocksFile = concat(header, emptyIndex, negBlocksFooter);
        assertThatThrownBy(() -> DefaultTableHandle.open(inMemoryChannel(negBlocksFile), null))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));
    }

    @Test
    @DisplayName("Bug 13 / H13: scan(fromKey, ...) recovers earlier record when same key spans 4KB block boundary")
    void testScanDoesNotSkipSameKeyAcrossBlockBoundary() throws Exception {
        StandardStorageIO io = new StandardStorageIO();
        DefaultSSTableFlusher flusher = new DefaultSSTableFlusher(tempDir, io);

        // Block 0 holds small "a" + large RangeDelete("k_dup".."z"@10) near 4KB limit;
        // Block 1 begins with firstKey="k_dup" for Put("k_dup"@5).
        ByteKey kA = TestSupport.byteKey("a");
        ByteKey kDup = TestSupport.byteKey("k_dup");
        ByteKey kEnd = ByteKey.copyOf(("z" + "P".repeat(4030)).getBytes(StandardCharsets.UTF_8));
        List<InternalRecord> records = List.of(
                InternalRecord.put(kA, TestSupport.utf8("va"), 1L),
                InternalRecord.rangeDelete(kDup, kEnd, 10L),
                InternalRecord.put(kDup, TestSupport.utf8("v_old"), 5L)
        );

        TableMeta meta = flusher.build(501L, TestSupport.listCursor(records));
        try (DefaultTableHandle handle = DefaultTableHandle.open(io, flusher.sstPath(501L), meta)) {
            assertThat(handle.sparseIndex().blocks()).hasSize(2);
            assertThat(handle.sparseIndex().blocks().get(1).firstKey()).isEqualTo(kDup.bytes());

            // Both get() and scan(kDup, null) MUST start in Block 0 so RangeDelete@10 is not skipped
            Optional<InternalRecord> point = handle.get(kDup);
            assertThat(point).isPresent();
            assertThat(point.get().kind()).isEqualTo(RecordKind.RANGE_DELETE);
            assertThat(point.get().sequence()).isEqualTo(10L);

            List<InternalRecord> scanned = new ArrayList<>();
            try (RecordCursor cursor = handle.scan(kDup, null)) {
                while (cursor.advance()) {
                    scanned.add(cursor.current());
                }
            }
            assertThat(scanned).containsExactly(
                    InternalRecord.rangeDelete(kDup, kEnd, 10L),
                    InternalRecord.put(kDup, TestSupport.utf8("v_old"), 5L)
            );
        }
    }

    @Test
    @DisplayName("Bug 18 / H18a: flusher deletes promoted .sst if syncDirectory fails after atomicMove")
    void testFlusherDeletesPromotedSstWhenSyncDirectoryFails() throws Exception {
        FaultInjectingStorage storage = new FaultInjectingStorage(new StandardStorageIO());
        DefaultSSTableFlusher flusher = new DefaultSSTableFlusher(tempDir, storage);

        List<InternalRecord> records = List.of(
                InternalRecord.put(TestSupport.byteKey("k1"), TestSupport.utf8("v1"), 1L)
        );
        storage.failOnSyncDirectory(true);

        assertThatThrownBy(() -> flusher.build(90L, TestSupport.listCursor(records)))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.IO));

        assertThat(Files.exists(flusher.sstPath(90L))).isFalse();
        assertThat(Files.exists(flusher.tmpPath(90L))).isFalse();
    }

    @Test
    @DisplayName("Cluster E & H18: DefaultTableHandle separates idempotent owner close() from reader pins and handles close/get races safely")
    void testTableHandleOwnerVsReaderPinLifecycleAndConcurrency() throws Exception {
        StandardStorageIO io = new StandardStorageIO();
        DefaultSSTableFlusher flusher = new DefaultSSTableFlusher(tempDir, io);

        List<InternalRecord> records = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
            records.add(InternalRecord.put(TestSupport.byteKey(String.format("k-%03d", i)), TestSupport.utf8("val-" + i), i + 1L));
        }
        TableMeta meta = flusher.build(601L, TestSupport.listCursor(records));
        DefaultTableHandle handle = DefaultTableHandle.open(io, flusher.sstPath(601L), meta);

        // 1. Reader pin keeps handle alive across multiple idempotent owner close() calls
        handle.pin();
        handle.close();
        handle.close(); // second close MUST NOT decrement pin ref
        assertThat(handle.isClosed()).isFalse();
        assertThat(handle.get(TestSupport.byteKey("k-010"))).isPresent();

        // Unpin drops total references to 0 -> closed
        handle.unpin();
        assertThat(handle.isClosed()).isTrue();
        assertThatThrownBy(handle::pin).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(handle::unpin).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> handle.get(TestSupport.byteKey("k-010")))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CLOSED));
        assertThatThrownBy(() -> handle.scan(null, null))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CLOSED));
        assertThatThrownBy(handle::lastKey)
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CLOSED));
        assertThatThrownBy(handle::rangeTombstones)
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CLOSED));

        // 1b. Sabotage 16 / unpinTables semantics: pinned cursor completes read even after owner close() and disk unlink
        Path unlinkedPath = flusher.sstPath(602L);
        TableMeta unlinkedMeta = flusher.build(602L, TestSupport.listCursor(records));
        DefaultTableHandle obsoleteHandle = DefaultTableHandle.open(io, unlinkedPath, unlinkedMeta);
        try (RecordCursor pinnedCursor = obsoleteHandle.scan(null, null)) {
            obsoleteHandle.close(); // owner retired handle
            Files.deleteIfExists(unlinkedPath); // simulate obsolete cleanup while pinned reader is active
            assertThat(obsoleteHandle.isClosed()).isFalse();
            int count = 0;
            while (pinnedCursor.advance()) {
                count++;
            }
            assertThat(count).isEqualTo(64);
        }
        assertThat(obsoleteHandle.isClosed()).isTrue();

        // 2. Concurrency race: readers calling get() & scan() while owner closes handle
        for (int round = 0; round < 10; round++) {
            DefaultTableHandle raceHandle = DefaultTableHandle.open(io, flusher.sstPath(601L), meta);
            CountDownLatch start = new CountDownLatch(1);
            AtomicBoolean closeStarted = new AtomicBoolean(false);
            ExecutorService pool = Executors.newFixedThreadPool(3);
            try {
                Future<?> r1 = pool.submit(() -> {
                    start.await();
                    for (int i = 0; i < 40; i++) {
                        try {
                            raceHandle.get(TestSupport.byteKey(String.format("k-%03d", i)));
                        } catch (StorageException e) {
                            assertThat(e.code()).isEqualTo(ErrorCode.CLOSED);
                        }
                    }
                    return null;
                });
                Future<?> r2 = pool.submit(() -> {
                    start.await();
                    for (int i = 0; i < 20; i++) {
                        try (RecordCursor c = raceHandle.scan(null, null)) {
                            while (c.advance()) {
                                c.current();
                            }
                        } catch (StorageException e) {
                            assertThat(e.code()).isEqualTo(ErrorCode.CLOSED);
                        }
                    }
                    return null;
                });
                Future<?> closer = pool.submit(() -> {
                    start.await();
                    closeStarted.set(true);
                    raceHandle.close();
                    raceHandle.close();
                    return null;
                });
                start.countDown();
                r1.get(5, TimeUnit.SECONDS);
                r2.get(5, TimeUnit.SECONDS);
                closer.get(5, TimeUnit.SECONDS);
                assertThat(closeStarted.get()).isTrue();
                assertThat(raceHandle.isClosed()).isTrue();
            } finally {
                pool.shutdownNow();
            }
        }
    }

    private static byte[] buildManualGoldenSst(long fileId) {
        byte[] kApple = TestSupport.utf8("apple");
        byte[] vApple = TestSupport.utf8("red");
        byte[] kCherry = TestSupport.utf8("cherry");
        byte[] kGrape = TestSupport.utf8("grape");
        byte[] kPear = TestSupport.utf8("pear");

        // 1. Common Header (32B) with FLAG_RANGE_TOMBSTONES_KNOWN (0x01) | FLAG_HAS_RANGE_TOMBSTONES (0x02)
        ByteBuffer hdr = ByteBuffer.allocate(32).order(ByteOrder.BIG_ENDIAN);
        hdr.putInt(0x4A535354); // "JSST"
        hdr.putInt(1); // version
        hdr.putLong(fileId);
        hdr.putInt(4096);
        hdr.putInt(0x03); // both range tombstone flags set
        hdr.putInt(32);
        hdr.putInt(crc32(hdr.array(), 0, 28));

        // 2. Data Block 0 (4096B) with PUT, RANGE_DELETE, DELETE
        ByteBuffer blk = ByteBuffer.allocate(4096).order(ByteOrder.BIG_ENDIAN);
        blk.position(8);
        // Record 0: PUT("apple"@10, "red")
        blk.putLong(10L);
        blk.putInt(kApple.length);
        blk.putInt(vApple.length);
        blk.put((byte) 0x00);
        blk.put(kApple);
        blk.put(vApple);
        // Record 1: RANGE_DELETE("cherry".."grape"@20)
        blk.putLong(20L);
        blk.putInt(kCherry.length);
        blk.putInt(kGrape.length);
        blk.put((byte) 0x02);
        blk.put(kCherry);
        blk.put(kGrape);
        // Record 2: DELETE("pear"@30)
        blk.putLong(30L);
        blk.putInt(kPear.length);
        blk.putInt(0);
        blk.put((byte) 0x01);
        blk.put(kPear);

        int usedBytes = blk.position();
        blk.putInt(0, 3); // recordCount
        blk.putInt(4, usedBytes);
        blk.putInt(4092, crc32(blk.array(), 0, 4092));

        // 3. Hand-built 156-byte BloomFilter Block (24B header + 16*8B words + 4B CRC32 = 156B)
        int wordCount = 16;
        long[] words = new long[wordCount];
        long bitSize = wordCount * 64L;
        insertKeyIndependent(words, bitSize, kApple, 7);
        insertKeyIndependent(words, bitSize, kPear, 7);
        ByteBuffer bloom = ByteBuffer.allocate(156).order(ByteOrder.BIG_ENDIAN);
        bloom.putInt(0x4A424C4D); // "JBLM"
        bloom.putInt(1); // version
        bloom.putInt(7); // hashCount
        bloom.putInt(wordCount);
        bloom.putLong(2L); // insertedCount
        for (long w : words) {
            bloom.putLong(w);
        }
        bloom.putInt(crc32(bloom.array(), 0, 152));

        // 4. Sparse Index Block: 4 + (8 + 4 + 4 + 5) + 4 = 29B
        ByteBuffer idx = ByteBuffer.allocate(29).order(ByteOrder.BIG_ENDIAN);
        idx.putInt(1); // blockCount
        idx.putLong(32L); // blockOffset
        idx.putInt(4096); // blockSize
        idx.putInt(kApple.length);
        idx.put(kApple);
        idx.putInt(crc32(idx.array(), 0, 25));

        // 5. Footer (40B)
        long indexOffset = 32L + 4096L + 156L;
        ByteBuffer ftr = ByteBuffer.allocate(40).order(ByteOrder.BIG_ENDIAN);
        ftr.putLong(indexOffset);
        ftr.putLong(29L);
        ftr.putLong(3L); // totalRecordCount
        ftr.putInt(1); // blockCount
        ftr.putInt(1); // formatVersion
        ftr.putInt(0x4A4C534D); // "JLSM"
        ftr.putInt(crc32(ftr.array(), 0, 36));

        return concat(hdr.array(), blk.array(), bloom.array(), idx.array(), ftr.array());
    }

    private static void parseAndAssertGoldenSstIndependently(
            byte[] sst,
            long expectedFileId,
            int expectedBloomOffset,
            int expectedBloomLength
    ) {
        ByteBuffer bb = ByteBuffer.wrap(sst).order(ByteOrder.BIG_ENDIAN);
        // Header
        assertThat(bb.getInt(0)).isEqualTo(0x4A535354);
        assertThat(bb.getInt(4)).isEqualTo(1);
        assertThat(bb.getLong(8)).isEqualTo(expectedFileId);
        assertThat(bb.getInt(16)).isEqualTo(4096);
        assertThat(bb.getInt(20)).isEqualTo(0x03);
        assertThat(bb.getInt(24)).isEqualTo(32);
        assertThat(bb.getInt(28)).isEqualTo(crc32(sst, 0, 28));

        // Footer
        int footerPos = sst.length - 40;
        long idxOff = bb.getLong(footerPos);
        long idxLen = bb.getLong(footerPos + 8);
        assertThat(idxOff).isEqualTo(expectedBloomOffset + expectedBloomLength);
        assertThat(idxLen).isEqualTo(29L);
        assertThat(bb.getLong(footerPos + 16)).isEqualTo(3L);
        assertThat(bb.getInt(footerPos + 24)).isEqualTo(1);
        assertThat(bb.getInt(footerPos + 28)).isEqualTo(1);
        assertThat(bb.getInt(footerPos + 32)).isEqualTo(0x4A4C534D);
        assertThat(bb.getInt(footerPos + 36)).isEqualTo(crc32(sst, footerPos, 36));

        // Data Block 0
        assertThat(bb.getInt(32)).isEqualTo(3);
        assertThat(bb.getInt(32 + 4092)).isEqualTo(crc32(sst, 32, 4092));

        // Bloom 156B
        assertThat(bb.getInt(expectedBloomOffset)).isEqualTo(0x4A424C4D);
        assertThat(bb.getInt(expectedBloomOffset + 4)).isEqualTo(1);
        assertThat(bb.getInt(expectedBloomOffset + 8)).isEqualTo(7);
        assertThat(bb.getInt(expectedBloomOffset + 12)).isEqualTo(16);
        assertThat(bb.getLong(expectedBloomOffset + 16)).isEqualTo(2L);
        assertThat(bb.getInt(expectedBloomOffset + 152)).isEqualTo(crc32(sst, expectedBloomOffset, 152));

        // Sparse Index
        int idxStart = (int) idxOff;
        assertThat(bb.getInt(idxStart)).isEqualTo(1);
        assertThat(bb.getLong(idxStart + 4)).isEqualTo(32L);
        assertThat(bb.getInt(idxStart + 12)).isEqualTo(4096);
        assertThat(bb.getInt(idxStart + 16)).isEqualTo(5);
        assertThat(bb.getInt(idxStart + 25)).isEqualTo(crc32(sst, idxStart, 25));
    }

    private static void insertKeyIndependent(long[] words, long bitSize, byte[] keyBytes, int k) {
        long h1 = mixHash64(keyBytes, 0x9747B28C452821E6L);
        long h2 = mixHash64(keyBytes, 0xC6A4A7935BD1E995L);
        if (h2 == 0L) {
            h2 = 0x9E3779B97F4A7C15L;
        }
        for (int i = 0; i < k; i++) {
            long combined = h1 + (i * h2) + ((long) i * i);
            long bitIndex = Long.remainderUnsigned(combined, bitSize);
            words[(int) (bitIndex >>> 6)] |= (1L << (bitIndex & 63L));
        }
    }

    private static long mixHash64(byte[] data, long seed) {
        final long c1 = 0x87C37B91114253D5L;
        final long c2 = 0x4CF5AD432745937FL;
        long h = seed ^ (data.length * c1);
        int nblocks = data.length >>> 3;
        for (int i = 0; i < nblocks; i++) {
            long k = ByteBuffer.wrap(data, i << 3, 8).order(ByteOrder.LITTLE_ENDIAN).getLong();
            k *= c1;
            k = Long.rotateLeft(k, 31);
            k *= c2;
            h ^= k;
            h = Long.rotateLeft(h, 27);
            h = h * 5L + 0x52DCE729L;
        }
        long tail = 0L;
        int tailStart = nblocks << 3;
        for (int i = 0; i < (data.length & 7); i++) {
            tail ^= ((long) data[tailStart + i] & 0xFFL) << (8 * i);
        }
        if ((data.length & 7) != 0) {
            tail *= c1;
            tail = Long.rotateLeft(tail, 31);
            tail *= c2;
            h ^= tail;
        }
        h ^= data.length;
        h ^= h >>> 33;
        h *= 0xFF51AFD7ED558CCDL;
        h ^= h >>> 33;
        h *= 0xC4CEB9FE1A85EC53L;
        h ^= h >>> 33;
        return h;
    }

    private static byte[] rawFooter(long indexOffset, long indexLength, long totalRecords, int blockCount) {
        ByteBuffer ftr = ByteBuffer.allocate(40).order(ByteOrder.BIG_ENDIAN);
        ftr.putLong(indexOffset);
        ftr.putLong(indexLength);
        ftr.putLong(totalRecords);
        ftr.putInt(blockCount);
        ftr.putInt(1);
        ftr.putInt(0x4A4C534D);
        ftr.putInt(crc32(ftr.array(), 0, 36));
        return ftr.array();
    }

    private static int crc32(byte[] data, int offset, int length) {
        CRC32 crc = new CRC32();
        crc.update(data, offset, length);
        return (int) crc.getValue();
    }

    private static byte[] concat(byte[]... parts) {
        int total = 0;
        for (byte[] p : parts) {
            total += p.length;
        }
        byte[] out = new byte[total];
        int pos = 0;
        for (byte[] p : parts) {
            System.arraycopy(p, 0, out, pos, p.length);
            pos += p.length;
        }
        return out;
    }

    private static ChannelIO inMemoryChannel(byte[] bytes) {
        return new ChannelIO() {
            @Override
            public int read(ByteBuffer dst, long position) {
                if (position < 0 || position >= bytes.length) {
                    return -1;
                }
                int n = Math.min(dst.remaining(), bytes.length - (int) position);
                dst.put(bytes, (int) position, n);
                return n;
            }

            @Override public int write(ByteBuffer src, long position) { return 0; }
            @Override public long size() { return bytes.length; }
            @Override public void truncate(long size) {}
            @Override public void force(boolean metaData) {}
            @Override public void close() {}
        };
    }
}

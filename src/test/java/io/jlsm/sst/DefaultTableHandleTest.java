package io.jlsm.sst;

import io.jlsm.api.ErrorCode;
import io.jlsm.api.StorageException;
import io.jlsm.internal.io.StandardStorageIO;
import io.jlsm.internal.model.ByteKey;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RangeTombstone;
import io.jlsm.internal.model.RecordCursor;
import io.jlsm.internal.model.RecordKind;
import io.jlsm.manifest.TableMeta;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DefaultTableHandleTest {

    @TempDir
    Path tempDir;

    private StandardStorageIO storageIO;
    private DefaultSSTableFlusher flusher;

    @BeforeEach
    void setUp() {
        storageIO = new StandardStorageIO();
        flusher = new DefaultSSTableFlusher(tempDir, storageIO);
    }

    private static InternalRecord put(String key, String val, long seq) {
        return InternalRecord.of(
                ByteKey.copyOf(key.getBytes(StandardCharsets.UTF_8)),
                val.getBytes(StandardCharsets.UTF_8),
                RecordKind.PUT,
                seq
        );
    }

    private static InternalRecord del(String key, long seq) {
        return InternalRecord.of(
                ByteKey.copyOf(key.getBytes(StandardCharsets.UTF_8)),
                null,
                RecordKind.DELETE,
                seq
        );
    }

    private static ByteKey key(String str) {
        return ByteKey.copyOf(str.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    @DisplayName("Covers default interface methods on TableHandle and SSTableFlusher")
    void testInterfaceDefaultMethods() throws Exception {
        TableHandle minimal = new TableHandle() {
            @Override public long id() { return 1L; }
            @Override public long minSequence() { return 0L; }
            @Override public long maxSequence() { return 0L; }
            @Override public long recordCount() { return 0L; }
            @Override public long fileSize() { return 0L; }
            @Override public void pin() {}
            @Override public void unpin() {}
            @Override public boolean isClosed() { return false; }
            @Override public Optional<InternalRecord> get(ByteKey key) { return Optional.empty(); }
            @Override public RecordCursor scan(ByteKey fromKey, ByteKey toKey) { return new ListCursor(List.of()); }
            @Override public List<RangeTombstone> rangeTombstones() { return List.of(); }
            @Override public void close() {}
        };
        assertThat(minimal.fileSize()).isZero();
        assertThat(minimal.mightContain(ByteKey.copyOf("a".getBytes(StandardCharsets.UTF_8)))).isTrue();
        assertThat(minimal.firstKey()).isEmpty();
        assertThat(minimal.lastKey()).isEmpty();
        assertThat(minimal.rangeTombstones()).isEmpty();

        SSTableFlusher noopFlusher = (fileId, entries) -> null;
        noopFlusher.deleteTableIfExists(99L);

        // Without bloom filter enabled -> mightContain() always returns true; pin/unpin closes channel on last unpin
        DefaultSSTableFlusher noBloomFlusher = new DefaultSSTableFlusher(tempDir, storageIO, false);
        TableMeta noBloomMeta = noBloomFlusher.build(98L, new ListCursor(List.of(put("k1", "v1", 1L))));
        java.util.concurrent.atomic.AtomicBoolean chClosed = new java.util.concurrent.atomic.AtomicBoolean(false);
        io.jlsm.internal.io.ChannelIO realNoBloom = storageIO.openRead(noBloomFlusher.sstPath(98L));
        io.jlsm.internal.io.ChannelIO wrapped = new io.jlsm.internal.io.ChannelIO() {
            @Override public int read(java.nio.ByteBuffer d, long p) throws java.io.IOException { return realNoBloom.read(d, p); }
            @Override public int write(java.nio.ByteBuffer s, long p) throws java.io.IOException { return realNoBloom.write(s, p); }
            @Override public long size() throws java.io.IOException { return realNoBloom.size(); }
            @Override public void truncate(long s) throws java.io.IOException { realNoBloom.truncate(s); }
            @Override public void force(boolean m) throws java.io.IOException { realNoBloom.force(m); }
            @Override public void close() throws java.io.IOException { chClosed.set(true); realNoBloom.close(); }
        };
        DefaultTableHandle hNoBloom = DefaultTableHandle.open(wrapped, noBloomMeta);
        assertThat(hNoBloom.mightContain(ByteKey.copyOf("absent".getBytes(StandardCharsets.UTF_8)))).isTrue();
        hNoBloom.pin();
        hNoBloom.close();
        assertThat(hNoBloom.isClosed()).isFalse();
        assertThat(chClosed.get()).isFalse(); // pinned: channel stays open
        hNoBloom.unpin();
        assertThat(hNoBloom.isClosed()).isTrue();
        assertThat(chClosed.get()).isTrue(); // refCount == 0: closes channel
        assertThatThrownBy(() -> hNoBloom.get(ByteKey.copyOf("k1".getBytes(StandardCharsets.UTF_8))))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CLOSED));
    }

    @Test
    @DisplayName("Fixes: lastKey and rangeTombstones propagate errors cleanly without swallowing or caching partials")
    void testLastKeyAndRangeTombstonesErrorPropagationAndOpenBounds() throws Exception {
        ByteKey kA = ByteKey.copyOf("a".getBytes(StandardCharsets.UTF_8));
        ByteKey kC = ByteKey.copyOf("c".getBytes(StandardCharsets.UTF_8));
        ByteKey kE = ByteKey.copyOf("e".getBytes(StandardCharsets.UTF_8));
        ByteKey kZ = ByteKey.copyOf("z".getBytes(StandardCharsets.UTF_8));

        // 1. Empty SSTable: meta==null -> [0, 0] bounds, lastKey() empty, rangeTombstones() empty
        TableMeta emptyMeta = flusher.build(101L, new ListCursor(List.of()));
        Path emptyPath = flusher.sstPath(101L);
        try (DefaultTableHandle emptyStandalone = DefaultTableHandle.open(storageIO, emptyPath)) {
            assertThat(emptyStandalone.minSequence()).isZero();
            assertThat(emptyStandalone.maxSequence()).isZero();
            assertThat(emptyStandalone.lastKey()).isEmpty();
            assertThat(emptyStandalone.rangeTombstones()).isEmpty();
            assertThat(emptyStandalone.get(kA)).isEmpty();
            try (RecordCursor c = emptyStandalone.scan(null, null)) {
                assertThat(c.advance()).isFalse();
            }
        }

        // Non-empty 3-arg open rejects null meta, while 2-arg uses [0, Long.MAX_VALUE]
        TableMeta nonEmptyMeta = flusher.build(102L, new ListCursor(List.of(put("b", "v", 10L))));
        Path nonEmptyPath = flusher.sstPath(102L);
        assertThatThrownBy(() -> DefaultTableHandle.open(storageIO, nonEmptyPath, null))
                .isInstanceOf(NullPointerException.class);
        try (DefaultTableHandle nonEmptyStandalone = DefaultTableHandle.open(storageIO, nonEmptyPath)) {
            assertThat(nonEmptyStandalone.minSequence()).isZero();
            assertThat(nonEmptyStandalone.maxSequence()).isEqualTo(Long.MAX_VALUE);
        }

        // 2. Multi-block SSTable with RangeDelete: transient IOException must NOT cache partial tombstones
        List<InternalRecord> records = new ArrayList<>();
        records.add(InternalRecord.rangeDelete(kA, kC, 1L));
        for (int i = 0; i < 120; i++) {
            records.add(put(String.format("m-%04d", i), "payload-val-" + i, i + 2L));
        }
        records.add(InternalRecord.rangeDelete(kE, kZ, 200L));
        records.sort(java.util.Comparator.comparing(InternalRecord::key));

        TableMeta rangeMeta = flusher.build(103L, new ListCursor(records));
        Path rangePath = flusher.sstPath(103L);
        io.jlsm.internal.io.ChannelIO realCh = storageIO.openRead(rangePath);
        java.util.concurrent.atomic.AtomicInteger dataReads = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicBoolean failSecondBlockRead = new java.util.concurrent.atomic.AtomicBoolean(true);
        java.util.concurrent.atomic.AtomicBoolean failAllDataReads = new java.util.concurrent.atomic.AtomicBoolean(false);
        io.jlsm.internal.io.ChannelIO flakyCh = new io.jlsm.internal.io.ChannelIO() {
            @Override
            public int read(java.nio.ByteBuffer dst, long position) throws java.io.IOException {
                if (dst.remaining() == DataBlockEncoder.BLOCK_SIZE) {
                    if (failAllDataReads.get()) {
                        throw new java.io.IOException("simulated disk read failure");
                    }
                    if (failSecondBlockRead.get() && dataReads.incrementAndGet() == 2) {
                        throw new java.io.IOException("transient block 2 failure");
                    }
                }
                return realCh.read(dst, position);
            }
            @Override public int write(java.nio.ByteBuffer src, long position) throws java.io.IOException { return realCh.write(src, position); }
            @Override public long size() throws java.io.IOException { return realCh.size(); }
            @Override public void truncate(long size) throws java.io.IOException { realCh.truncate(size); }
            @Override public void force(boolean metaData) throws java.io.IOException { realCh.force(metaData); }
            @Override public void close() throws java.io.IOException { realCh.close(); }
        };

        try (DefaultTableHandle h = DefaultTableHandle.open(flakyCh, rangeMeta)) {
            assertThatThrownBy(h::rangeTombstones)
                    .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.IO));

            // Clear transient error and retry: must return ALL 2 range tombstones (not an incomplete cached list)
            failSecondBlockRead.set(false);
            List<io.jlsm.internal.model.RangeTombstone> tombstones = h.rangeTombstones();
            assertThat(tombstones).hasSize(2);
            assertThat(h.rangeTombstones()).isSameAs(tombstones).hasSize(2);

            // Check lastKey() propagates IOException and caches once read succeeds
            failAllDataReads.set(true);
            assertThatThrownBy(h::lastKey)
                    .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.IO));
            assertThatThrownBy(() -> h.get(kE))
                    .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.IO));
            try (RecordCursor scanCur = h.scan(null, null)) {
                assertThatThrownBy(scanCur::advance)
                        .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.IO));
            }

            failAllDataReads.set(false);
            assertThat(h.lastKey()).isPresent();
            assertThat(h.lastKey()).isPresent(); // cached hit
        }

        // 3. Corrupted last data block CRC: both lastKey() and rangeTombstones() throw CORRUPTION (no fallback!)
        Path corruptPath = tempDir.resolve("000104.sst");
        java.nio.file.Files.copy(rangePath, corruptPath);
        try (io.jlsm.internal.io.ChannelIO rw = storageIO.openReadWrite(corruptPath)) {
            // Corrupt CRC byte at end of last data block (right before bloom/index)
            Footer f = DefaultTableHandle.open(storageIO, corruptPath, rangeMeta).footer();
            long lastBlockCrcPos = SSTableHeader.HEADER_SIZE + (long) f.blockCount() * DataBlockEncoder.BLOCK_SIZE - 1L;
            java.nio.ByteBuffer b = java.nio.ByteBuffer.allocate(1);
            rw.read(b, lastBlockCrcPos);
            b.put(0, (byte) (b.get(0) ^ 0xFF));
            b.flip();
            rw.write(b, lastBlockCrcPos);
        }
        try (DefaultTableHandle corrupted = DefaultTableHandle.open(storageIO, corruptPath, rangeMeta)) {
            assertThatThrownBy(corrupted::lastKey)
                    .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));
            assertThatThrownBy(corrupted::rangeTombstones)
                    .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));
        }

        // Zero-record block corruption on lastKey()
        byte[] emptyBlockFile = buildSyntheticSstable(1, 0, SSTableHeader.HEADER_SIZE + 4096L, 0L);
        byte[] zeroRecordBlock = new byte[DataBlockEncoder.BLOCK_SIZE];
        java.nio.ByteBuffer zb = java.nio.ByteBuffer.wrap(zeroRecordBlock).order(java.nio.ByteOrder.BIG_ENDIAN);
        zb.putInt(0, 0);
        zb.putInt(4, DataBlockEncoder.BLOCK_HEADER_SIZE);
        java.util.zip.CRC32 blockCrc = new java.util.zip.CRC32();
        blockCrc.update(zeroRecordBlock, 0, DataBlockEncoder.BLOCK_DATA_PAYLOAD_LIMIT);
        zb.putInt(DataBlockEncoder.BLOCK_DATA_PAYLOAD_LIMIT, (int) blockCrc.getValue());
        System.arraycopy(zeroRecordBlock, 0, emptyBlockFile, SSTableHeader.HEADER_SIZE, DataBlockEncoder.BLOCK_SIZE);
        try (DefaultTableHandle zeroBlockHandle = DefaultTableHandle.open(byteChannel(emptyBlockFile, emptyBlockFile.length, false), null)) {
            assertThatThrownBy(zeroBlockHandle::lastKey)
                    .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));
        }
    }

    @Test
    @DisplayName("Validates open() corruption guards, cursor lifecycle errors, and edge scans")
    void testOpenCorruptionAndCursorLifecycle() throws Exception {
        // channel.size() throws IOException
        assertThatThrownBy(() -> DefaultTableHandle.open(byteChannel(new byte[100], 100L, true), null))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.IO));

        // Invalid footer index bounds (indexOffset < dataEndOffset and indexOffset + len > size - 40)
        byte[] badIdxLow = buildSyntheticSstableWithIndex(2, 16L, 8L, 0);
        assertThatThrownBy(() -> DefaultTableHandle.open(byteChannel(badIdxLow, badIdxLow.length, false), null))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));

        byte[] badIdxHigh = buildSyntheticSstableWithIndex(0, SSTableHeader.HEADER_SIZE, 100L, 0);
        assertThatThrownBy(() -> DefaultTableHandle.open(byteChannel(badIdxHigh, badIdxHigh.length, false), null))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));

        // Block count mismatch between footer and sparse index
        byte[] badBlockCount = buildSyntheticSstable(1, 1, SSTableHeader.HEADER_SIZE + 4096L, 0L);
        assertThatThrownBy(() -> DefaultTableHandle.open(byteChannel(badBlockCount, badBlockCount.length, false), null))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));

        // Bloom length > Integer.MAX_VALUE guard
        long fakeSize = SSTableHeader.HEADER_SIZE + (long) Integer.MAX_VALUE + 256L;
        io.jlsm.internal.io.ChannelIO hugeBloomCh = new io.jlsm.internal.io.ChannelIO() {
            final byte[] hdr = SSTableHeader.encode(1L);
            final byte[] idx = SparseIndex.encode(List.of());
            final byte[] ftr = new Footer(fakeSize - Footer.FOOTER_SIZE - idx.length, idx.length, 0L, 0, Footer.CURRENT_VERSION).encode();
            @Override public int read(java.nio.ByteBuffer dst, long pos) {
                if (pos == 0L) {
                    dst.put(hdr, 0, Math.min(hdr.length, dst.remaining()));
                    return hdr.length;
                }
                if (pos >= fakeSize - Footer.FOOTER_SIZE) {
                    dst.put(ftr, 0, Math.min(ftr.length, dst.remaining()));
                    return ftr.length;
                }
                return -1;
            }
            @Override public int write(java.nio.ByteBuffer src, long position) { return 0; }
            @Override public long size() { return fakeSize; }
            @Override public void truncate(long size) {}
            @Override public void force(boolean metaData) {}
            @Override public void close() {}
        };
        assertThatThrownBy(() -> DefaultTableHandle.open(hugeBloomCh, null))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION));

        // Cursor edge cases: inverted bounds, key < firstKey, current before/after EOF, double close, closed errors
        TableMeta meta = flusher.build(105L, new ListCursor(List.of(put("b", "2", 1L), put("d", "4", 2L))));
        try (DefaultTableHandle handle = DefaultTableHandle.open(storageIO, flusher.sstPath(105L), meta)) {
            assertThat(handle.get(ByteKey.copyOf("a".getBytes(StandardCharsets.UTF_8)))).isEmpty();

            // Inverted scan range [d, b) -> immediately empty
            try (RecordCursor inverted = handle.scan(
                    ByteKey.copyOf("d".getBytes(StandardCharsets.UTF_8)),
                    ByteKey.copyOf("b".getBytes(StandardCharsets.UTF_8)))) {
                assertThat(inverted.advance()).isFalse();
            }

            // Full scan lifecycle
            RecordCursor cur = handle.scan(
                    ByteKey.copyOf("a".getBytes(StandardCharsets.UTF_8)),
                    ByteKey.copyOf("c".getBytes(StandardCharsets.UTF_8)));
            assertThatThrownBy(cur::current).isInstanceOf(IllegalStateException.class);
            assertThat(cur.advance()).isTrue();
            assertThat(cur.current().key()).isEqualTo(ByteKey.copyOf("b".getBytes(StandardCharsets.UTF_8)));
            assertThat(cur.advance()).isFalse();
            assertThatThrownBy(cur::current).isInstanceOf(IllegalStateException.class);
            cur.close();
            cur.close(); // idempotent
            assertThatThrownBy(cur::advance).isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CLOSED));
            assertThatThrownBy(cur::current).isInstanceOf(IllegalStateException.class);
        }
    }

    private static byte[] buildSyntheticSstable(int footerBlocks, int actualIndexBlocks, long indexOffset, long totalRecords) {
        List<BlockMeta> metas = new ArrayList<>();
        for (int i = 0; i < actualIndexBlocks; i++) {
            metas.add(new BlockMeta(SSTableHeader.HEADER_SIZE + (long) i * DataBlockEncoder.BLOCK_SIZE, DataBlockEncoder.BLOCK_SIZE, new byte[]{'a'}));
        }
        if (footerBlocks == 1 && actualIndexBlocks == 0) {
            metas.add(new BlockMeta(SSTableHeader.HEADER_SIZE, DataBlockEncoder.BLOCK_SIZE, new byte[]{'a'}));
        }
        byte[] hdr = SSTableHeader.encode(1L);
        byte[] idx = (footerBlocks == 1 && actualIndexBlocks == 0)
                ? SparseIndex.encode(metas)
                : SparseIndex.encode(List.of());
        byte[] ftr = new Footer(indexOffset, idx.length, totalRecords, footerBlocks, Footer.CURRENT_VERSION).encode();
        int totalLen = (int) (indexOffset + idx.length + Footer.FOOTER_SIZE);
        byte[] full = new byte[totalLen];
        System.arraycopy(hdr, 0, full, 0, hdr.length);
        System.arraycopy(idx, 0, full, (int) indexOffset, idx.length);
        System.arraycopy(ftr, 0, full, totalLen - Footer.FOOTER_SIZE, ftr.length);
        return full;
    }

    private static byte[] buildSyntheticSstableWithIndex(int footerBlocks, long indexOffset, long indexLength, int dummy) {
        byte[] hdr = SSTableHeader.encode(1L);
        byte[] ftr = new Footer(indexOffset, indexLength, 0L, footerBlocks, Footer.CURRENT_VERSION).encode();
        int totalLen = SSTableHeader.HEADER_SIZE + (footerBlocks * DataBlockEncoder.BLOCK_SIZE) + 16 + Footer.FOOTER_SIZE;
        byte[] full = new byte[totalLen];
        System.arraycopy(hdr, 0, full, 0, hdr.length);
        System.arraycopy(ftr, 0, full, totalLen - Footer.FOOTER_SIZE, ftr.length);
        return full;
    }

    private static io.jlsm.internal.io.ChannelIO byteChannel(byte[] data, long reportedSize, boolean failSize) {
        return new io.jlsm.internal.io.ChannelIO() {
            @Override public int read(java.nio.ByteBuffer dst, long position) {
                if (position < 0 || position >= data.length) {
                    return -1;
                }
                int n = Math.min(dst.remaining(), data.length - (int) position);
                dst.put(data, (int) position, n);
                return n;
            }
            @Override public int write(java.nio.ByteBuffer src, long position) { return 0; }
            @Override public long size() throws java.io.IOException {
                if (failSize) throw new java.io.IOException("size failure");
                return reportedSize;
            }
            @Override public void truncate(long size) {}
            @Override public void force(boolean metaData) {}
            @Override public void close() {}
        };
    }

    @Test
    @DisplayName("Opens fixture sstable-minimal.bin and performs successful point lookups")
    void testOpenFixtureAndPointLookup() throws Exception {
        Path fixturePath = tempDir.resolve("000001.sst");
        try (InputStream in = getClass().getResourceAsStream("/fixtures/sstable-minimal.bin")) {
            assertThat(in).isNotNull();
            Files.copy(in, fixturePath);
        }

        try (DefaultTableHandle handle = DefaultTableHandle.open(storageIO, fixturePath)) {
            assertThat(handle.id()).isEqualTo(1L);
            assertThat(handle.recordCount()).isEqualTo(2L);
            assertThat(handle.fileSize()).isEqualTo(4196L);

            // Point lookup "key1" -> PUT "value1" @ 1
            Optional<InternalRecord> r1 = handle.get(key("key1"));
            assertThat(r1).isPresent();
            assertThat(r1.get().kind()).isEqualTo(RecordKind.PUT);
            assertThat(r1.get().value()).isEqualTo("value1".getBytes(StandardCharsets.UTF_8));
            assertThat(r1.get().sequence()).isEqualTo(1L);

            // Point lookup "key2" -> DELETE @ 2
            Optional<InternalRecord> r2 = handle.get(key("key2"));
            assertThat(r2).isPresent();
            assertThat(r2.get().kind()).isEqualTo(RecordKind.DELETE);
            assertThat(r2.get().sequence()).isEqualTo(2L);

            // Point lookup non-existent keys
            assertThat(handle.get(key("key0"))).isEmpty(); // before first key
            assertThat(handle.get(key("key15"))).isEmpty(); // between keys
            assertThat(handle.get(key("key3"))).isEmpty(); // after last key
        }
    }

    @Test
    @DisplayName("Point lookup and range scan across multi-block SSTable")
    void testMultiBlockLookupsAndScan() throws Exception {
        List<InternalRecord> records = new ArrayList<>();
        for (int i = 0; i < 200; i++) {
            records.add(put(String.format("k-%04d", i), String.format("val-%04d", i), 1000L + i));
        }

        TableMeta meta = flusher.build(10L, new ListCursor(records));

        try (DefaultTableHandle handle = DefaultTableHandle.open(storageIO, flusher.sstPath(10L), meta)) {
            assertThat(handle.id()).isEqualTo(10L);
            assertThat(handle.minSequence()).isEqualTo(1000L);
            assertThat(handle.maxSequence()).isEqualTo(1199L);
            assertThat(handle.recordCount()).isEqualTo(200L);

            // Point lookups
            Optional<InternalRecord> hit = handle.get(key("k-0050"));
            assertThat(hit).isPresent();
            assertThat(hit.get().sequence()).isEqualTo(1050L);

            assertThat(handle.get(key("k-9999"))).isEmpty();
            assertThat(handle.get(key("a-0000"))).isEmpty();

            // Range scan [k-0050, k-0055)
            try (RecordCursor cursor = handle.scan(key("k-0050"), key("k-0055"))) {
                List<String> foundKeys = new ArrayList<>();
                while (cursor.advance()) {
                    foundKeys.add(new String(cursor.current().key().bytes(), StandardCharsets.UTF_8));
                }
                assertThat(foundKeys).containsExactly(
                        "k-0050", "k-0051", "k-0052", "k-0053", "k-0054"
                );
            }

            // Prefix scan up to k-0003
            try (RecordCursor cursor = handle.scan(null, key("k-0003"))) {
                List<String> foundKeys = new ArrayList<>();
                while (cursor.advance()) {
                    foundKeys.add(new String(cursor.current().key().bytes(), StandardCharsets.UTF_8));
                }
                assertThat(foundKeys).containsExactly("k-0000", "k-0001", "k-0002");
            }

            // Suffix scan from k-0197 to end
            try (RecordCursor cursor = handle.scan(key("k-0197"), null)) {
                List<String> foundKeys = new ArrayList<>();
                while (cursor.advance()) {
                    foundKeys.add(new String(cursor.current().key().bytes(), StandardCharsets.UTF_8));
                }
                assertThat(foundKeys).containsExactly("k-0197", "k-0198", "k-0199");
            }
        }
    }

    @Test
    @DisplayName("Pinning refCount keeps handle open while cursor is active")
    void testPinningKeepsHandleOpen() throws Exception {
        TableMeta meta = flusher.build(20L, new ListCursor(List.of(put("a", "1", 1L))));
        DefaultTableHandle handle = DefaultTableHandle.open(storageIO, flusher.sstPath(20L), meta);

        RecordCursor cursor = handle.scan(null, null);

        // Close table handle: refCount was 2 (handle + cursor), now 1. Channel should still be open!
        handle.close();
        assertThat(handle.isClosed()).isFalse();

        assertThat(cursor.advance()).isTrue();
        assertThat(cursor.current().key()).isEqualTo(key("a"));

        // Now close cursor: refCount drops to 0 and closes channel.
        cursor.close();
        assertThat(handle.isClosed()).isTrue();

        assertThatThrownBy(() -> handle.get(key("a")))
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CLOSED));
    }

    @Test
    @DisplayName("Open fails with CORRUPTION when SSTable file is truncated")
    void testOpenTruncatedFile() throws Exception {
        Path badPath = tempDir.resolve("bad.sst");
        Files.write(badPath, new byte[50]); // less than 72 bytes

        assertThatThrownBy(() -> DefaultTableHandle.open(storageIO, badPath))
                .isInstanceOfSatisfying(StorageException.class, e -> {
                    assertThat(e.code()).isEqualTo(ErrorCode.CORRUPTION);
                    assertThat(e.getMessage()).contains("smaller than required");
                });
    }

    @Test
    @DisplayName("Accessors header(), footer(), sparseIndex(), and mightContain() return expected metadata")
    void testAccessorsAndDefaultTableHandleMethods() throws Exception {
        TableMeta meta = flusher.build(30L, new ListCursor(List.of(put("k1", "v1", 5L))));
        try (DefaultTableHandle handle = DefaultTableHandle.open(storageIO, flusher.sstPath(30L), meta)) {
            assertThat(handle.header()).isNotNull();
            assertThat(handle.header().fileId()).isEqualTo(30L);
            assertThat(handle.footer()).isNotNull();
            assertThat(handle.footer().totalRecordCount()).isEqualTo(1L);
            assertThat(handle.sparseIndex()).isNotNull();
            assertThat(handle.sparseIndex().blocks()).hasSize(1);
            assertThat(handle.mightContain(key("k1"))).isTrue();
            assertThat(handle.channel()).isNotNull();
        }
    }

    @Test
    @DisplayName("Resolves Put + RangeDelete sharing the same key even across a 4KB block boundary")
    void testPointLookupSameKeySpanningBlockBoundary() throws Exception {
        String huge = "V".repeat(4050);
        // Put("k_dup"@10) fills block 0 (8 + 17 + 5 + 4050 = 4080 <= 4092B); RangeDelete("k_dup".."z"@5) overflows into block 1 whose firstKey is "k_dup"
        TableMeta meta = flusher.build(31L, new ListCursor(List.of(
                put("k_dup", huge, 10L),
                InternalRecord.rangeDelete(key("k_dup"), key("z"), 5L)
        )));

        try (DefaultTableHandle handle = DefaultTableHandle.open(storageIO, flusher.sstPath(31L), meta)) {
            assertThat(handle.sparseIndex().blocks()).hasSize(2);
            Optional<InternalRecord> found = handle.get(key("k_dup"));
            assertThat(found).isPresent();
            assertThat(found.get().sequence()).isEqualTo(10L);
            assertThat(found.get().kind()).isEqualTo(RecordKind.PUT);
        }
    }

    private static final class ListCursor implements RecordCursor {
        private final Iterator<InternalRecord> it;
        private InternalRecord cur;

        ListCursor(List<InternalRecord> list) {
            this.it = list.iterator();
        }

        @Override
        public boolean advance() {
            if (it.hasNext()) {
                cur = it.next();
                return true;
            }
            cur = null;
            return false;
        }

        @Override
        public InternalRecord current() {
            if (cur == null) throw new IllegalStateException("EOF");
            return cur;
        }

        @Override
        public void close() {}
    }

    @Test
    @DisplayName("Kills DefaultTableHandle refcount, block-skip break, higher-seq duplicate key, SingleTableCursor boundary, and closeChannel error mutants")
    void testHandleRefCountBlockBreakAndCursorBoundaries() throws Exception {
        // 1. unpin() at 0 active pins throws ISE; multiple pins keep handle open until last unpin; closeChannel logs and completes on close IOException
        DefaultSSTableFlusher noBloom = new DefaultSSTableFlusher(tempDir, storageIO, false);
        String pad = "P".repeat(2000);
        // 3 blocks:
        // block 0: "b"@10, "k_dup"@10
        // block 1: "k_dup"@20 (higher seq across block boundary!), "m"@5
        // block 2: "z"@1
        TableMeta multiMeta = noBloom.build(50L, new ListCursor(List.of(
                put("b", pad, 10L),
                put("k_dup", pad, 10L),
                put("k_dup", pad, 20L),
                put("m", pad, 5L),
                put("z", pad, 1L)
        )));
        Path sstPath = noBloom.sstPath(50L);
        io.jlsm.internal.io.ChannelIO realCh = storageIO.openRead(sstPath);
        java.util.concurrent.atomic.AtomicInteger dataBlockReads = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicBoolean throwOnClose = new java.util.concurrent.atomic.AtomicBoolean(false);
        io.jlsm.internal.io.ChannelIO countingCh = new io.jlsm.internal.io.ChannelIO() {
            @Override public int read(java.nio.ByteBuffer dst, long position) throws java.io.IOException {
                if (dst.remaining() == DataBlockEncoder.BLOCK_SIZE) {
                    dataBlockReads.incrementAndGet();
                }
                return realCh.read(dst, position);
            }
            @Override public int write(java.nio.ByteBuffer src, long position) throws java.io.IOException { return realCh.write(src, position); }
            @Override public long size() throws java.io.IOException { return realCh.size(); }
            @Override public void truncate(long size) throws java.io.IOException { realCh.truncate(size); }
            @Override public void force(boolean metaData) throws java.io.IOException { realCh.force(metaData); }
            @Override public void close() throws java.io.IOException {
                try {
                    realCh.close();
                } finally {
                    if (throwOnClose.get()) {
                        throw new java.io.IOException("close channel boom");
                    }
                }
            }
        };

        DefaultTableHandle handle = DefaultTableHandle.open(countingCh, multiMeta);
        assertThat(handle.sparseIndex().blocks()).hasSizeGreaterThanOrEqualTo(3);

        // unpin without active pin throws IllegalStateException
        assertThatThrownBy(handle::unpin).isInstanceOf(IllegalStateException.class);

        // get("k_dup") across blocks picks higher seq 20L
        assertThat(handle.get(key("k_dup"))).isPresent().hasValueSatisfying(r -> assertThat(r.sequence()).isEqualTo(20L));

        // get("b") (only in block 0, while block 1 firstKey > "b"): must break without reading block 1..N!
        dataBlockReads.set(0);
        assertThat(handle.get(key("b"))).isPresent().hasValueSatisfying(r -> assertThat(r.sequence()).isEqualTo(10L));
        int readsForBlock0Only = dataBlockReads.get();
        assertThat(readsForBlock0Only).isEqualTo(1);

        // get("a_absent") before firstKey on non-bloom table reads 0 data blocks
        dataBlockReads.set(0);
        assertThat(handle.get(key("a"))).isEmpty();
        assertThat(dataBlockReads.get()).isZero();

        // SingleTableCursor with exact toKey == meta.firstKey() exits without reading trailing blocks
        byte[] secondBlockFirstKey = handle.sparseIndex().blocks().get(1).firstKey();
        ByteKey toAtBlock1 = ByteKey.copyOf(secondBlockFirstKey);
        if (!toAtBlock1.equals(key("b"))) {
            dataBlockReads.set(0);
            try (RecordCursor c = handle.scan(key("b"), toAtBlock1)) {
                while (c.advance()) {
                    assertThat(c.current().key()).isLessThan(toAtBlock1);
                }
            }
            assertThat(dataBlockReads.get()).isLessThan(handle.sparseIndex().blocks().size());
        }

        // SingleTableCursor with exact non-empty [from, to) inside block where first record matches and stops at toKey
        try (RecordCursor c = handle.scan(key("m"), key("z"))) {
            List<String> keys = new ArrayList<>();
            while (c.advance()) {
                keys.add(new String(c.current().key().bytes(), StandardCharsets.UTF_8));
            }
            assertThat(keys).containsExactly("m");
        }

        // Multiple pins keep channel open across handle.close() until final unpin, and closeChannel() handles IOException
        handle.pin();
        handle.pin();
        handle.close();
        assertThat(handle.isClosed()).isFalse();
        handle.unpin();
        assertThat(handle.isClosed()).isFalse();
        throwOnClose.set(true);
        handle.unpin();
        assertThat(handle.isClosed()).isTrue();
    }
}

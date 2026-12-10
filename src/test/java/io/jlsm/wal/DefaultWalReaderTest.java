package io.jlsm.wal;

import io.jlsm.api.CorruptedLogException;
import io.jlsm.api.DurabilityMode;
import io.jlsm.api.ErrorCode;
import io.jlsm.api.StorageException;
import io.jlsm.internal.io.ChannelIO;
import io.jlsm.internal.model.BatchOperation;
import io.jlsm.internal.model.ByteKey;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RecordCursor;
import io.jlsm.internal.model.RecordKind;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.zip.CRC32;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DefaultWalReaderTest {

    private static final Path TEST_PATH = Path.of("000001.wal");

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static class InMemoryChannelIO implements ChannelIO {
        private byte[] storage;
        private int size;
        private boolean closed;
        private int forceCount;

        InMemoryChannelIO() {
            this.storage = new byte[256];
            this.size = 0;
        }

        InMemoryChannelIO(byte[] initialData) {
            this.storage = initialData.clone();
            this.size = initialData.length;
        }

        @Override
        public int read(ByteBuffer dst, long position) throws IOException {
            checkNotClosed();
            if (position >= size) {
                return -1;
            }
            int toRead = (int) Math.min(dst.remaining(), size - position);
            dst.put(storage, (int) position, toRead);
            return toRead;
        }

        @Override
        public int write(ByteBuffer src, long position) throws IOException {
            checkNotClosed();
            int bytesToWrite = src.remaining();
            int endPos = (int) (position + bytesToWrite);
            if (endPos > storage.length) {
                storage = Arrays.copyOf(storage, Math.max(storage.length * 2, endPos));
            }
            src.get(storage, (int) position, bytesToWrite);
            if (endPos > size) {
                size = endPos;
            }
            return bytesToWrite;
        }

        @Override
        public long size() throws IOException {
            return size;
        }

        @Override
        public void truncate(long newSize) throws IOException {
            checkNotClosed();
            if (newSize < size) {
                size = (int) newSize;
            }
        }

        @Override
        public void force(boolean metadata) throws IOException {
            checkNotClosed();
            forceCount++;
        }

        int forceCount() {
            return forceCount;
        }

        @Override
        public void close() throws IOException {
            closed = true;
        }

        byte[] toByteArray() {
            return Arrays.copyOf(storage, size);
        }

        private void checkNotClosed() throws IOException {
            if (closed) {
                throw new IOException("Channel closed");
            }
        }
    }

    @Test
    @DisplayName("Reads wal-minimal.bin fixture and returns expected records")
    void testReadFixture() throws Exception {
        byte[] fixtureBytes;
        try (InputStream in = getClass().getResourceAsStream("/fixtures/wal-minimal.bin")) {
            assertThat(in).isNotNull();
            fixtureBytes = in.readAllBytes();
        }

        InMemoryChannelIO channel = new InMemoryChannelIO(fixtureBytes);
        try (DefaultWalReader reader = DefaultWalReader.open(channel, TEST_PATH)) {
            assertThat(reader.fileId()).isEqualTo(1L);
            assertThat(reader.path()).isEqualTo(TEST_PATH);

            List<InternalRecord> records = new ArrayList<>();
            try (RecordCursor cursor = reader.openCursor()) {
                while (cursor.advance()) {
                    records.add(cursor.current());
                }
            }

            assertThat(records).hasSize(2);

            InternalRecord r1 = records.getFirst();
            assertThat(r1.sequence()).isEqualTo(1L);
            assertThat(r1.kind()).isEqualTo(RecordKind.PUT);
            assertThat(r1.key()).isEqualTo(ByteKey.copyOf(bytes("key1")));
            assertThat(r1.value()).isEqualTo(bytes("value1"));

            InternalRecord r2 = records.get(1);
            assertThat(r2.sequence()).isEqualTo(2L);
            assertThat(r2.kind()).isEqualTo(RecordKind.DELETE);
            assertThat(r2.key()).isEqualTo(ByteKey.copyOf(bytes("key2")));
            assertThat(r2.value()).isNull();
            assertThat(r2.isTombstone()).isTrue();
        }
    }

    @Test
    @DisplayName("Round-trip: WalWriter writes, WalReader reads identical records including full object and empty byte[] value")
    void testRoundTrip() throws Exception {
        InMemoryChannelIO writeChannel = new InMemoryChannelIO();
        try (DefaultWalWriter writer = DefaultWalWriter.create(writeChannel, 77L, DurabilityMode.BUFFERED)) {
            writer.append(100L, RecordKind.PUT, bytes("user:1"), bytes("Alice"));
            writer.append(101L, RecordKind.PUT, bytes("user:2"), bytes("Bob"));
            writer.append(102L, RecordKind.DELETE, bytes("user:1"), null);
            writer.append(103L, RecordKind.PUT, bytes("user:empty"), new byte[0]);
        }

        InMemoryChannelIO readChannel = new InMemoryChannelIO(writeChannel.toByteArray());
        try (DefaultWalReader reader = DefaultWalReader.open(readChannel, TEST_PATH)) {
            assertThat(reader.fileId()).isEqualTo(77L);

            List<InternalRecord> records = new ArrayList<>();
            try (RecordCursor cursor = reader.openCursor()) {
                while (cursor.advance()) {
                    records.add(cursor.current());
                }
            }

            assertThat(records).hasSize(4);

            InternalRecord r1 = records.getFirst();
            assertThat(r1.sequence()).isEqualTo(100L);
            assertThat(r1.kind()).isEqualTo(RecordKind.PUT);
            assertThat(r1.key()).isEqualTo(ByteKey.copyOf(bytes("user:1")));
            assertThat(r1.value()).isEqualTo(bytes("Alice"));
            assertThat(r1.isTombstone()).isFalse();

            InternalRecord r2 = records.get(1);
            assertThat(r2.sequence()).isEqualTo(101L);
            assertThat(r2.kind()).isEqualTo(RecordKind.PUT);
            assertThat(r2.key()).isEqualTo(ByteKey.copyOf(bytes("user:2")));
            assertThat(r2.value()).isEqualTo(bytes("Bob"));
            assertThat(r2.isTombstone()).isFalse();

            InternalRecord r3 = records.get(2);
            assertThat(r3.sequence()).isEqualTo(102L);
            assertThat(r3.kind()).isEqualTo(RecordKind.DELETE);
            assertThat(r3.key()).isEqualTo(ByteKey.copyOf(bytes("user:1")));
            assertThat(r3.value()).isNull();
            assertThat(r3.isTombstone()).isTrue();

            InternalRecord r4 = records.get(3);
            assertThat(r4.sequence()).isEqualTo(103L);
            assertThat(r4.kind()).isEqualTo(RecordKind.PUT);
            assertThat(r4.key()).isEqualTo(ByteKey.copyOf(bytes("user:empty")));
            assertThat(r4.value()).isNotNull().isEmpty();
            assertThat(r4.isTombstone()).isFalse();
        }
    }

    @Test
    @DisplayName("Corrupted header triggers CorruptedLogException")
    void testCorruptedHeader() {
        InMemoryChannelIO channel = new InMemoryChannelIO(new byte[16]);
        assertThatThrownBy(() -> DefaultWalReader.open(channel, TEST_PATH))
                .isInstanceOf(CorruptedLogException.class)
                .hasMessageContaining("smaller than WAL header");

        ByteBuffer buf = ByteBuffer.allocate(32).order(ByteOrder.BIG_ENDIAN);
        buf.putInt(0xDEADBEEF);
        buf.putInt(1);
        buf.putLong(1L);
        buf.putInt(0);
        buf.putInt(0);
        buf.putInt(32);
        buf.putInt(0);
        InMemoryChannelIO badMagicChannel = new InMemoryChannelIO(buf.array());
        assertThatThrownBy(() -> DefaultWalReader.open(badMagicChannel, TEST_PATH))
                .isInstanceOf(CorruptedLogException.class)
                .hasMessageContaining("Invalid WAL magic");

        buf.putInt(0, DefaultWalWriter.WAL_MAGIC);
        buf.putInt(28, 0x12345678);
        InMemoryChannelIO badCrcChannel = new InMemoryChannelIO(buf.array());
        assertThatThrownBy(() -> DefaultWalReader.open(badCrcChannel, TEST_PATH))
                .isInstanceOf(CorruptedLogException.class)
                .hasMessageContaining("Header CRC mismatch");
    }

    @Test
    @DisplayName("FI-02: Mid-file bit rot triggers CorruptedLogException during read")
    void testMidFileBitRotThrows() throws Exception {
        InMemoryChannelIO writeChannel = new InMemoryChannelIO();
        try (DefaultWalWriter writer = DefaultWalWriter.create(writeChannel, 1L, DurabilityMode.BUFFERED)) {
            writer.append(1L, RecordKind.PUT, bytes("keyA"), bytes("valueA"));
            writer.append(2L, RecordKind.PUT, bytes("keyB"), bytes("valueB"));
        }

        // Frame 1 starts at 32. Key "keyA" payload bytes start at offset 32 + 21 = 53
        byte[] corruptedBytes = writeChannel.toByteArray();
        corruptedBytes[53] ^= 0x01; // flip 1 bit in key byte

        InMemoryChannelIO readChannel = new InMemoryChannelIO(corruptedBytes);
        try (DefaultWalReader reader = DefaultWalReader.open(readChannel, TEST_PATH)) {
            try (RecordCursor cursor = reader.openCursor()) {
                assertThatThrownBy(cursor::advance)
                        .isInstanceOf(CorruptedLogException.class)
                        .hasMessageContaining("Frame CRC mismatch");
            }
        }
    }

    @Test
    @DisplayName("FI-01 / R-02: Torn write at EOF is recovered and truncated")
    void testTornWriteRecovery() throws Exception {
        InMemoryChannelIO writeChannel = new InMemoryChannelIO();
        long validOffset;
        try (DefaultWalWriter writer = DefaultWalWriter.create(writeChannel, 1L, DurabilityMode.BUFFERED)) {
            writer.append(1L, RecordKind.PUT, bytes("k1"), bytes("v1"));
            validOffset = writer.writeOffset();
            writer.append(2L, RecordKind.PUT, bytes("k2"), bytes("v2"));
        }

        // Cut file 5 bytes into frame 2
        byte[] tornBytes = Arrays.copyOf(writeChannel.toByteArray(), (int) validOffset + 5);
        InMemoryChannelIO readChannel = new InMemoryChannelIO(tornBytes);

        try (DefaultWalReader reader = DefaultWalReader.open(readChannel, TEST_PATH)) {
            long recoveredOffset = reader.recoverAndTruncateTail();
            assertThat(recoveredOffset).isEqualTo(validOffset);
            assertThat(readChannel.size()).isEqualTo(validOffset);

            List<InternalRecord> records = new ArrayList<>();
            try (RecordCursor cursor = reader.openCursor()) {
                while (cursor.advance()) {
                    records.add(cursor.current());
                }
            }
            assertThat(records).hasSize(1);
            assertThat(records.getFirst().sequence()).isEqualTo(1L);
        }
    }

    @Test
    @DisplayName("Cursor contract: advance, current before advance, after EOF, and close")
    void testCursorContract() throws Exception {
        InMemoryChannelIO writeChannel = new InMemoryChannelIO();
        try (DefaultWalWriter writer = DefaultWalWriter.create(writeChannel, 1L, DurabilityMode.BUFFERED)) {
            writer.append(1L, RecordKind.PUT, bytes("k"), bytes("v"));
        }

        InMemoryChannelIO readChannel = new InMemoryChannelIO(writeChannel.toByteArray());
        try (DefaultWalReader reader = DefaultWalReader.open(readChannel, TEST_PATH)) {
            RecordCursor cursor = reader.openCursor();
            assertThatThrownBy(cursor::current).isInstanceOf(IllegalStateException.class);

            assertThat(cursor.advance()).isTrue();
            assertThat(cursor.current()).isNotNull();

            assertThat(cursor.advance()).isFalse();
            assertThatThrownBy(cursor::current).isInstanceOf(IllegalStateException.class);

            cursor.close();
            assertThat(cursor.advance()).isFalse();
            assertThatThrownBy(cursor::current).isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    @DisplayName("Operations after WalReader close throw StorageException")
    void testClosedReader() throws StorageException {
        InMemoryChannelIO channel = new InMemoryChannelIO();
        DefaultWalWriter.create(channel, 1L, DurabilityMode.BUFFERED);

        DefaultWalReader reader = DefaultWalReader.open(channel, TEST_PATH);
        reader.close();
        reader.close(); // idempotent

        assertThatThrownBy(reader::openCursor)
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CLOSED));

        assertThatThrownBy(reader::recoverAndTruncateTail)
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CLOSED));
    }

    @Test
    @DisplayName("Empty PUT value survives the WAL round trip as an empty byte array rather than null")
    void emptyPutValueSurvivesWalRoundTripAsEmptyByteArray() throws Exception {
        InMemoryChannelIO writeChannel = new InMemoryChannelIO();
        try (DefaultWalWriter writer = DefaultWalWriter.create(writeChannel, 1L, DurabilityMode.BUFFERED)) {
            writer.append(1L, RecordKind.PUT, bytes("k"), new byte[0]);
        }

        InMemoryChannelIO readChannel = new InMemoryChannelIO(writeChannel.toByteArray());
        try (DefaultWalReader reader = DefaultWalReader.open(readChannel, TEST_PATH);
             RecordCursor cursor = reader.openCursor()) {
            assertThat(cursor.advance()).isTrue();
            assertThat(cursor.current())
                    .isEqualTo(InternalRecord.of(ByteKey.copyOf(bytes("k")), new byte[0], RecordKind.PUT, 1L));
        }
    }

    @Test
    @DisplayName("Reads batch frame and yields individual records with sequential sequence numbers")
    void testReadBatchFrameYieldsRecords() throws Exception {
        InMemoryChannelIO writeChannel = new InMemoryChannelIO();
        try (DefaultWalWriter writer = DefaultWalWriter.create(writeChannel, 10L, DurabilityMode.BUFFERED)) {
            List<BatchOperation> ops = List.of(
                    BatchOperation.put(bytes("k1"), bytes("v1")),
                    BatchOperation.delete(bytes("k2")),
                    BatchOperation.put(bytes("k3"), new byte[0])
            );
            writer.appendBatch(500L, ops);
        }

        InMemoryChannelIO readChannel = new InMemoryChannelIO(writeChannel.toByteArray());
        try (DefaultWalReader reader = DefaultWalReader.open(readChannel, TEST_PATH);
             RecordCursor cursor = reader.openCursor()) {

            assertThat(cursor.advance()).isTrue();
            InternalRecord r1 = cursor.current();
            assertThat(r1.sequence()).isEqualTo(500L);
            assertThat(r1.kind()).isEqualTo(RecordKind.PUT);
            assertThat(r1.key()).isEqualTo(ByteKey.copyOf(bytes("k1")));
            assertThat(r1.value()).isEqualTo(bytes("v1"));

            assertThat(cursor.advance()).isTrue();
            InternalRecord r2 = cursor.current();
            assertThat(r2.sequence()).isEqualTo(501L);
            assertThat(r2.kind()).isEqualTo(RecordKind.DELETE);
            assertThat(r2.key()).isEqualTo(ByteKey.copyOf(bytes("k2")));
            assertThat(r2.isTombstone()).isTrue();

            assertThat(cursor.advance()).isTrue();
            InternalRecord r3 = cursor.current();
            assertThat(r3.sequence()).isEqualTo(502L);
            assertThat(r3.kind()).isEqualTo(RecordKind.PUT);
            assertThat(r3.key()).isEqualTo(ByteKey.copyOf(bytes("k3")));
            assertThat(r3.value()).isNotNull().isEmpty();

            assertThat(cursor.advance()).isFalse();
        }
    }

    @Test
    @DisplayName("Seamlessly interleaves single records and batch records in cursor iteration")
    void testMixedSingleAndBatchRecords() throws Exception {
        InMemoryChannelIO writeChannel = new InMemoryChannelIO();
        try (DefaultWalWriter writer = DefaultWalWriter.create(writeChannel, 1L, DurabilityMode.BUFFERED)) {
            writer.append(1L, RecordKind.PUT, bytes("s1"), bytes("val1"));
            writer.appendBatch(2L, List.of(
                    BatchOperation.put(bytes("b1"), bytes("bval1")),
                    BatchOperation.delete(bytes("b2"))
            ));
            writer.append(4L, RecordKind.DELETE, bytes("s2"), null);
            writer.appendBatch(5L, List.of(
                    BatchOperation.put(bytes("b3"), bytes("bval3"))
            ));
        }

        InMemoryChannelIO readChannel = new InMemoryChannelIO(writeChannel.toByteArray());
        try (DefaultWalReader reader = DefaultWalReader.open(readChannel, TEST_PATH);
             RecordCursor cursor = reader.openCursor()) {

            List<Long> seqs = new ArrayList<>();
            List<String> keys = new ArrayList<>();
            while (cursor.advance()) {
                seqs.add(cursor.current().sequence());
                keys.add(new String(cursor.current().key().bytes(), StandardCharsets.UTF_8));
            }

            assertThat(seqs).containsExactly(1L, 2L, 3L, 4L, 5L);
            assertThat(keys).containsExactly("s1", "b1", "b2", "s2", "b3");
        }
    }

    @Test
    @DisplayName("FI-01 / R-03: Torn batch at EOF during header write is truncated without recovering batch records")
    void testTornBatchHeaderAtEOFIsTruncated() throws Exception {
        InMemoryChannelIO writeChannel = new InMemoryChannelIO();
        long validOffsetBefore;
        try (DefaultWalWriter writer = DefaultWalWriter.create(writeChannel, 1L, DurabilityMode.BUFFERED)) {
            writer.append(1L, RecordKind.PUT, bytes("committedKey"), bytes("committedVal"));
            validOffsetBefore = writer.writeOffset();
            writer.appendBatch(2L, List.of(
                    BatchOperation.put(bytes("torn1"), bytes("val1")),
                    BatchOperation.put(bytes("torn2"), bytes("val2"))
            ));
        }

        byte[] tornBytes = Arrays.copyOf(writeChannel.toByteArray(), (int) validOffsetBefore + 10);
        InMemoryChannelIO readChannel = new InMemoryChannelIO(tornBytes);

        try (DefaultWalReader reader = DefaultWalReader.open(readChannel, TEST_PATH)) {
            long recovered = reader.recoverAndTruncateTail();
            assertThat(recovered).isEqualTo(validOffsetBefore);
            assertThat(readChannel.size()).isEqualTo(validOffsetBefore);

            try (RecordCursor cursor = reader.openCursor()) {
                assertThat(cursor.advance()).isTrue();
                assertThat(cursor.current().sequence()).isEqualTo(1L);
                assertThat(cursor.advance()).isFalse();
            }
        }
    }

    @Test
    @DisplayName("FI-01 / R-03: Torn batch at EOF during payload write is truncated without recovering batch records")
    void testTornBatchPayloadAtEOFIsTruncated() throws Exception {
        InMemoryChannelIO writeChannel = new InMemoryChannelIO();
        long validOffsetBefore;
        try (DefaultWalWriter writer = DefaultWalWriter.create(writeChannel, 1L, DurabilityMode.BUFFERED)) {
            writer.append(1L, RecordKind.PUT, bytes("committedKey"), bytes("committedVal"));
            validOffsetBefore = writer.writeOffset();
            writer.appendBatch(2L, List.of(
                    BatchOperation.put(bytes("torn1"), bytes("val1")),
                    BatchOperation.put(bytes("torn2"), bytes("val2"))
            ));
        }

        byte[] tornBytes = Arrays.copyOf(writeChannel.toByteArray(), (int) validOffsetBefore + 28);
        InMemoryChannelIO readChannel = new InMemoryChannelIO(tornBytes);

        try (DefaultWalReader reader = DefaultWalReader.open(readChannel, TEST_PATH)) {
            long recovered = reader.recoverAndTruncateTail();
            assertThat(recovered).isEqualTo(validOffsetBefore);
            assertThat(readChannel.size()).isEqualTo(validOffsetBefore);

            try (RecordCursor cursor = reader.openCursor()) {
                assertThat(cursor.advance()).isTrue();
                assertThat(cursor.current().sequence()).isEqualTo(1L);
                assertThat(cursor.advance()).isFalse();
            }
        }
    }

    @Test
    @DisplayName("Corrupted batch frame CRC triggers CorruptedLogException during cursor advance")
    void testCorruptedBatchCrcThrows() throws Exception {
        InMemoryChannelIO writeChannel = new InMemoryChannelIO();
        try (DefaultWalWriter writer = DefaultWalWriter.create(writeChannel, 1L, DurabilityMode.BUFFERED)) {
            writer.appendBatch(1L, List.of(
                    BatchOperation.put(bytes("k1"), bytes("v1")),
                    BatchOperation.put(bytes("k2"), bytes("v2"))
            ));
        }

        byte[] corrupted = writeChannel.toByteArray();
        corrupted[32 + 25] ^= 0x01; // flip bit in batch payload

        InMemoryChannelIO readChannel = new InMemoryChannelIO(corrupted);
        try (DefaultWalReader reader = DefaultWalReader.open(readChannel, TEST_PATH);
             RecordCursor cursor = reader.openCursor()) {
            assertThatThrownBy(cursor::advance)
                    .isInstanceOf(CorruptedLogException.class)
                    .hasMessageContaining("Frame CRC mismatch");
        }
    }

    @Test
    @DisplayName("openCursor decodes standalone and batch range delete frames")
    void testReadRangeDeleteFrames() throws Exception {
        InMemoryChannelIO writeChannel = new InMemoryChannelIO();
        try (DefaultWalWriter writer = DefaultWalWriter.create(writeChannel, 1L, DurabilityMode.BUFFERED)) {
            writer.appendRangeDelete(10L, bytes("keyA"), bytes("keyM"));
            writer.appendBatch(11L, List.of(
                    BatchOperation.put(bytes("k1"), bytes("v1")),
                    BatchOperation.deleteRange(bytes("r1"), bytes("r9")),
                    BatchOperation.delete(bytes("k2"))
            ));
        }

        InMemoryChannelIO readChannel = new InMemoryChannelIO(writeChannel.toByteArray());
        try (DefaultWalReader reader = DefaultWalReader.open(readChannel, TEST_PATH);
             RecordCursor cursor = reader.openCursor()) {
            assertThat(cursor.advance()).isTrue();
            InternalRecord r1 = cursor.current();
            assertThat(r1).isInstanceOf(InternalRecord.RangeDelete.class);
            InternalRecord.RangeDelete rd1 = (InternalRecord.RangeDelete) r1;
            assertThat(rd1.sequence()).isEqualTo(10L);
            assertThat(rd1.fromKey()).isEqualTo(ByteKey.copyOf(bytes("keyA")));
            assertThat(rd1.toKey()).isEqualTo(ByteKey.copyOf(bytes("keyM")));

            assertThat(cursor.advance()).isTrue();
            assertThat(cursor.current()).isInstanceOf(InternalRecord.Put.class);
            assertThat(cursor.current().sequence()).isEqualTo(11L);

            assertThat(cursor.advance()).isTrue();
            assertThat(cursor.current()).isInstanceOf(InternalRecord.RangeDelete.class);
            InternalRecord.RangeDelete rd2 = (InternalRecord.RangeDelete) cursor.current();
            assertThat(rd2.sequence()).isEqualTo(12L);
            assertThat(rd2.fromKey()).isEqualTo(ByteKey.copyOf(bytes("r1")));
            assertThat(rd2.toKey()).isEqualTo(ByteKey.copyOf(bytes("r9")));

            assertThat(cursor.advance()).isTrue();
            assertThat(cursor.current()).isInstanceOf(InternalRecord.Delete.class);
            assertThat(cursor.current().sequence()).isEqualTo(13L);

            assertThat(cursor.advance()).isFalse();
        }
    }

    @Test
    @DisplayName("WAL header validation and channel I/O error branches")
    void testHeaderValidationAndIoFailures() throws Exception {
        byte[] validHeader = createValidWalHeader(1L, DefaultWalWriter.FORMAT_VERSION, 0, DefaultWalWriter.HEADER_SIZE);

        // Unsupported version
        byte[] badVersion = createValidWalHeader(1L, 99, 0, DefaultWalWriter.HEADER_SIZE);
        assertThatThrownBy(() -> DefaultWalReader.open(new InMemoryChannelIO(badVersion), TEST_PATH))
                .isInstanceOf(CorruptedLogException.class)
                .hasMessageContaining("Unsupported WAL version");

        // Invalid blockSize
        byte[] badBlockSize = createValidWalHeader(1L, DefaultWalWriter.FORMAT_VERSION, 4096, DefaultWalWriter.HEADER_SIZE);
        assertThatThrownBy(() -> DefaultWalReader.open(new InMemoryChannelIO(badBlockSize), TEST_PATH))
                .isInstanceOf(CorruptedLogException.class)
                .hasMessageContaining("Invalid WAL block size");

        // Invalid headerSize
        byte[] badHeaderSize = createValidWalHeader(1L, DefaultWalWriter.FORMAT_VERSION, 0, 64);
        assertThatThrownBy(() -> DefaultWalReader.open(new InMemoryChannelIO(badHeaderSize), TEST_PATH))
                .isInstanceOf(CorruptedLogException.class)
                .hasMessageContaining("Invalid header size");

        // Unexpected EOF during readFully when size() over-reports
        ChannelIO eofChannel = new ChannelIO() {
            @Override
            public int read(ByteBuffer dst, long position) {
                return -1;
            }
            @Override
            public int write(ByteBuffer src, long position) {
                return 0;
            }
            @Override
            public long size() {
                return 32L;
            }
            @Override
            public void truncate(long size) {}
            @Override
            public void force(boolean metaData) {}
            @Override
            public void close() {}
        };
        assertThatThrownBy(() -> DefaultWalReader.open(eofChannel, TEST_PATH))
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.IO))
                .hasCauseInstanceOf(IOException.class);

        // IOException during recoverAndTruncateTail, cursor.advance, and reader.close
        byte[] walWithRecord = concat(validHeader, buildFrame(1L, DefaultWalWriter.TYPE_PUT, 1, 1, bytes("ab")));
        ChannelIO flakyAfterOpen = new InMemoryChannelIO(walWithRecord) {
            private boolean failSizeAndClose = false;

            @Override
            public long size() throws IOException {
                if (failSizeAndClose) {
                    throw new IOException("disk read error");
                }
                return super.size();
            }

            @Override
            public void close() throws IOException {
                throw new IOException("close error");
            }

            void enableFailure() {
                failSizeAndClose = true;
            }
        };

        DefaultWalReader reader = DefaultWalReader.open(flakyAfterOpen, TEST_PATH);
        try {
            var method = flakyAfterOpen.getClass().getDeclaredMethod("enableFailure");
            method.setAccessible(true);
            method.invoke(flakyAfterOpen);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }

        assertThatThrownBy(reader::recoverAndTruncateTail)
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.IO));

        try (RecordCursor cursor = reader.openCursor()) {
            assertThatThrownBy(cursor::advance)
                    .isInstanceOf(StorageException.class)
                    .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.IO));
        }

        assertThatThrownBy(reader::close)
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.IO));
    }

    @Test
    @DisplayName("Corrupted frame headers, invalid lengths, malformed batches, and torn frames trigger expected recovery or exceptions")
    void testCorruptedFramesAndMalformedBatches() throws Exception {
        byte[] walHeader = createValidWalHeader(1L, DefaultWalWriter.FORMAT_VERSION, 0, DefaultWalWriter.HEADER_SIZE);

        // 1. Torn single-record payload: recoverAndTruncateTail truncates to 32, cursor throws Incomplete frame
        byte[] putFrame = buildFrame(1L, DefaultWalWriter.TYPE_PUT, 4, 4, bytes("k123v123"));
        byte[] tornPutWal = concat(walHeader, Arrays.copyOf(putFrame, 24));
        InMemoryChannelIO tornRecoverCh = new InMemoryChannelIO(tornPutWal);
        try (DefaultWalReader r = DefaultWalReader.open(tornRecoverCh, TEST_PATH)) {
            assertThat(r.recoverAndTruncateTail()).isEqualTo(32L);
        }
        try (DefaultWalReader r = DefaultWalReader.open(new InMemoryChannelIO(tornPutWal), TEST_PATH);
             RecordCursor c = r.openCursor()) {
            assertThatThrownBy(c::advance)
                    .isInstanceOf(CorruptedLogException.class)
                    .hasMessageContaining("Incomplete frame");
        }

        // 2. Exactly 21-byte corrupted frame header at EOF -> recoverAndTruncateTail truncates
        byte[] badHeader21 = buildFrame(1L, (byte) 99, 0, 0, new byte[0]); // exactly 21 bytes
        InMemoryChannelIO eofBadHeaderCh = new InMemoryChannelIO(concat(walHeader, badHeader21));
        try (DefaultWalReader r = DefaultWalReader.open(eofBadHeaderCh, TEST_PATH)) {
            assertThat(r.recoverAndTruncateTail()).isEqualTo(32L);
        }

        // 3. Mid-file corrupted frames (> 21 bytes remaining) rethrow CorruptedLogException
        byte[][] midFileCases = new byte[][]{
                buildFrame(1L, (byte) 99, 0, 0, new byte[]{1}),                                     // unknown record type
                buildFrame(1L, DefaultWalWriter.TYPE_PUT, -1, 0, new byte[]{1}),                    // negative keyLen
                buildFrame(1L, DefaultWalWriter.TYPE_PUT, 0, DefaultWalWriter.MAX_KEY_VALUE_TOTAL_BYTES + 1, new byte[]{1}), // length exceeds max
                buildFrame(1L, DefaultWalWriter.TYPE_BATCH, 0, 0, new byte[]{1}),                   // invalid opCount <= 0
                buildFrame(1L, DefaultWalWriter.TYPE_BATCH, 1, 4, new byte[]{1, 2, 3, 4}),          // batch payload < 9 bytes
                buildFrame(1L, DefaultWalWriter.TYPE_BATCH, 1, 9, encodeOp(DefaultWalWriter.TYPE_PUT, -1, 0, new byte[0])), // invalid batch keyLen
                buildFrame(1L, DefaultWalWriter.TYPE_BATCH, 1, 9, encodeOp((byte) 77, 1, 1, new byte[0])), // unknown batch opType
                buildFrame(1L, DefaultWalWriter.TYPE_BATCH, 1, 9, encodeOp(DefaultWalWriter.TYPE_PUT, 5, 5, new byte[0])), // batch payload truncated for op
                buildFrame(1L, DefaultWalWriter.TYPE_BATCH, 1, 12, concat(encodeOp(DefaultWalWriter.TYPE_PUT, 1, 1, bytes("kv")), new byte[]{9})) // unparsed trailing bytes
        };

        for (byte[] badFrame : midFileCases) {
            byte[] data = concat(walHeader, badFrame);
            try (DefaultWalReader r = DefaultWalReader.open(new InMemoryChannelIO(data), TEST_PATH)) {
                assertThatThrownBy(r::recoverAndTruncateTail)
                        .isInstanceOf(CorruptedLogException.class);
                try (RecordCursor c = r.openCursor()) {
                    assertThatThrownBy(c::advance)
                            .isInstanceOf(CorruptedLogException.class);
                }
            }
        }
    }

    private static byte[] createValidWalHeader(long fileId, int version, int blockSize, int headerSize) {
        ByteBuffer buf = ByteBuffer.allocate(32).order(ByteOrder.BIG_ENDIAN);
        buf.putInt(DefaultWalWriter.WAL_MAGIC);
        buf.putInt(version);
        buf.putLong(fileId);
        buf.putInt(blockSize);
        buf.putInt(0);
        buf.putInt(headerSize);
        CRC32 crc32 = new CRC32();
        crc32.update(buf.array(), 0, 28);
        buf.putInt((int) crc32.getValue());
        return buf.array();
    }

    private static byte[] buildFrame(long seq, byte type, int int1, int int2, byte[] body) {
        int payloadLen = 8 + 1 + 4 + 4 + body.length;
        ByteBuffer buf = ByteBuffer.allocate(4 + payloadLen).order(ByteOrder.BIG_ENDIAN);
        buf.position(4);
        buf.putLong(seq);
        buf.put(type);
        buf.putInt(int1);
        buf.putInt(int2);
        buf.put(body);
        CRC32 crc32 = new CRC32();
        crc32.update(buf.array(), 4, payloadLen);
        buf.putInt(0, (int) crc32.getValue());
        return buf.array();
    }

    private static byte[] encodeOp(byte opType, int keyLen, int valLen, byte[] kvBytes) {
        ByteBuffer buf = ByteBuffer.allocate(9 + kvBytes.length).order(ByteOrder.BIG_ENDIAN);
        buf.put(opType);
        buf.putInt(keyLen);
        buf.putInt(valLen);
        buf.put(kvBytes);
        return buf.array();
    }

    private static byte[] concat(byte[] a, byte[] b) {
        byte[] out = Arrays.copyOf(a, a.length + b.length);
        System.arraycopy(b, 0, out, a.length, b.length);
        return out;
    }

    @Test
    @DisplayName("inspectReadOnly counts valid records and torn frames without truncating, and rejects closed readers or mid-file corruption")
    void testInspectReadOnlyAllBranches() throws Exception {
        // 1. Empty WAL (header only)
        byte[] headerOnly = createValidWalHeader(1L, DefaultWalWriter.FORMAT_VERSION, 0, DefaultWalWriter.HEADER_SIZE);
        try (DefaultWalReader rEmpty = DefaultWalReader.open(new InMemoryChannelIO(headerOnly), TEST_PATH)) {
            DefaultWalReader.WalInspection insp = rEmpty.inspectReadOnly();
            assertThat(insp.recordCount()).isZero();
            assertThat(insp.tornFrames()).isZero();
        }

        // 2. Valid mixed WAL: PUT + DELETE + RANGE_DELETE + 3-op BATCH = 6 records
        InMemoryChannelIO writeCh = new InMemoryChannelIO();
        try (DefaultWalWriter w = DefaultWalWriter.create(writeCh, 1L, DurabilityMode.BUFFERED)) {
            w.append(1L, RecordKind.PUT, bytes("k1"), bytes("v1"));
            w.append(2L, RecordKind.DELETE, bytes("k2"), null);
            w.appendRangeDelete(3L, bytes("a"), bytes("z"));
            w.appendBatch(4L, List.of(
                    BatchOperation.put(bytes("b1"), bytes("v1")),
                    BatchOperation.delete(bytes("b2")),
                    BatchOperation.deleteRange(bytes("c1"), bytes("c9"))
            ));
        }
        byte[] validBytes = writeCh.toByteArray();
        InMemoryChannelIO chValid = new InMemoryChannelIO(validBytes);
        try (DefaultWalReader rValid = DefaultWalReader.open(chValid, TEST_PATH)) {
            DefaultWalReader.WalInspection insp = rValid.inspectReadOnly();
            assertThat(insp.recordCount()).isEqualTo(6L);
            assertThat(insp.tornFrames()).isZero();
            assertThat(chValid.size()).isEqualTo(validBytes.length);
            assertThat(chValid.forceCount()).isZero();
        }

        // 3. Torn payload tail (< full frame) -> tornFrames == 1, file size preserved (read-only)
        byte[] tornTail = Arrays.copyOf(validBytes, validBytes.length - 5);
        InMemoryChannelIO chTorn = new InMemoryChannelIO(tornTail);
        try (DefaultWalReader rTorn = DefaultWalReader.open(chTorn, TEST_PATH)) {
            DefaultWalReader.WalInspection insp = rTorn.inspectReadOnly();
            assertThat(insp.recordCount()).isEqualTo(3L);
            assertThat(insp.tornFrames()).isEqualTo(1);
            assertThat(chTorn.size()).isEqualTo(tornTail.length);
            assertThat(chTorn.forceCount()).isZero();
        }

        // 4. Exact 21-byte corrupted frame header at EOF -> tornFrames == 1 (currentOffset + 21 == fileSize)
        byte[] bad21 = buildFrame(1L, (byte) 99, 0, 0, new byte[0]);
        byte[] data21 = concat(headerOnly, bad21);
        try (DefaultWalReader r21 = DefaultWalReader.open(new InMemoryChannelIO(data21), TEST_PATH)) {
            DefaultWalReader.WalInspection insp = r21.inspectReadOnly();
            assertThat(insp.recordCount()).isZero();
            assertThat(insp.tornFrames()).isEqualTo(1);
        }

        // 5. Corrupted frame with 22 bytes remaining (currentOffset + 21 < fileSize) -> rethrows CorruptedLogException
        byte[] bad22 = buildFrame(1L, (byte) 99, 0, 0, new byte[]{1});
        byte[] data22 = concat(headerOnly, bad22);
        try (DefaultWalReader r22 = DefaultWalReader.open(new InMemoryChannelIO(data22), TEST_PATH)) {
            assertThatThrownBy(r22::inspectReadOnly)
                    .isInstanceOf(CorruptedLogException.class)
                    .satisfies(e -> assertThat(((CorruptedLogException) e).offset()).isEqualTo(32L + 12L));
        }

        // 6. Closed reader and IO error during inspectReadOnly
        DefaultWalReader closedReader = DefaultWalReader.open(new InMemoryChannelIO(headerOnly), TEST_PATH);
        closedReader.close();
        assertThatThrownBy(closedReader::inspectReadOnly)
                .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.CLOSED));

        ChannelIO failSizeAfterOpen = new InMemoryChannelIO(headerOnly) {
            int calls = 0;
            @Override
            public long size() throws IOException {
                if (++calls > 1) throw new IOException("io boom");
                return super.size();
            }
        };
        try (DefaultWalReader rIo = DefaultWalReader.open(failSizeAfterOpen, TEST_PATH)) {
            assertThatThrownBy(rIo::inspectReadOnly)
                    .isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.code()).isEqualTo(ErrorCode.IO));
        }
    }

    @Test
    @DisplayName("Kills boundary and offset mutants in recoverAndTruncateTail and readAndValidateFrame")
    void testRecoveryBoundariesAndFrameValidationDetails() throws Exception {
        byte[] headerOnly = createValidWalHeader(1L, DefaultWalWriter.FORMAT_VERSION, 0, DefaultWalWriter.HEADER_SIZE);

        // Clean WAL returns exact fileSize without force(true)
        byte[] onePut = concat(headerOnly, buildFrame(1L, DefaultWalWriter.TYPE_PUT, 1, 1, bytes("ab")));
        InMemoryChannelIO cleanCh = new InMemoryChannelIO(onePut);
        try (DefaultWalReader r = DefaultWalReader.open(cleanCh, TEST_PATH)) {
            assertThat(r.recoverAndTruncateTail()).isEqualTo(onePut.length);
            assertThat(cleanCh.forceCount()).isZero();
        }

        // Torn tail invokes truncate AND force(true)
        InMemoryChannelIO tornCh = new InMemoryChannelIO(Arrays.copyOf(onePut, headerOnly.length + 10));
        try (DefaultWalReader r = DefaultWalReader.open(tornCh, TEST_PATH)) {
            assertThat(r.recoverAndTruncateTail()).isEqualTo(32L);
            assertThat(tornCh.forceCount()).isEqualTo(1);
        }

        // Valid 21-byte DELETE frame (keyLen=0, valLen=0) at exact EOF parses; 20 bytes returns torn
        byte[] minDelete21 = buildFrame(7L, DefaultWalWriter.TYPE_DELETE, 0, 0, new byte[0]);
        try (DefaultWalReader r = DefaultWalReader.open(new InMemoryChannelIO(concat(headerOnly, minDelete21)), TEST_PATH);
             RecordCursor c = r.openCursor()) {
            assertThat(c.advance()).isTrue();
            assertThat(c.current().kind()).isEqualTo(RecordKind.DELETE);
            assertThat(c.current().key().bytes()).isEmpty();
            assertThat(c.advance()).isFalse();
        }
        try (DefaultWalReader r = DefaultWalReader.open(new InMemoryChannelIO(concat(headerOnly, Arrays.copyOf(minDelete21, 20))), TEST_PATH)) {
            assertThat(r.inspectReadOnly().tornFrames()).isEqualTo(1);
        }

        // Exact boundary keyLen + valLen == MAX_KEY_VALUE_TOTAL_BYTES (valid) and RANGE_DELETE with empty valLen == 0
        int max = DefaultWalWriter.MAX_KEY_VALUE_TOTAL_BYTES;
        byte[] maxBody = new byte[max];
        Arrays.fill(maxBody, (byte) 'a');
        byte[] maxPutFrame = buildFrame(10L, DefaultWalWriter.TYPE_PUT, 2000, max - 2000, maxBody);
        byte[] rdFrame = buildFrame(11L, DefaultWalWriter.TYPE_RANGE_DELETE, 1, 1, bytes("az"));
        byte[] boundaryWal = concat(headerOnly, concat(maxPutFrame, rdFrame));
        try (DefaultWalReader r = DefaultWalReader.open(new InMemoryChannelIO(boundaryWal), TEST_PATH);
             RecordCursor c = r.openCursor()) {
            assertThat(c.advance()).isTrue();
            assertThat(c.current().key().bytes()).hasSize(2000);
            assertThat(c.current().value()).hasSize(max - 2000);
            assertThat(c.advance()).isTrue();
            assertThat(c.current()).isInstanceOf(InternalRecord.RangeDelete.class);
            assertThat(((InternalRecord.RangeDelete) c.current()).toKey().bytes()).isEqualTo(bytes("z"));
        }

        // Batch with DELETE having non-zero forged opValLen (zeroed out by reader) and RANGE_DELETE with empty fromKey < non-empty toKey
        byte[] delZeroOp = encodeOp(DefaultWalWriter.TYPE_DELETE, 1, 5, bytes("k"));
        byte[] rdOp = encodeOp(DefaultWalWriter.TYPE_RANGE_DELETE, 0, 1, bytes("r"));
        byte[] mixBatch = concat(delZeroOp, rdOp);
        byte[] batchFrame = buildFrame(20L, DefaultWalWriter.TYPE_BATCH, 2, mixBatch.length, mixBatch);
        try (DefaultWalReader r = DefaultWalReader.open(new InMemoryChannelIO(concat(headerOnly, batchFrame)), TEST_PATH);
             RecordCursor c = r.openCursor()) {
            assertThat(c.advance()).isTrue();
            assertThat(c.current().kind()).isEqualTo(RecordKind.DELETE);
            assertThat(c.current().sequence()).isEqualTo(20L);
            assertThat(c.advance()).isTrue();
            assertThat(c.current().kind()).isEqualTo(RecordKind.RANGE_DELETE);
            assertThat(c.current().sequence()).isEqualTo(21L);
            assertThat(c.advance()).isFalse();
        }

        // Batch exact boundary: op1 valid 10B (DELETE k), op2 has 8B (< 9B) -> fails at offset 32+21
        byte[] partialOp2 = concat(encodeOp(DefaultWalWriter.TYPE_DELETE, 1, 0, bytes("k")), new byte[8]);
        byte[] partialOp2Frame = buildFrame(30L, DefaultWalWriter.TYPE_BATCH, 2, partialOp2.length, partialOp2);

        record CorruptedCase(byte[] frame, long expectedOffset) {}
        List<CorruptedCase> cases = List.of(
                new CorruptedCase(buildFrame(1L, DefaultWalWriter.TYPE_PUT, 1, -1, new byte[]{1}), 32L + 13L),
                new CorruptedCase(buildFrame(1L, DefaultWalWriter.TYPE_PUT, 2000, max - 1999, new byte[]{1}), 32L + 13L),
                new CorruptedCase(buildFrame(1L, DefaultWalWriter.TYPE_BATCH, 1, -1, new byte[]{1}), 32L + 13L),
                new CorruptedCase(partialOp2Frame, 32L + 21L),
                new CorruptedCase(buildFrame(1L, DefaultWalWriter.TYPE_BATCH, 1, 9, encodeOp(DefaultWalWriter.TYPE_PUT, 1, -1, new byte[0])), 32L + 21L),
                new CorruptedCase(buildFrame(1L, DefaultWalWriter.TYPE_BATCH, 1, 9, encodeOp(DefaultWalWriter.TYPE_PUT, 2000, max - 1999, new byte[0])), 32L + 21L),
                new CorruptedCase(buildFrame(1L, DefaultWalWriter.TYPE_BATCH, 1, 12, encodeOp(DefaultWalWriter.TYPE_PUT, 2, 2, bytes("123"))), 32L + 21L),
                new CorruptedCase(buildFrame(1L, DefaultWalWriter.TYPE_BATCH, 1, 12, concat(encodeOp(DefaultWalWriter.TYPE_PUT, 1, 1, bytes("kv")), new byte[]{9})), 32L + 21L),
                new CorruptedCase(buildFrame(1L, (byte) 99, 0, 0, new byte[]{1}), 32L + 12L)
        );
        for (CorruptedCase cc : cases) {
            byte[] walData = concat(headerOnly, cc.frame());
            try (DefaultWalReader r = DefaultWalReader.open(new InMemoryChannelIO(walData), TEST_PATH);
                 RecordCursor c = r.openCursor()) {
                assertThatThrownBy(c::advance)
                        .isInstanceOf(CorruptedLogException.class)
                        .satisfies(e -> assertThat(((CorruptedLogException) e).offset()).isEqualTo(cc.expectedOffset()));
            }
        }
    }
}

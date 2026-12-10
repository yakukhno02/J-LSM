package io.jlsm.manifest;

import io.jlsm.api.CorruptedLogException;
import io.jlsm.api.ErrorCode;
import io.jlsm.api.StorageException;
import io.jlsm.internal.io.ChannelIO;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.zip.CRC32;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DefaultManifestStoreTest {

    private static final Path TEST_PATH = Path.of("MANIFEST");

    private static final class InMemoryChannelIO implements ChannelIO {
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
        public long size() {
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

        @Override
        public void close() {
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
    @DisplayName("Open on empty channel initializes header and writes initial snapshot")
    void testOpenNewFile() throws Exception {
        InMemoryChannelIO channel = new InMemoryChannelIO();
        ManifestSnapshot init = new ManifestSnapshot(1L, 2L, 100L,
                List.of(new WalMeta(1L, false)),
                List.of(new TableMeta(10L, 1L, 50L, 25L, 4096L, 2))
        );

        try (DefaultManifestStore store = DefaultManifestStore.open(channel, TEST_PATH, init)) {
            assertThat(store.currentSnapshot()).isEqualTo(init);
            assertThat(store.writeOffset()).isGreaterThan(DefaultManifestStore.HEADER_SIZE);
            assertThat(channel.size()).isEqualTo(store.writeOffset());
            assertThat(channel.forceCount).isGreaterThanOrEqualTo(2); // header + snapshot force
        }

        // Verify header
        byte[] data = channel.toByteArray();
        ByteBuffer buf = ByteBuffer.wrap(data).order(ByteOrder.BIG_ENDIAN);
        assertThat(buf.getInt()).isEqualTo(DefaultManifestStore.MANIFEST_MAGIC);
        assertThat(buf.getInt()).isEqualTo(DefaultManifestStore.FORMAT_VERSION);
        assertThat(buf.getInt()).isEqualTo(0);
        int storedHeaderCrc = buf.getInt();

        CRC32 crc32 = new CRC32();
        crc32.update(data, 0, 12);
        assertThat(storedHeaderCrc).isEqualTo((int) crc32.getValue());
    }

    @Test
    @DisplayName("Reopening existing manifest restores latest snapshot including TableMeta levels")
    void testReopenExisting() throws Exception {
        InMemoryChannelIO channel = new InMemoryChannelIO();
        ManifestSnapshot s1 = new ManifestSnapshot(1L, 2L, 10L, List.of(), List.of());
        ManifestSnapshot s2 = new ManifestSnapshot(2L, 5L, 50L,
                List.of(new WalMeta(1L, true), new WalMeta(2L, false)),
                List.of(
                        new TableMeta(100L, 1L, 20L, 10L, 4096L, 0),
                        new TableMeta(101L, 21L, 50L, 15L, 8192L, 3)
                )
        );

        try (DefaultManifestStore store = DefaultManifestStore.open(channel, TEST_PATH, s1)) {
            store.commit(s2);
        }

        InMemoryChannelIO reopenChannel = new InMemoryChannelIO(channel.toByteArray());
        try (DefaultManifestStore store = DefaultManifestStore.open(reopenChannel, TEST_PATH, ManifestSnapshot.empty())) {
            assertThat(store.currentSnapshot()).isEqualTo(s2);
            assertThat(store.currentSnapshot().tables().get(1).level()).isEqualTo(3);
        }
    }

    @Test
    @DisplayName("Multiple commits append sequentially and advance currentSnapshot")
    void testMultipleCommits() throws Exception {
        InMemoryChannelIO channel = new InMemoryChannelIO();
        ManifestSnapshot s0 = ManifestSnapshot.empty();

        try (DefaultManifestStore store = DefaultManifestStore.open(channel, TEST_PATH, s0)) {
            for (int i = 1; i <= 5; i++) {
                ManifestSnapshot next = new ManifestSnapshot(i, i + 1, i * 100L,
                        List.of(new WalMeta(i, false)),
                        List.of()
                );
                store.commit(next);
                assertThat(store.currentSnapshot()).isEqualTo(next);
            }
        }

        InMemoryChannelIO reopenChannel = new InMemoryChannelIO(channel.toByteArray());
        try (DefaultManifestStore store = DefaultManifestStore.open(reopenChannel, TEST_PATH, s0)) {
            assertThat(store.currentSnapshot().epoch()).isEqualTo(5L);
            assertThat(store.currentSnapshot().highSequence()).isEqualTo(500L);
        }
    }

    @Test
    @DisplayName("Corrupted header triggers CorruptedLogException")
    void testCorruptedHeader() {
        InMemoryChannelIO shortChannel = new InMemoryChannelIO(new byte[10]);
        assertThatThrownBy(() -> DefaultManifestStore.open(shortChannel, TEST_PATH, ManifestSnapshot.empty()))
                .isInstanceOf(CorruptedLogException.class)
                .hasMessageContaining("smaller than MANIFEST header");

        ByteBuffer buf = ByteBuffer.allocate(16).order(ByteOrder.BIG_ENDIAN);
        buf.putInt(0xDEADBEEF);
        buf.putInt(1);
        buf.putInt(0);
        buf.putInt(0);
        InMemoryChannelIO badMagic = new InMemoryChannelIO(buf.array());
        assertThatThrownBy(() -> DefaultManifestStore.open(badMagic, TEST_PATH, ManifestSnapshot.empty()))
                .isInstanceOf(CorruptedLogException.class)
                .hasMessageContaining("Invalid MANIFEST magic");

        buf.putInt(0, DefaultManifestStore.MANIFEST_MAGIC);
        buf.putInt(12, 0x12345678);
        InMemoryChannelIO badCrc = new InMemoryChannelIO(buf.array());
        assertThatThrownBy(() -> DefaultManifestStore.open(badCrc, TEST_PATH, ManifestSnapshot.empty()))
                .isInstanceOf(CorruptedLogException.class)
                .hasMessageContaining("header CRC mismatch");
    }

    @Test
    @DisplayName("FI-04: Torn write at EOF is cleanly truncated to the previous valid snapshot")
    void testTornWriteAtEofTruncated() throws Exception {
        InMemoryChannelIO channel = new InMemoryChannelIO();
        ManifestSnapshot s1 = new ManifestSnapshot(1L, 2L, 10L, List.of(), List.of());
        ManifestSnapshot s2 = new ManifestSnapshot(2L, 3L, 20L,
                List.of(new WalMeta(1L, false)), List.of());

        long validOffset;
        try (DefaultManifestStore store = DefaultManifestStore.open(channel, TEST_PATH, s1)) {
            validOffset = store.writeOffset();
            store.commit(s2);
        }

        // Corrupt/truncate EOF halfway through second snapshot frame
        byte[] tornBytes = Arrays.copyOf(channel.toByteArray(), (int) validOffset + 7);
        InMemoryChannelIO tornChannel = new InMemoryChannelIO(tornBytes);

        // inspectReadOnly does NOT mutate the channel
        DefaultManifestStore.InspectionResult inspection =
                DefaultManifestStore.inspectReadOnly(new InMemoryChannelIO(tornBytes), TEST_PATH);
        assertThat(inspection.snapshot()).isEqualTo(s1);
        assertThat(inspection.tornFrames()).isEqualTo(1);

        try (DefaultManifestStore store = DefaultManifestStore.open(tornChannel, TEST_PATH, ManifestSnapshot.empty())) {
            assertThat(store.currentSnapshot()).isEqualTo(s1);
            assertThat(tornChannel.size()).isEqualTo(validOffset);
        }
    }

    @Test
    @DisplayName("Mid-file CRC corruption triggers CorruptedLogException")
    void testMidFileCorruptionThrows() throws Exception {
        InMemoryChannelIO channel = new InMemoryChannelIO();
        ManifestSnapshot s1 = new ManifestSnapshot(1L, 2L, 10L, List.of(), List.of());
        ManifestSnapshot s2 = new ManifestSnapshot(2L, 3L, 20L, List.of(), List.of());

        try (DefaultManifestStore store = DefaultManifestStore.open(channel, TEST_PATH, s1)) {
            store.commit(s2);
        }

        byte[] corrupted = channel.toByteArray();
        // Frame 1 starts at offset 16. Corrupt 1 byte in payload
        corrupted[25] ^= 0x01;

        InMemoryChannelIO corruptedChannel = new InMemoryChannelIO(corrupted);
        assertThatThrownBy(() -> DefaultManifestStore.open(corruptedChannel, TEST_PATH, ManifestSnapshot.empty()))
                .isInstanceOf(CorruptedLogException.class)
                .hasMessageContaining("CRC mismatch");
    }

    @Test
    @DisplayName("Operations after close throw StorageException with CLOSED error code")
    void testClosedStore() throws StorageException {
        InMemoryChannelIO channel = new InMemoryChannelIO();
        DefaultManifestStore store = DefaultManifestStore.open(channel, TEST_PATH, ManifestSnapshot.empty());
        store.close();
        store.close(); // idempotent

        assertThatThrownBy(() -> store.commit(ManifestSnapshot.empty()))
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CLOSED));
    }

    @Test
    @DisplayName("Torn write at every byte offset of a manifest frame recovers cleanly to previous snapshot")
    void testTornWriteAtEveryByteOffset() throws Exception {
        InMemoryChannelIO channel = new InMemoryChannelIO();
        ManifestSnapshot s1 = new ManifestSnapshot(1L, 2L, 10L,
                List.of(new WalMeta(1L, false)), List.of());
        ManifestSnapshot s2 = new ManifestSnapshot(2L, 3L, 20L,
                List.of(new WalMeta(1L, true), new WalMeta(2L, false)),
                List.of(new TableMeta(1L, 1L, 10L, 5L, 4096L, 1)));

        long validOffset;
        try (DefaultManifestStore store = DefaultManifestStore.open(channel, TEST_PATH, s1)) {
            validOffset = store.writeOffset();
            store.commit(s2);
        }

        byte[] full = channel.toByteArray();
        for (int cut = (int) validOffset + 1; cut < full.length; cut++) {
            byte[] truncated = Arrays.copyOf(full, cut);
            InMemoryChannelIO tornChannel = new InMemoryChannelIO(truncated);
            try (DefaultManifestStore reopened = DefaultManifestStore.open(tornChannel, TEST_PATH, ManifestSnapshot.empty())) {
                assertThat(reopened.currentSnapshot()).isEqualTo(s1);
                assertThat(tornChannel.size()).isEqualTo(validOffset);
            }
        }
    }

    @Test
    @DisplayName("Opens and validates manifest-minimal.bin fixture directly with DefaultManifestStore")
    void testOpenManifestMinimalFixture() throws Exception {
        byte[] fixtureBytes;
        try (InputStream in = getClass().getResourceAsStream("/fixtures/manifest-minimal.bin")) {
            assertThat(in).isNotNull();
            fixtureBytes = in.readAllBytes();
        }

        InMemoryChannelIO channel = new InMemoryChannelIO(fixtureBytes);
        try (DefaultManifestStore store = DefaultManifestStore.open(channel, TEST_PATH, ManifestSnapshot.empty())) {
            ManifestSnapshot snap = store.currentSnapshot();
            assertThat(snap.epoch()).isEqualTo(1L);
            assertThat(snap.nextFileId()).isEqualTo(10L);
            assertThat(snap.highSequence()).isEqualTo(100L);
            assertThat(snap.wals()).containsExactly(new WalMeta(1L, true));
            assertThat(snap.tables()).containsExactly(new TableMeta(2L, 1L, 50L, 10L, 4096L, 0));
        }
    }

    @Test
    @DisplayName("Handles header-only manifest, unsupported version, corrupt tail CRC, and invalid payload bounds")
    void testAdditionalCorruptionAndEdgePaths() throws Exception {
        // 1. Unsupported version in header
        ByteBuffer badVerBuf = ByteBuffer.allocate(DefaultManifestStore.HEADER_SIZE).order(ByteOrder.BIG_ENDIAN);
        badVerBuf.putInt(DefaultManifestStore.MANIFEST_MAGIC);
        badVerBuf.putInt(99);
        badVerBuf.putInt(0);
        CRC32 verCrc = new CRC32();
        verCrc.update(badVerBuf.array(), 0, 12);
        badVerBuf.putInt((int) verCrc.getValue());
        assertThatThrownBy(() -> DefaultManifestStore.open(new InMemoryChannelIO(badVerBuf.array()), TEST_PATH, ManifestSnapshot.empty()))
                .isInstanceOf(CorruptedLogException.class)
                .hasMessageContaining("Unsupported MANIFEST version");

        // 2. Header-only manifest without frames commits defaultSnapshot
        ByteBuffer headerOnly = ByteBuffer.allocate(DefaultManifestStore.HEADER_SIZE).order(ByteOrder.BIG_ENDIAN);
        headerOnly.putInt(DefaultManifestStore.MANIFEST_MAGIC);
        headerOnly.putInt(DefaultManifestStore.FORMAT_VERSION);
        headerOnly.putInt(0);
        CRC32 hdrCrc = new CRC32();
        hdrCrc.update(headerOnly.array(), 0, 12);
        headerOnly.putInt((int) hdrCrc.getValue());
        ManifestSnapshot def = new ManifestSnapshot(7L, 8L, 9L, List.of(), List.of());
        try (DefaultManifestStore store = DefaultManifestStore.open(new InMemoryChannelIO(headerOnly.array()), TEST_PATH, def)) {
            assertThat(store.currentSnapshot()).isEqualTo(def);
        }

        // 3. EOF frame with corrupted CRC at last frame is truncated cleanly
        InMemoryChannelIO ch = new InMemoryChannelIO();
        ManifestSnapshot s1 = new ManifestSnapshot(1L, 2L, 10L, List.of(), List.of());
        ManifestSnapshot s2 = new ManifestSnapshot(2L, 3L, 20L, List.of(), List.of());
        long s1End;
        try (DefaultManifestStore store = DefaultManifestStore.open(ch, TEST_PATH, s1)) {
            s1End = store.writeOffset();
            store.commit(s2);
        }
        byte[] corruptEofCrc = ch.toByteArray();
        corruptEofCrc[corruptEofCrc.length - 1] ^= 0xFF;
        InMemoryChannelIO eofCrcChannel = new InMemoryChannelIO(corruptEofCrc);
        try (DefaultManifestStore reopened = DefaultManifestStore.open(eofCrcChannel, TEST_PATH, ManifestSnapshot.empty())) {
            assertThat(reopened.currentSnapshot()).isEqualTo(s1);
            assertThat(eofCrcChannel.size()).isEqualTo(s1End);
        }

        // 4. Mid-file frame with payloadLength < MIN_PAYLOAD_LEN throws CorruptedLogException
        byte[] midSmallLen = ch.toByteArray();
        ByteBuffer.wrap(midSmallLen).order(ByteOrder.BIG_ENDIAN).putInt(DefaultManifestStore.HEADER_SIZE, 4);
        assertThatThrownBy(() -> DefaultManifestStore.open(new InMemoryChannelIO(midSmallLen), TEST_PATH, ManifestSnapshot.empty()))
                .isInstanceOf(CorruptedLogException.class)
                .hasMessageContaining("Invalid payload length");

        // 5. Payload count mismatch (walCount < 0) throws CorruptedLogException
        InMemoryChannelIO chNeg = new InMemoryChannelIO();
        try (DefaultManifestStore store = DefaultManifestStore.open(chNeg, TEST_PATH, s1)) {}
        byte[] negCountBytes = chNeg.toByteArray();
        int frameOffset = DefaultManifestStore.HEADER_SIZE;
        int payloadLen = ByteBuffer.wrap(negCountBytes).order(ByteOrder.BIG_ENDIAN).getInt(frameOffset);
        ByteBuffer.wrap(negCountBytes).order(ByteOrder.BIG_ENDIAN).putInt(frameOffset + 4 + 24, -1); // walCount = -1
        CRC32 frameCrc = new CRC32();
        frameCrc.update(negCountBytes, frameOffset, 4 + payloadLen);
        ByteBuffer.wrap(negCountBytes).order(ByteOrder.BIG_ENDIAN).putInt(frameOffset + 4 + payloadLen, (int) frameCrc.getValue());
        assertThatThrownBy(() -> DefaultManifestStore.open(new InMemoryChannelIO(negCountBytes), TEST_PATH, ManifestSnapshot.empty()))
                .isInstanceOf(CorruptedLogException.class)
                .hasMessageContaining("Negative walCount or tableCount");
    }

    @Test
    @DisplayName("WalList rejects duplicate IDs and multiple unsealed WALs and supports full catalog transitions")
    void testWalListInvariants() {
        assertThatThrownBy(() -> WalList.of(List.of(new WalMeta(1L, true), new WalMeta(1L, false))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Duplicate walId");

        assertThatThrownBy(() -> WalList.of(List.of(new WalMeta(1L, false), new WalMeta(2L, false))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("at most one unsealed");

        WalList empty = WalList.empty();
        assertThat(WalList.of(List.of())).isSameAs(empty);
        assertThat(empty.isEmpty()).isTrue();
        assertThat(empty.size()).isZero();
        assertThat(empty.activeId()).isEmpty();
        assertThatThrownBy(empty::requireActiveId)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("No unsealed active WAL");
        assertThat(empty.withoutIds(Set.of(1L))).isSameAs(empty);

        WalList sealedOnly = WalList.of(List.of(new WalMeta(1L, true)));
        assertThat(sealedOnly.isEmpty()).isFalse();
        assertThat(sealedOnly.size()).isEqualTo(1);
        assertThat(sealedOnly.activeId()).isEmpty();
        assertThatThrownBy(sealedOnly::requireActiveId).isInstanceOf(IllegalStateException.class);
        assertThat(sealedOnly.sealAndAdd(2L).entries())
                .containsExactly(new WalMeta(1L, true), new WalMeta(2L, false));

        WalList list = WalList.empty().sealAndAdd(1L).sealAndAdd(2L);
        assertThat(list.entries()).containsExactly(new WalMeta(1L, true), new WalMeta(2L, false));
        assertThat(list.size()).isEqualTo(2);
        assertThat(list.isEmpty()).isFalse();
        assertThat(list.activeId()).hasValue(2L);
        assertThat(list.requireActiveId()).isEqualTo(2L);

        assertThatThrownBy(() -> list.sealAndAdd(1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("already exists");

        assertThat(list.withoutIds(Set.of())).isSameAs(list);
        assertThat(list.withoutIds(Set.of(1L)).entries()).containsExactly(new WalMeta(2L, false));
        assertThat(list.withoutIds(Set.of(1L, 2L))).isSameAs(WalList.empty());

        WalList equalList = WalList.of(List.of(new WalMeta(1L, true), new WalMeta(2L, false)));
        assertThat(list).isEqualTo(equalList);
        assertThat(list.hashCode()).isEqualTo(equalList.hashCode());
        assertThat(list).isNotEqualTo(sealedOnly);
        assertThat(list.equals("not a WalList")).isFalse();
        assertThat(list.toString()).contains("walId=1").contains("walId=2");
    }
}

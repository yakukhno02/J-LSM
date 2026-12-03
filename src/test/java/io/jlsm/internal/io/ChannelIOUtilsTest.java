package io.jlsm.internal.io;

import io.jlsm.api.ErrorCode;
import io.jlsm.api.StorageException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ChannelIOUtilsTest {

    @TempDir
    Path tempDir;

    @Test
    @DisplayName("Validates arguments for readFully and writeFully")
    void testArgumentValidation() {
        ChannelIO stub = new FixedReturnChannelIO(0, 0);
        ByteBuffer buf = ByteBuffer.allocate(4);

        assertThatThrownBy(() -> ChannelIOUtils.readFully(null, buf, 0L))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> ChannelIOUtils.readFully(stub, null, 0L))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> ChannelIOUtils.readFully(stub, buf, -1L))
                .isInstanceOf(IllegalArgumentException.class);

        assertThatThrownBy(() -> ChannelIOUtils.writeFully(null, buf, 0L))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> ChannelIOUtils.writeFully(stub, null, 0L))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> ChannelIOUtils.writeFully(stub, buf, -5L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("Handles partial non-failing read and write loops via FaultInjectingStorage")
    void testPartialTransfersLoopUntilComplete() throws IOException {
        FaultInjectingStorage storage = new FaultInjectingStorage();
        storage.setMaxWriteBytesPerCall(5);
        storage.setMaxReadBytesPerCall(7);

        byte[] payload = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ!".getBytes(StandardCharsets.UTF_8);
        Path file = tempDir.resolve("chunked.bin");

        try (ChannelIO ch = storage.createNew(file)) {
            ChannelIOUtils.writeFully(ch, ByteBuffer.wrap(payload), 0L);
        }
        assertThat(storage.writeCallCount()).isGreaterThan(5L);

        ByteBuffer readBack = ByteBuffer.allocate(payload.length);
        try (ChannelIO ch = storage.openRead(file)) {
            ChannelIOUtils.readFully(ch, readBack, 0L);
        }
        assertThat(storage.readCallCount()).isGreaterThan(5L);
        assertThat(readBack.array()).isEqualTo(payload);

        storage.reset();
        assertThat(storage.readCallCount()).isZero();
        assertThat(storage.writeCallCount()).isZero();
    }

    @Test
    @DisplayName("Throws EOFException / StorageException on negative or zero transfer progress and IOException")
    void testEofZeroProgressAndErrorTranslation() {
        ByteBuffer buf = ByteBuffer.allocate(16);

        ChannelIO eofChannel = new FixedReturnChannelIO(-1, -1);
        assertThatThrownBy(() -> ChannelIOUtils.readFully(eofChannel, buf.duplicate(), 0L))
                .isInstanceOf(EOFException.class);
        assertThatThrownBy(() -> ChannelIOUtils.writeFully(eofChannel, buf.duplicate(), 0L))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Unexpected end of channel");

        assertThatThrownBy(() -> ChannelIOUtils.readFullyOrThrowCorruption(
                eofChannel, buf.duplicate(), 4L, "Missing footer"))
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CORRUPTION))
                .hasMessageContaining("Missing footer");

        assertThatThrownBy(() -> ChannelIOUtils.readFullyOrThrowCorruption(
                eofChannel, buf.duplicate(), 4L, "   "))
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CORRUPTION))
                .hasMessageContaining("Unexpected end of channel");

        assertThatThrownBy(() -> ChannelIOUtils.readFullyStorage(
                eofChannel, buf.duplicate(), 4L, null))
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CORRUPTION));

        ChannelIO zeroChannel = new FixedReturnChannelIO(0, 0);
        assertThatThrownBy(() -> ChannelIOUtils.readFully(zeroChannel, buf.duplicate(), 0L))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Zero-byte read progress");
        assertThatThrownBy(() -> ChannelIOUtils.writeFully(zeroChannel, buf.duplicate(), 0L))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Zero-byte write progress");

        ChannelIO ioErrorChannel = new FixedReturnChannelIO(0, 0) {
            @Override
            public int read(ByteBuffer dst, long position) throws IOException {
                throw new IOException("simulated disk failure");
            }
        };
        assertThatThrownBy(() -> ChannelIOUtils.readFullyStorage(
                ioErrorChannel, buf.duplicate(), 12L, "Block read"))
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.IO))
                .hasMessageContaining("Block read failed at position 12");

        assertThatThrownBy(() -> ChannelIOUtils.readFullyStorage(
                ioErrorChannel, buf.duplicate(), 12L, ""))
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.IO))
                .hasMessageContaining("I/O error reading channel at position 12");
    }

    private static class FixedReturnChannelIO implements ChannelIO {
        private final int readReturn;
        private final int writeReturn;

        FixedReturnChannelIO(int readReturn, int writeReturn) {
            this.readReturn = readReturn;
            this.writeReturn = writeReturn;
        }

        @Override
        public int read(ByteBuffer dst, long position) throws IOException {
            return readReturn;
        }

        @Override
        public int write(ByteBuffer src, long position) throws IOException {
            return writeReturn;
        }

        @Override
        public long size() {
            return 0;
        }

        @Override
        public void truncate(long size) {
        }

        @Override
        public void force(boolean metaData) {
        }

        @Override
        public void close() {
        }
    }
}

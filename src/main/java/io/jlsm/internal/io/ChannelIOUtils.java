package io.jlsm.internal.io;

import io.jlsm.api.ErrorCode;
import io.jlsm.api.StorageException;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Objects;

/**
 * Shared positional transfer helpers for {@link ChannelIO}.
 * Loops until all remaining bytes in a buffer are read or written, handling short I/O transfers.
 */
public final class ChannelIOUtils {

    private ChannelIOUtils() {
    }

    /**
     * Reads from {@code channel} starting at {@code position} until {@code dst.hasRemaining()} is false.
     *
     * @param channel  source channel
     * @param dst      destination buffer
     * @param position non-negative starting byte offset
     * @throws EOFException             if the channel hits EOF ({@code read < 0}) before {@code dst} is filled
     * @throws IOException              if an underlying I/O error or zero-progress read occurs
     * @throws IllegalArgumentException if {@code position < 0}
     */
    public static void readFully(ChannelIO channel, ByteBuffer dst, long position) throws IOException {
        Objects.requireNonNull(channel, "channel cannot be null");
        Objects.requireNonNull(dst, "dst cannot be null");
        if (position < 0) {
            throw new IllegalArgumentException("position must be >= 0: " + position);
        }
        long currentPos = position;
        while (dst.hasRemaining()) {
            int read = channel.read(dst, currentPos);
            if (read < 0) {
                throw new EOFException("Unexpected end of channel reading at position " + currentPos);
            }
            if (read == 0) {
                throw new IOException("Zero-byte read progress on channel at position " + currentPos);
            }
            currentPos += read;
        }
    }

    /**
     * Reads fully from {@code channel} at {@code position}, translating premature {@link EOFException}
     * into a {@link StorageException} with {@link ErrorCode#CORRUPTION}.
     *
     * @param channel  source channel
     * @param dst      destination buffer
     * @param position non-negative starting byte offset
     * @param context  contextual prefix for the corruption error message
     * @throws StorageException if premature EOF occurs
     * @throws IOException      if any other I/O error occurs
     */
    public static void readFullyOrThrowCorruption(
            ChannelIO channel,
            ByteBuffer dst,
            long position,
            String context
    ) throws IOException, StorageException {
        try {
            readFully(channel, dst, position);
        } catch (EOFException e) {
            String msg = (context != null && !context.isBlank())
                    ? context + " (at offset " + position + ")"
                    : e.getMessage();
            throw new StorageException(ErrorCode.CORRUPTION, msg, e);
        }
    }

    /**
     * Reads fully from {@code channel} at {@code position}, translating premature {@link EOFException} into
     * {@link ErrorCode#CORRUPTION} and any other {@link IOException} into {@link ErrorCode#IO}.
     *
     * @param channel  source channel
     * @param dst      destination buffer
     * @param position non-negative starting byte offset
     * @param context  contextual prefix for error messages
     * @throws StorageException if EOF or an I/O error occurs
     */
    public static void readFullyStorage(
            ChannelIO channel,
            ByteBuffer dst,
            long position,
            String context
    ) throws StorageException {
        try {
            readFullyOrThrowCorruption(channel, dst, position, context);
        } catch (IOException e) {
            String msg = (context != null && !context.isBlank())
                    ? context + " failed at position " + position
                    : "I/O error reading channel at position " + position;
            throw new StorageException(ErrorCode.IO, msg, e);
        }
    }

    /**
     * Writes all remaining bytes of {@code src} to {@code channel} starting at {@code position}.
     *
     * @param channel  destination channel
     * @param src      source buffer
     * @param position non-negative starting byte offset
     * @throws IOException              if the channel returns negative/zero byte count or an I/O error occurs
     * @throws IllegalArgumentException if {@code position < 0}
     */
    public static void writeFully(ChannelIO channel, ByteBuffer src, long position) throws IOException {
        Objects.requireNonNull(channel, "channel cannot be null");
        Objects.requireNonNull(src, "src cannot be null");
        if (position < 0) {
            throw new IllegalArgumentException("position must be >= 0: " + position);
        }
        long currentPos = position;
        while (src.hasRemaining()) {
            int written = channel.write(src, currentPos);
            if (written < 0) {
                throw new IOException("Unexpected end of channel while writing at position " + currentPos);
            }
            if (written == 0) {
                throw new IOException("Zero-byte write progress on channel at position " + currentPos);
            }
            currentPos += written;
        }
    }
}

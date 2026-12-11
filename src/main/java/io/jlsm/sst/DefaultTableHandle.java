package io.jlsm.sst;

import io.jlsm.api.ErrorCode;
import io.jlsm.api.StorageException;
import io.jlsm.internal.io.ChannelIO;
import io.jlsm.internal.io.ChannelIOUtils;
import io.jlsm.internal.io.StorageIO;
import io.jlsm.internal.model.ByteKey;
import io.jlsm.internal.model.InternalRecord;
import io.jlsm.internal.model.RecordCursor;
import io.jlsm.internal.model.RangeTombstone;
import io.jlsm.manifest.TableMeta;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Standard implementation of {@link TableHandle} representing an open SSTable on disk.
 * Holds cached header, sparse index, and footer in memory, while streaming 4KB data blocks on demand.
 */
public final class DefaultTableHandle implements TableHandle {

    private static final System.Logger LOGGER = System.getLogger(DefaultTableHandle.class.getName());
    private static final int OWNER_BIT = 1;
    private static final int PIN_STEP = 2;

    private final ChannelIO channel;
    private final SSTableHeader header;
    private final Footer footer;
    private final SparseIndex sparseIndex;
    private final BloomFilter bloomFilter;
    private final long minSequence;
    private final long maxSequence;
    private final long fileSize;
    private final AtomicInteger refState = new AtomicInteger(OWNER_BIT);
    private volatile boolean closed;
    private volatile ByteKey cachedLastKey;
    private volatile List<RangeTombstone> cachedRangeTombstones;

    private DefaultTableHandle(
            ChannelIO channel,
            SSTableHeader header,
            Footer footer,
            SparseIndex sparseIndex,
            BloomFilter bloomFilter,
            long minSequence,
            long maxSequence,
            long fileSize,
            List<RangeTombstone> initialRangeTombstones
    ) {
        this.channel = channel;
        this.header = header;
        this.footer = footer;
        this.sparseIndex = sparseIndex;
        this.bloomFilter = bloomFilter;
        this.minSequence = minSequence;
        this.maxSequence = maxSequence;
        this.fileSize = fileSize;
        this.cachedRangeTombstones = initialRangeTombstones;
    }

    /**
     * Opens an SSTable from disk using the provided StorageIO and Path, without external manifest metadata.
     * Sequence bounds fall back to {@code [0, 0]} when empty or {@code [0, Long.MAX_VALUE]} when non-empty.
     */
    public static DefaultTableHandle open(StorageIO storageIO, Path file) throws StorageException {
        return openWithOptionalMeta(storageIO, file, null);
    }

    /**
     * Opens an SSTable from disk using the provided StorageIO, Path, and manifest {@link TableMeta}.
     */
    public static DefaultTableHandle open(StorageIO storageIO, Path file, TableMeta meta) throws StorageException {
        Objects.requireNonNull(meta, "meta cannot be null");
        return openWithOptionalMeta(storageIO, file, meta);
    }

    private static DefaultTableHandle openWithOptionalMeta(StorageIO storageIO, Path file, TableMeta meta)
            throws StorageException {
        Objects.requireNonNull(storageIO, "storageIO cannot be null");
        Objects.requireNonNull(file, "file cannot be null");

        ChannelIO channel;
        try {
            channel = storageIO.openRead(file);
        } catch (IOException e) {
            throw new StorageException(ErrorCode.IO, "Failed to open SSTable file: " + file, e);
        }

        try {
            return open(channel, meta);
        } catch (Exception e) {
            try {
                channel.close();
            } catch (IOException closeEx) {
                e.addSuppressed(closeEx);
            }
            if (e instanceof StorageException se) {
                throw se;
            }
            throw new StorageException(ErrorCode.IO, "Failed to read SSTable structures for file: " + file, e);
        }
    }

    /**
     * Opens an SSTable from an open ChannelIO and manifest TableMeta.
     */
    public static DefaultTableHandle open(ChannelIO channel, TableMeta meta) throws StorageException {
        Objects.requireNonNull(channel, "channel cannot be null");

        long size;
        try {
            size = channel.size();
        } catch (IOException e) {
            throw new StorageException(ErrorCode.IO, "Failed to inspect channel size", e);
        }

        if (size < SSTableHeader.HEADER_SIZE + Footer.FOOTER_SIZE) {
            throw new StorageException(ErrorCode.CORRUPTION,
                    "SSTable file size (" + size + " bytes) is smaller than required header + footer");
        }

        // 1. Read and decode 32-byte Common Header
        ByteBuffer headerBuf = readBuffer(channel, 0L, SSTableHeader.HEADER_SIZE);
        int headerFlags = headerBuf.getInt(20);
        SSTableHeader header = SSTableHeader.decode(headerBuf);
        List<RangeTombstone> initialRangeTombstones =
                ((headerFlags & SSTableHeader.FLAG_RANGE_TOMBSTONES_KNOWN) != 0
                        && (headerFlags & SSTableHeader.FLAG_HAS_RANGE_TOMBSTONES) == 0)
                        ? List.of()
                        : null;

        // 2. Read and decode 40-byte Footer
        Footer footer = Footer.decode(readBuffer(channel, size - Footer.FOOTER_SIZE, Footer.FOOTER_SIZE));

        // 3. Validate signedness and overflow-safe bounds from header & footer
        if (header.blockSize() <= 0
                || footer.blockCount() < 0
                || footer.indexLength() < 0
                || footer.totalRecordCount() < 0) {
            throw new StorageException(ErrorCode.CORRUPTION,
                    "Invalid negative or zero structural field in SSTable header/footer for fileSize " + size);
        }

        long maxDataAndMetaEnd = size - Footer.FOOTER_SIZE;
        long dataBytes = (long) footer.blockCount() * header.blockSize();
        if ((footer.blockCount() > 0 && dataBytes / header.blockSize() != footer.blockCount())
                || dataBytes > maxDataAndMetaEnd - SSTableHeader.HEADER_SIZE) {
            throw new StorageException(ErrorCode.CORRUPTION,
                    "Invalid data block span in footer: blockCount=" + footer.blockCount()
                            + ", blockSize=" + header.blockSize() + ", fileSize=" + size);
        }

        long dataEndOffset = SSTableHeader.HEADER_SIZE + dataBytes;
        if (footer.indexOffset() < dataEndOffset
                || footer.indexOffset() > maxDataAndMetaEnd
                || footer.indexLength() > maxDataAndMetaEnd - footer.indexOffset()
                || footer.indexLength() > Integer.MAX_VALUE) {
            throw new StorageException(ErrorCode.CORRUPTION,
                    "Invalid index bounds in footer: offset " + footer.indexOffset()
                            + ", length " + footer.indexLength() + ", file size " + size);
        }

        // 4. Read and decode optional Bloom Filter Block between Data Blocks and Sparse Index
        BloomFilter bloomFilter = null;
        if (footer.indexOffset() > dataEndOffset) {
            long bloomLength = footer.indexOffset() - dataEndOffset;
            if (bloomLength > Integer.MAX_VALUE) {
                throw new StorageException(ErrorCode.CORRUPTION, "Invalid BloomFilter block length: " + bloomLength);
            }
            bloomFilter = BloomFilter.decode(readBuffer(channel, dataEndOffset, (int) bloomLength));
        }

        // 5. Read and decode Sparse Index
        SparseIndex sparseIndex = SparseIndex.decode(readBuffer(channel, footer.indexOffset(), (int) footer.indexLength()));

        if (sparseIndex.blocks().size() != footer.blockCount()) {
            throw new StorageException(ErrorCode.CORRUPTION,
                    "Mismatch in block count between footer (" + footer.blockCount()
                            + ") and sparse index (" + sparseIndex.blocks().size() + ")");
        }

        long minSeq;
        long maxSeq;
        if (meta != null) {
            minSeq = meta.minSeq();
            maxSeq = meta.maxSeq();
        } else if (footer.totalRecordCount() == 0L) {
            minSeq = 0L;
            maxSeq = 0L;
        } else {
            minSeq = 0L;
            maxSeq = Long.MAX_VALUE;
        }

        return new DefaultTableHandle(
                channel, header, footer, sparseIndex, bloomFilter, minSeq, maxSeq, size, initialRangeTombstones);
    }

    @Override
    public long id() {
        return header.fileId();
    }

    @Override
    public long minSequence() {
        return minSequence;
    }

    @Override
    public long maxSequence() {
        return maxSequence;
    }

    @Override
    public long recordCount() {
        return footer.totalRecordCount();
    }

    @Override
    public long fileSize() {
        return fileSize;
    }

    @Override
    public long indexBytes() {
        return footer.indexLength() + (bloomFilter != null ? bloomFilter.serializedSizeBytes() : 0L);
    }

    public SSTableHeader header() {
        return header;
    }

    public Footer footer() {
        return footer;
    }

    public SparseIndex sparseIndex() {
        return sparseIndex;
    }

    public BloomFilter bloomFilter() {
        return bloomFilter;
    }

    public ChannelIO channel() {
        return channel;
    }

    @Override
    public boolean mightContain(ByteKey key) {
        Objects.requireNonNull(key, "key cannot be null");
        if (bloomFilter == null) {
            return true;
        }
        return bloomFilter.mightContain(key);
    }

    @Override
    public Optional<ByteKey> firstKey() {
        List<BlockMeta> blocks = sparseIndex.blocks();
        return blocks.isEmpty()
                ? Optional.empty()
                : Optional.of(ByteKey.copyOf(blocks.getFirst().firstKey()));
    }

    @Override
    public Optional<ByteKey> lastKey() throws StorageException {
        pinForOperation();
        try {
            if (cachedLastKey != null) {
                return Optional.of(cachedLastKey);
            }
            List<BlockMeta> blocks = sparseIndex.blocks();
            if (blocks.isEmpty()) {
                return Optional.empty();
            }
            BlockMeta lastBlock = blocks.getLast();
            final List<InternalRecord> records;
            try {
                records = DataBlockDecoder.readAndDecode(channel, lastBlock.blockOffset());
            } catch (IOException e) {
                throw new StorageException(ErrorCode.IO,
                        "I/O error reading last block of SSTable " + id() + " at offset " + lastBlock.blockOffset(), e);
            }
            if (records.isEmpty()) {
                throw new StorageException(ErrorCode.CORRUPTION,
                        "Last data block of SSTable " + id() + " contains zero records");
            }
            cachedLastKey = records.getLast().key();
            return Optional.of(cachedLastKey);
        } finally {
            unpin();
        }
    }

    @Override
    public void pin() {
        while (true) {
            int cur = refState.get();
            if (cur == 0) {
                throw new IllegalStateException("Cannot pin closed TableHandle for tableId " + id());
            }
            if (cur > Integer.MAX_VALUE - PIN_STEP) {
                throw new IllegalStateException("Too many active pins for tableId " + id());
            }
            if (refState.compareAndSet(cur, cur + PIN_STEP)) {
                return;
            }
        }
    }

    @Override
    public void unpin() {
        while (true) {
            int cur = refState.get();
            if ((cur >>> 1) == 0) {
                throw new IllegalStateException("Cannot unpin TableHandle with zero active pins for tableId " + id());
            }
            int next = cur - PIN_STEP;
            if (refState.compareAndSet(cur, next)) {
                if (next == 0) {
                    closeChannel();
                }
                return;
            }
        }
    }

    @Override
    public void close() {
        while (true) {
            int cur = refState.get();
            if ((cur & OWNER_BIT) == 0) {
                return;
            }
            int next = cur & ~OWNER_BIT;
            if (refState.compareAndSet(cur, next)) {
                if (next == 0) {
                    closeChannel();
                }
                return;
            }
        }
    }

    @Override
    public boolean isClosed() {
        return closed || refState.get() == 0;
    }

    @Override
    public List<RangeTombstone> rangeTombstones() throws StorageException {
        pinForOperation();
        try {
            if (cachedRangeTombstones != null) {
                return cachedRangeTombstones;
            }
            synchronized (this) {
                if (cachedRangeTombstones != null) {
                    return cachedRangeTombstones;
                }
                List<RangeTombstone> list = new ArrayList<>();
                try {
                    for (BlockMeta block : sparseIndex.blocks()) {
                        List<InternalRecord> records = DataBlockDecoder.readAndDecode(channel, block.blockOffset());
                        for (InternalRecord r : records) {
                            if (r instanceof InternalRecord.RangeDelete rd) {
                                list.add(rd.toRangeTombstone());
                            }
                        }
                    }
                } catch (IOException e) {
                    throw new StorageException(ErrorCode.IO,
                            "I/O error scanning range tombstones for SSTable " + id(), e);
                }
                cachedRangeTombstones = Collections.unmodifiableList(list);
                return cachedRangeTombstones;
            }
        } finally {
            unpin();
        }
    }

    /**
     * Performs an efficient point search in this SSTable for the given key using BloomFilter pruning
     * followed by binary search on SparseIndex.
     */
    @Override
    public Optional<InternalRecord> get(ByteKey key) throws StorageException {
        Objects.requireNonNull(key, "key cannot be null");
        pinForOperation();
        try {
            if (bloomFilter != null && !bloomFilter.mightContain(key)) {
                return Optional.empty();
            }

            // Check if key is strictly smaller than the first key of the entire SSTable
            Optional<ByteKey> minKey = firstKey();
            if (minKey.isEmpty() || key.compareTo(minKey.get()) < 0) {
                return Optional.empty();
            }

            List<BlockMeta> blocks = sparseIndex.blocks();
            int startIndex = SparseIndex.findFirstPossibleBlockIndex(key, blocks);
            if (startIndex < 0) {
                return Optional.empty();
            }

            InternalRecord best = null;
            for (int i = startIndex; i < blocks.size(); i++) {
                BlockMeta meta = blocks.get(i);
                if (i > startIndex && ByteKey.copyOf(meta.firstKey()).compareTo(key) > 0) {
                    break;
                }
                List<InternalRecord> records;
                try {
                    records = DataBlockDecoder.readAndDecode(channel, meta.blockOffset());
                } catch (IOException e) {
                    throw new StorageException(ErrorCode.IO,
                            "Failed to read data block at offset " + meta.blockOffset() + " for tableId: " + id(), e);
                }
                for (InternalRecord record : records) {
                    int cmp = record.key().compareTo(key);
                    if (cmp == 0) {
                        if (best == null || record.sequence() > best.sequence()) {
                            best = record;
                        }
                    } else if (cmp > 0) {
                        return Optional.ofNullable(best);
                    }
                }
            }
            return Optional.ofNullable(best);
        } finally {
            unpin();
        }
    }

    /**
     * Returns a {@link RecordCursor} streaming entries within {@code [fromKey, toKey)} from this SSTable.
     */
    @Override
    public RecordCursor scan(ByteKey fromKey, ByteKey toKey) throws StorageException {
        pinForOperation();
        try {
            return new SingleTableCursor(fromKey, toKey);
        } catch (Throwable t) {
            unpin();
            throw t;
        }
    }

    private void pinForOperation() throws StorageException {
        try {
            pin();
        } catch (IllegalStateException e) {
            throw new StorageException(ErrorCode.CLOSED, "TableHandle for tableId " + id() + " is closed", e);
        }
    }

    private void closeChannel() {
        closed = true;
        try {
            channel.close();
        } catch (IOException e) {
            LOGGER.log(System.Logger.Level.WARNING,
                    "Failed closing channel for SSTable handle " + header.fileId(), e);
        }
    }

    private static ByteBuffer readBuffer(ChannelIO channel, long offset, int length) throws StorageException {
        ByteBuffer buf = ByteBuffer.allocate(length).order(ByteOrder.BIG_ENDIAN);
        ChannelIOUtils.readFullyStorage(channel, buf, offset, "SSTable read");
        buf.flip();
        return buf;
    }

    private final class SingleTableCursor implements RecordCursor {
        private final ByteKey fromKey;
        private final ByteKey toKey;
        private int currentBlockIndex;
        private List<InternalRecord> currentBlockRecords;
        private int recordIndexInBlock;
        private InternalRecord currentRecord;
        private boolean cursorClosed;

        SingleTableCursor(ByteKey fromKey, ByteKey toKey) {
            this.fromKey = fromKey;
            this.toKey = toKey;

            List<BlockMeta> blocks = sparseIndex.blocks();
            if (blocks.isEmpty() || (fromKey != null && toKey != null && fromKey.compareTo(toKey) >= 0)) {
                this.currentBlockIndex = blocks.size(); // EOF
            } else if (fromKey == null) {
                this.currentBlockIndex = 0;
            } else {
                int start = SparseIndex.findFirstPossibleBlockIndex(fromKey, blocks);
                this.currentBlockIndex = Math.max(0, start);
            }
        }

        @Override
        public boolean advance() throws StorageException {
            if (cursorClosed) {
                throw new StorageException(ErrorCode.CLOSED, "SingleTableCursor is closed");
            }

            List<BlockMeta> blocks = sparseIndex.blocks();
            while (true) {
                if (currentBlockRecords == null || recordIndexInBlock >= currentBlockRecords.size()) {
                    if (currentBlockIndex >= blocks.size()) {
                        currentRecord = null;
                        return false;
                    }

                    BlockMeta meta = blocks.get(currentBlockIndex);
                    // Early exit if the entire block is >= toKey
                    if (toKey != null && ByteKey.copyOf(meta.firstKey()).compareTo(toKey) >= 0) {
                        currentRecord = null;
                        currentBlockIndex = blocks.size();
                        return false;
                    }

                    try {
                        currentBlockRecords = DataBlockDecoder.readAndDecode(channel, meta.blockOffset());
                    } catch (IOException e) {
                        throw new StorageException(ErrorCode.IO,
                                "Failed reading SSTable data block at offset " + meta.blockOffset(), e);
                    }
                    recordIndexInBlock = 0;
                    currentBlockIndex++;
                }

                while (recordIndexInBlock < currentBlockRecords.size()) {
                    InternalRecord candidate = currentBlockRecords.get(recordIndexInBlock++);
                    if (fromKey != null && candidate.key().compareTo(fromKey) < 0) {
                        continue;
                    }
                    if (toKey != null && candidate.key().compareTo(toKey) >= 0) {
                        currentRecord = null;
                        currentBlockIndex = blocks.size();
                        return false;
                    }
                    currentRecord = candidate;
                    return true;
                }
            }
        }

        @Override
        public InternalRecord current() {
            if (cursorClosed) {
                throw new IllegalStateException("Cursor is closed");
            }
            if (currentRecord == null) {
                throw new IllegalStateException("Cursor current() called before advance() or after EOF");
            }
            return currentRecord;
        }

        @Override
        public void close() {
            if (!cursorClosed) {
                cursorClosed = true;
                currentRecord = null;
                currentBlockRecords = null;
                unpin();
            }
        }
    }
}

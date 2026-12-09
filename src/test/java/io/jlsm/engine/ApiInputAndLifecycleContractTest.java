package io.jlsm.engine;

import io.jlsm.api.ClosableIterator;
import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.DurabilityMode;
import io.jlsm.api.Entry;
import io.jlsm.api.ErrorCode;
import io.jlsm.api.KVDatabase;
import io.jlsm.api.Snapshot;
import io.jlsm.api.StorageException;
import io.jlsm.api.WriteBatch;
import io.jlsm.internal.model.RecordLimits;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ApiInputAndLifecycleContractTest {

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("Empty keys and oversized keys or range bounds fail consistently with IllegalArgumentException across all entry points")
    void emptyAndOversizedKeysRejectedConsistentlyAcrossAllEntryPoints(@TempDir Path tempDir) throws Exception {
        byte[] empty = new byte[0];
        byte[] valid = bytes("k");
        byte[] oversized = new byte[RecordLimits.MAX_KEY_VALUE_TOTAL_BYTES + 1];

        try (KVDatabase db = KVDatabase.open(tempDir, DatabaseOptions.defaults());
             Snapshot snap = db.snapshot();
             WriteBatch batch = WriteBatch.create()) {

            // Empty key/bounds
            assertThatThrownBy(() -> db.put(empty, valid)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> db.get(empty)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> db.delete(empty)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> db.deleteRange(empty, bytes("z"))).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> db.deleteRange(bytes("a"), empty)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> db.scan(empty, null)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> db.scan(null, empty)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> snap.get(empty)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> snap.scan(empty, null)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> snap.scan(null, empty)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> batch.put(empty, valid)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> batch.delete(empty)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> batch.deleteRange(empty, bytes("z"))).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> batch.deleteRange(bytes("a"), empty)).isInstanceOf(IllegalArgumentException.class);

            // Oversized keys/bounds (> 4063 bytes)
            assertThatThrownBy(() -> db.put(oversized, empty)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> db.get(oversized)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> db.delete(oversized)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> db.deleteRange(new byte[2500], new byte[2500]))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("bounds");
            assertThatThrownBy(() -> db.scan(oversized, null)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> db.scan(null, oversized)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> snap.get(oversized)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> batch.put(oversized, empty)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> batch.delete(oversized)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> batch.deleteRange(new byte[2500], new byte[2500]))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("bounds");
        }
    }

    @Test
    @DisplayName("put() completes promptly without blocking after a large WriteBatch exceeds memtable threshold")
    void putAfterLargeBatchDoesNotBlockOnMemoryBackpressure(@TempDir Path tempDir) throws Exception {
        DatabaseOptions opts = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED);

        ExecutorService writer = Executors.newSingleThreadExecutor();
        try (KVDatabase db = KVDatabase.open(tempDir, opts)) {
            try (WriteBatch batch = WriteBatch.create()) {
                byte[] val = new byte[2000];
                for (int i = 0; i < 6500; i++) {
                    batch.put(bytes("b-" + i), val);
                }
                db.write(batch);
            }

            assertThat(db.metrics().flushCount()).isGreaterThanOrEqualTo(1L);

            Future<?> nextPut = writer.submit(() -> {
                db.put(bytes("after-batch"), bytes("ok"));
                return null;
            });
            try {
                nextPut.get(5, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                throw new AssertionError("Subsequent put() blocked after large batch flush", e);
            }
            assertThat(db.get(bytes("after-batch"))).isEqualTo(bytes("ok"));
        } finally {
            writer.shutdownNow();
        }
    }

    @Test
    @DisplayName("Concurrent scans strictly enforce maxOpenScans limit under Barrier contention")
    void concurrentScansStrictlyEnforceMaxOpenScans(@TempDir Path tempDir) throws Exception {
        int threads = 16;
        DatabaseOptions opts = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withMaxOpenScans(1);

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try (KVDatabase db = KVDatabase.open(tempDir, opts)) {
            db.put(bytes("k"), bytes("v"));

            for (int trial = 0; trial < 80; trial++) {
                CyclicBarrier start = new CyclicBarrier(threads);
                List<Future<Boolean>> futures = new ArrayList<>(threads);
                for (int i = 0; i < threads; i++) {
                    futures.add(pool.submit(() -> {
                        start.await(5, TimeUnit.SECONDS);
                        try (ClosableIterator<Entry> it = db.scan(null, null)) {
                            Thread.sleep(2);
                            return it.hasNext();
                        } catch (StorageException e) {
                            assertThat(e.code()).isEqualTo(ErrorCode.LIMIT_EXCEEDED);
                            return false;
                        }
                    }));
                }

                // Wait while only inside sequential wave? Assert no exception and activeScansCount resets to 0
                int succeeded = 0;
                for (Future<Boolean> f : futures) {
                    if (f.get(10, TimeUnit.SECONDS)) {
                        succeeded++;
                    }
                }
                assertThat(succeeded).isGreaterThanOrEqualTo(1);
                assertThat(db.metrics().activeScansCount()).isZero();
            }

            // Hold barrier inside scan so all threads overlap
            CyclicBarrier openBarrier = new CyclicBarrier(threads);
            java.util.concurrent.CountDownLatch releaseHolders = new java.util.concurrent.CountDownLatch(1);
            java.util.concurrent.CountDownLatch allResponded = new java.util.concurrent.CountDownLatch(threads);
            List<Future<Boolean>> wave = new ArrayList<>(threads);
            for (int i = 0; i < threads; i++) {
                wave.add(pool.submit(() -> {
                    openBarrier.await(5, TimeUnit.SECONDS);
                    ClosableIterator<Entry> cursor;
                    try {
                        cursor = db.scan(null, null);
                    } catch (StorageException e) {
                        assertThat(e.code()).isEqualTo(ErrorCode.LIMIT_EXCEEDED);
                        allResponded.countDown();
                        return false;
                    }
                    try (cursor) {
                        allResponded.countDown();
                        releaseHolders.await(5, TimeUnit.SECONDS);
                        return true;
                    }
                }));
            }
            assertThat(allResponded.await(5, TimeUnit.SECONDS)).isTrue();
            releaseHolders.countDown();
            int admitted = 0;
            for (Future<Boolean> f : wave) {
                if (f.get(5, TimeUnit.SECONDS)) {
                    admitted++;
                }
            }
            assertThat(admitted).isEqualTo(1);
            assertThat(db.metrics().activeScansCount()).isZero();
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    @DisplayName("Open db.scan and snapshot.scan iterators throw ErrorCode.CLOSED after database close, while closed DB rejects all public operations")
    void iteratorsAfterDatabaseCloseAndClosedDatabaseRejectOperations(@TempDir Path tempDir) throws Exception {
        KVDatabase db = KVDatabase.open(tempDir, DatabaseOptions.defaults());
        db.put(bytes("a"), bytes("1"));
        db.put(bytes("b"), bytes("2"));

        Snapshot openSnap = db.snapshot();
        ClosableIterator<Entry> openSnapIter = openSnap.scan(null, null);
        ClosableIterator<Entry> alreadyClosedSnapIter = openSnap.scan(null, null);
        alreadyClosedSnapIter.close();

        ClosableIterator<Entry> openDbIter = db.scan(null, null);
        ClosableIterator<Entry> alreadyClosedDbIter = db.scan(null, null);
        alreadyClosedDbIter.close();

        db.close();

        // Already-closed iterators before db.close keep closed-iterator contract
        assertThat(alreadyClosedSnapIter.hasNext()).isFalse();
        assertThatThrownBy(alreadyClosedSnapIter::next).isInstanceOf(NoSuchElementException.class);
        assertThat(alreadyClosedDbIter.hasNext()).isFalse();
        assertThatThrownBy(alreadyClosedDbIter::next).isInstanceOf(NoSuchElementException.class);

        // Iterators left open across db.close throw StorageException(CLOSED)
        assertThatThrownBy(openDbIter::hasNext)
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CLOSED));
        assertThatThrownBy(openDbIter::next)
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CLOSED));

        assertThatThrownBy(openSnapIter::hasNext)
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CLOSED));
        assertThatThrownBy(openSnapIter::next)
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CLOSED));

        // All public operations on closed DB throw ErrorCode.CLOSED
        assertThatThrownBy(() -> db.get(bytes("a")))
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CLOSED));
        assertThatThrownBy(() -> db.put(bytes("c"), bytes("3")))
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CLOSED));
        assertThatThrownBy(() -> db.delete(bytes("a")))
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CLOSED));
        assertThatThrownBy(() -> db.deleteRange(bytes("a"), bytes("z")))
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CLOSED));
        try (WriteBatch batch = WriteBatch.create()) {
            batch.put(bytes("c"), bytes("3"));
            assertThatThrownBy(() -> db.write(batch))
                    .isInstanceOf(StorageException.class)
                    .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CLOSED));
        }
        assertThatThrownBy(() -> db.scan(null, null))
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CLOSED));
        assertThatThrownBy(db::snapshot)
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CLOSED));
        assertThatThrownBy(db::sync)
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CLOSED));
        assertThatThrownBy(() -> db.backup(tempDir.resolve("backup")))
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CLOSED));
        assertThatThrownBy(db::metrics)
                .isInstanceOf(StorageException.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.CLOSED));
    }
}

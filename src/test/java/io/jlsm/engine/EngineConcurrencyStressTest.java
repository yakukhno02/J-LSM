package io.jlsm.engine;

import io.jlsm.api.ClosableIterator;
import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.DurabilityMode;
import io.jlsm.api.Entry;
import io.jlsm.api.ErrorCode;
import io.jlsm.api.StorageException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

class EngineConcurrencyStressTest {

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String asString(byte[] b) {
        return b == null ? null : new String(b, StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("Stress: concurrent writers with disjoint-prefix model, readers, scanner, and compaction without lost updates")
    void testConcurrentReadWriteCompactionStress(@TempDir Path tempDir) throws Exception {
        DatabaseOptions options = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withMemtableBytes(4096L)
                .withCompactionTrigger(2)
                .withMaxOpenScans(100)
                .withMaxSnapshotBytes(32L * 1024 * 1024)
                .withMaxIndexBytes(8L * 1024 * 1024);

        try (DefaultStorageEngine engine = EngineTestSupport.openEngine(tempDir, options)) {
            int numWriters = 3;
            int numReaders = 2;
            int numScanners = 1;
            int numCompactors = 1;
            int totalThreads = numWriters + numReaders + numScanners + numCompactors;

            CyclicBarrier barrier = new CyclicBarrier(totalThreads);
            AtomicBoolean stopFlag = new AtomicBoolean(false);
            ExecutorService executor = Executors.newFixedThreadPool(totalThreads);
            List<Future<Void>> futures = new ArrayList<>();
            List<Map<String, String>> expectedPerWriter = new ArrayList<>();
            for (int w = 0; w < numWriters; w++) {
                expectedPerWriter.add(new HashMap<>());
            }

            int keyPoolSize = 50;

            // 1. Writer threads: each owns a disjoint prefix (w{writerId}_) so its final state is exact
            for (int w = 0; w < numWriters; w++) {
                final int writerId = w;
                final Map<String, String> model = expectedPerWriter.get(w);
                futures.add(executor.submit(() -> {
                    barrier.await();
                    int iteration = 0;
                    while (!stopFlag.get()) {
                        int keyNum = iteration % keyPoolSize;
                        String keyStr = String.format("w%d_key_%04d", writerId, keyNum);
                        byte[] key = bytes(keyStr);
                        if (iteration % 7 == 0) {
                            engine.delete(key);
                            model.remove(keyStr);
                        } else {
                            String valStr = String.format("val_w%d_iter_%06d", writerId, iteration);
                            engine.put(key, bytes(valStr));
                            model.put(keyStr, valStr);
                        }
                        iteration++;
                        if ((iteration & 63) == 0) {
                            Thread.yield();
                        }
                    }
                    return null;
                }));
            }

            // 2. Reader threads
            for (int r = 0; r < numReaders; r++) {
                futures.add(executor.submit(() -> {
                    barrier.await();
                    int iteration = 0;
                    while (!stopFlag.get()) {
                        int writerId = iteration % numWriters;
                        int keyNum = iteration % keyPoolSize;
                        byte[] key = bytes(String.format("w%d_key_%04d", writerId, keyNum));
                        byte[] val = engine.get(key);
                        if (val != null) {
                            String s = asString(val);
                            assertThat(s).startsWith("val_w");
                        }
                        iteration++;
                    }
                    return null;
                }));
            }

            // 3. Scanner thread
            for (int s = 0; s < numScanners; s++) {
                futures.add(executor.submit(() -> {
                    barrier.await();
                    while (!stopFlag.get()) {
                        try (ClosableIterator<Entry> it = engine.scan(null, null)) {
                            byte[] prevKey = null;
                            while (it.hasNext()) {
                                Entry entry = it.next();
                                assertThat(entry.key()).isNotNull();
                                assertThat(entry.value()).isNotNull();
                                if (prevKey != null) {
                                    assertThat(Arrays.compareUnsigned(prevKey, entry.key())).isLessThan(0);
                                }
                                prevKey = entry.key();
                            }
                        }
                        Thread.sleep(10);
                    }
                    return null;
                }));
            }

            // 4. Compactor / Flusher thread (do not swallow unexpected exceptions)
            futures.add(executor.submit(() -> {
                barrier.await();
                while (!stopFlag.get()) {
                    try {
                        engine.rotateMemTable();
                        engine.flushImmutableMemTable();
                        engine.triggerCompactionSync();
                    } catch (StorageException e) {
                        if (e.code() != ErrorCode.CLOSED) {
                            throw e;
                        }
                    }
                    Thread.sleep(20);
                }
                return null;
            }));

            // Let threads run concurrently for 2.5 seconds
            Thread.sleep(2500);
            stopFlag.set(true);

            executor.shutdown();
            assertThat(executor.awaitTermination(15, TimeUnit.SECONDS)).isTrue();

            for (Future<Void> f : futures) {
                f.get(); // Propagate any assertions or unexpected exceptions
            }

            // Verify zero lost updates or phantom keys against every writer's model
            Map<String, String> fullExpected = new HashMap<>();
            for (int w = 0; w < numWriters; w++) {
                Map<String, String> model = expectedPerWriter.get(w);
                for (int k = 0; k < keyPoolSize; k++) {
                    String keyStr = String.format("w%d_key_%04d", w, k);
                    String expectedVal = model.get(keyStr);
                    byte[] actual = engine.get(bytes(keyStr));
                    if (expectedVal == null) {
                        assertThat(actual).as("Deleted key %s must stay absent", keyStr).isNull();
                    } else {
                        assertThat(asString(actual)).as("Committed key %s value mismatch", keyStr).isEqualTo(expectedVal);
                    }
                }
                fullExpected.putAll(model);
            }

            Map<String, String> fullActual = new HashMap<>();
            try (ClosableIterator<Entry> it = engine.scan(null, null)) {
                while (it.hasNext()) {
                    Entry e = it.next();
                    fullActual.put(asString(e.key()), asString(e.value()));
                }
            }
            assertThat(fullActual).isEqualTo(fullExpected);

            // Quiesce background compaction tasks before checking strict disk/manifest match
            engine.awaitBackgroundTasks();
            EngineInvariantValidator.validateAll(engine);
        }
    }
}

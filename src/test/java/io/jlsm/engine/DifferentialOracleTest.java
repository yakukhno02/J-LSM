package io.jlsm.engine;

import io.jlsm.api.ClosableIterator;
import io.jlsm.api.CompactionStrategy;
import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.DurabilityMode;
import io.jlsm.api.Entry;
import io.jlsm.api.Snapshot;
import io.jlsm.api.WriteBatch;
import io.jlsm.oracle.ByteArrayMapOracle;
import io.jlsm.oracle.ByteArrayMapOracle.OracleEntry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

class DifferentialOracleTest {

    private record OpenSnapshotCheck(Snapshot snapshot, ByteArrayMapOracle oracle) {}

    @ParameterizedTest
    @EnumSource(CompactionStrategy.class)
    @DisplayName("D-01: Differential test running 100,000 mixed operations (put/delete/deleteRange/batch/snapshot/reopen) against independent ByteArrayMapOracle")
    void testD01DifferentialExecutionAgainstOracle(CompactionStrategy strategy, @TempDir Path tempDir) throws Exception {
        DatabaseOptions options = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withMemtableBytes(32L * 1024)
                .withCompactionTrigger(4)
                .withMaxOpenScans(8)
                .withMaxSnapshotBytes(8L * 1024 * 1024)
                .withMaxIndexBytes(32L * 1024 * 1024)
                .withMaxLiveTables(16)
                .withCompactionStrategy(strategy);

        ByteArrayMapOracle oracle = new ByteArrayMapOracle();
        Random random = new Random(42L + strategy.ordinal());

        int totalOperations = 100_000;
        int keyPoolSize = 3_000;

        byte[][] keyPool = new byte[keyPoolSize][];
        for (int i = 0; i < keyPoolSize; i++) {
            if (i < 1000) {
                keyPool[i] = String.format("key_%05d", i).getBytes(StandardCharsets.UTF_8);
            } else if (i < 2000) {
                keyPool[i] = String.format("key_%05d/sub_%d", i % 1000, i % 5).getBytes(StandardCharsets.UTF_8);
            } else if (i == 2000) {
                keyPool[i] = new byte[]{0x01};
            } else if (i == 2001) {
                keyPool[i] = new byte[]{0x7F};
            } else if (i == 2002) {
                keyPool[i] = new byte[]{(byte) 0x80};
            } else if (i == 2003) {
                keyPool[i] = new byte[]{(byte) 0xFF};
            } else {
                byte[] hk = new byte[4];
                hk[0] = (byte) (0x80 + (i % 120));
                hk[1] = (byte) ((i >> 4) & 0xFF);
                hk[2] = (byte) (i & 0xFF);
                hk[3] = (byte) 0xAA;
                keyPool[i] = hk;
            }
        }
        Arrays.sort(keyPool, Arrays::compareUnsigned);

        List<OpenSnapshotCheck> openSnapshots = new ArrayList<>();
        DefaultStorageEngine engine = EngineTestSupport.openEngine(tempDir, options);
        try {
            for (int op = 0; op < totalOperations; op++) {
                int keyNum = random.nextInt(keyPoolSize);
                byte[] key = keyPool[keyNum];
                int opType = random.nextInt(100);

                if (opType < 40) {
                    byte[] value = (op % 10 == 0)
                            ? new byte[0]
                            : (op % 250 == 0)
                                    ? repeatedValue(op, 1900)
                                    : String.format("val_%05d_%08d", keyNum, op).getBytes(StandardCharsets.UTF_8);
                    engine.put(key, value);
                    oracle.put(key, value);
                } else if (opType < 56) {
                    engine.delete(key);
                    oracle.delete(key);
                } else if (opType < 60) {
                    int idxA = random.nextInt(keyPoolSize - 1);
                    int span = 1 + random.nextInt(Math.min(12, keyPoolSize - 1 - idxA));
                    byte[] from = keyPool[idxA];
                    byte[] to = keyPool[idxA + span];
                    if (Arrays.compareUnsigned(from, to) < 0) {
                        engine.deleteRange(from, to);
                        oracle.deleteRange(from, to);
                    }
                } else if (opType < 66) {
                    int batchOps = 1 + random.nextInt(4);
                    try (WriteBatch batch = WriteBatch.create()) {
                        for (int b = 0; b < batchOps; b++) {
                            int bIdx = random.nextInt(keyPoolSize);
                            byte[] bKey = keyPool[bIdx];
                            int kindPick = random.nextInt(10);
                            if (kindPick < 6) {
                                byte[] bVal = String.format("bval_%d_%d", op, b).getBytes(StandardCharsets.UTF_8);
                                batch.put(bKey, bVal);
                                oracle.put(bKey, bVal);
                            } else if (kindPick < 9) {
                                batch.delete(bKey);
                                oracle.delete(bKey);
                            } else {
                                int a = random.nextInt(keyPoolSize - 1);
                                byte[] from = keyPool[a];
                                byte[] to = keyPool[Math.min(keyPoolSize - 1, a + 1 + random.nextInt(5))];
                                if (Arrays.compareUnsigned(from, to) < 0) {
                                    batch.deleteRange(from, to);
                                    oracle.deleteRange(from, to);
                                }
                            }
                        }
                        engine.write(batch);
                    }
                } else if (opType < 68) {
                    if (openSnapshots.size() >= 3) {
                        OpenSnapshotCheck oldest = openSnapshots.removeFirst();
                        verifySnapshotPointAndScan(oldest, keyPool[keyNum], null, null);
                        oldest.snapshot().close();
                    }
                    openSnapshots.add(new OpenSnapshotCheck(engine.snapshot(), oracle.snapshot()));
                } else if (opType < 98) {
                    byte[] dbVal = engine.get(key);
                    byte[] oracleVal = oracle.get(key);
                    assertThat(dbVal)
                            .as("Point lookup mismatch at op %d (strategy=%s)", op, strategy)
                            .isEqualTo(oracleVal);
                } else {
                    int fromNum = random.nextInt(keyPoolSize);
                    int toNum = random.nextInt(keyPoolSize);
                    byte[] fromKey = keyPool[Math.min(fromNum, toNum)];
                    byte[] toKey = keyPool[Math.max(fromNum, toNum)];
                    assertScanMatches(engine, oracle, fromKey, toKey);

                    if (!openSnapshots.isEmpty()) {
                        OpenSnapshotCheck snapCheck = openSnapshots.get(random.nextInt(openSnapshots.size()));
                        verifySnapshotPointAndScan(snapCheck, keyPool[keyNum], fromKey, toKey);
                    }
                }

                if (op > 0 && op % 10_000 == 0) {
                    for (OpenSnapshotCheck snapCheck : openSnapshots) {
                        verifySnapshotPointAndScan(snapCheck, keyPool[keyNum], null, null);
                    }
                    closeAllSnapshots(openSnapshots);
                    engine.rotateMemTable();
                    engine.flushImmutableMemTable();
                    engine.triggerCompactionSync();
                    EngineInvariantValidator.validateAll(engine);
                }

                if (op > 0 && op % 25_000 == 0) {
                    closeAllSnapshots(openSnapshots);
                    engine.close();
                    engine = EngineTestSupport.openEngine(tempDir, options);
                }
            }
            assertThat(engine.metrics().flushCount()).isGreaterThan(0);
        } finally {
            closeAllSnapshots(openSnapshots);
            engine.close();
        }

        try (DefaultStorageEngine reopened = EngineTestSupport.openEngine(tempDir, options)) {
            assertThat(reopened.metrics().liveTablesCount()).isGreaterThan(0);
            EngineInvariantValidator.validateAll(reopened);

            for (int k = 0; k < keyPoolSize; k++) {
                byte[] key = keyPool[k];
                assertThat(reopened.get(key))
                        .as("Final point mismatch for key index %d (%s)", k, strategy)
                        .isEqualTo(oracle.get(key));
            }
            assertScanMatches(reopened, oracle, null, null);
        }
    }

    @Test
    @DisplayName("D-02: Comprehensive range scan differential test with range deletes against ByteArrayMapOracle")
    void testD02RangeScanDifferentialAgainstOracle(@TempDir Path tempDir) throws Exception {
        DatabaseOptions options = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withMemtableBytes(16L * 1024)
                .withCompactionTrigger(3)
                .withMaxOpenScans(4)
                .withMaxSnapshotBytes(8L * 1024 * 1024)
                .withMaxIndexBytes(32L * 1024 * 1024)
                .withMaxLiveTables(16);

        ByteArrayMapOracle oracle = new ByteArrayMapOracle();
        Random random = new Random(12345);

        try (DefaultStorageEngine engine = EngineTestSupport.openEngine(tempDir, options)) {
            for (int i = 0; i < 2000; i++) {
                if (i > 0 && i % 400 == 0) {
                    int a = random.nextInt(4900);
                    int b = a + 1 + random.nextInt(100);
                    byte[] from = String.format("user_%06d", a).getBytes(StandardCharsets.UTF_8);
                    byte[] to = String.format("user_%06d", b).getBytes(StandardCharsets.UTF_8);
                    engine.deleteRange(from, to);
                    oracle.deleteRange(from, to);
                    continue;
                }
                byte[] k = String.format("user_%06d", random.nextInt(5000)).getBytes(StandardCharsets.UTF_8);
                if (random.nextDouble() < 0.25) {
                    engine.delete(k);
                    oracle.delete(k);
                } else {
                    byte[] v = String.format("data_%06d", i).getBytes(StandardCharsets.UTF_8);
                    engine.put(k, v);
                    oracle.put(k, v);
                }
            }

            for (int s = 0; s < 100; s++) {
                int k1 = random.nextInt(5000);
                int k2 = random.nextInt(5000);
                byte[] from = String.format("user_%06d", Math.min(k1, k2)).getBytes(StandardCharsets.UTF_8);
                byte[] to = String.format("user_%06d", Math.max(k1, k2)).getBytes(StandardCharsets.UTF_8);
                assertScanMatches(engine, oracle, from, to);
            }
            EngineInvariantValidator.validateAll(engine);
        }
    }

    @ParameterizedTest
    @EnumSource(CompactionStrategy.class)
    @DisplayName("D-03: Multi-seed differential fuzz across blocks/levels with large payloads and range deletes")
    void testMultiSeedDifferentialWithLargeRecordsAndRangeDeletes(CompactionStrategy strategy, @TempDir Path root) throws Exception {
        DatabaseOptions options = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withMemtableBytes(2048L)
                .withCompactionTrigger(2)
                .withMaxLiveTables(16)
                .withCompactionStrategy(strategy);

        for (long seed = 101L; seed <= 104L; seed++) {
            Path runDir = Files.createDirectory(root.resolve("seed-" + seed + "-" + strategy));
            Random rng = new Random(seed);
            ByteArrayMapOracle oracle = new ByteArrayMapOracle();

            byte[][] keys = new byte[40][];
            for (int i = 0; i < keys.length; i++) {
                if (i == 0) {
                    keys[i] = new byte[]{(byte) 0x80};
                } else if (i % 7 == 0) {
                    byte[] longKey = new byte[1500];
                    Arrays.fill(longKey, (byte) ('a' + (i % 20)));
                    longKey[1499] = (byte) i;
                    keys[i] = longKey;
                } else {
                    keys[i] = String.format("k_%02d", i).getBytes(StandardCharsets.UTF_8);
                }
            }
            Arrays.sort(keys, Arrays::compareUnsigned);

            DefaultStorageEngine engine = EngineTestSupport.openEngine(runDir, options);
            try {
                for (int step = 0; step < 300; step++) {
                    int idx = rng.nextInt(keys.length);
                    byte[] k = keys[idx];
                    int action = rng.nextInt(100);
                    if (action < 45) {
                        int valSize = switch (rng.nextInt(4)) {
                            case 0 -> 0;
                            case 1 -> 20;
                            case 2 -> 250;
                            default -> 2100;
                        };
                        byte[] v = repeatedValue(step, valSize);
                        engine.put(k, v);
                        oracle.put(k, v);
                    } else if (action < 60) {
                        engine.delete(k);
                        oracle.delete(k);
                    } else if (action < 75) {
                        int fromIdx = rng.nextInt(keys.length - 1);
                        int toIdx = fromIdx + 1 + rng.nextInt(keys.length - 1 - fromIdx);
                        engine.deleteRange(keys[fromIdx], keys[toIdx]);
                        oracle.deleteRange(keys[fromIdx], keys[toIdx]);
                    } else if (action < 85) {
                        try (WriteBatch batch = WriteBatch.create()) {
                            for (int b = 0; b < 3; b++) {
                                byte[] bk = keys[rng.nextInt(keys.length)];
                                byte[] bv = repeatedValue(step + b, 32);
                                batch.put(bk, bv);
                                oracle.put(bk, bv);
                            }
                            engine.write(batch);
                        }
                    } else if (action < 92) {
                        try (Snapshot snap = engine.snapshot()) {
                            assertThat(snap.get(k)).isEqualTo(oracle.get(k));
                        }
                    } else {
                        engine.close();
                        engine = EngineTestSupport.openEngine(runDir, options);
                    }
                }
                engine.awaitBackgroundTasks();
                assertScanMatches(engine, oracle, null, null);
                for (byte[] k : keys) {
                    assertThat(engine.get(k)).isEqualTo(oracle.get(k));
                }
                EngineInvariantValidator.validateAll(engine);
            } finally {
                engine.close();
            }
        }
    }

    private static void verifySnapshotPointAndScan(
            OpenSnapshotCheck snapCheck,
            byte[] key,
            byte[] fromKey,
            byte[] toKey
    ) throws Exception {
        assertThat(snapCheck.snapshot().get(key)).isEqualTo(snapCheck.oracle().get(key));
        if (fromKey != null && toKey != null) {
            List<OracleEntry> expected = snapCheck.oracle().scan(fromKey, toKey);
            List<Entry> actual = new ArrayList<>();
            try (ClosableIterator<Entry> it = snapCheck.snapshot().scan(fromKey, toKey)) {
                while (it.hasNext()) {
                    actual.add(it.next());
                }
            }
            assertEntriesEqual(actual, expected);
        }
    }

    private static void assertScanMatches(
            DefaultStorageEngine engine,
            ByteArrayMapOracle oracle,
            byte[] fromKey,
            byte[] toKey
    ) throws Exception {
        List<OracleEntry> expected = oracle.scan(fromKey, toKey);
        List<Entry> actual = new ArrayList<>();
        try (ClosableIterator<Entry> it = engine.scan(fromKey, toKey)) {
            while (it.hasNext()) {
                actual.add(it.next());
            }
        }
        assertEntriesEqual(actual, expected);
    }

    private static void assertEntriesEqual(List<Entry> actual, List<OracleEntry> expected) {
        assertThat(actual).hasSameSizeAs(expected);
        for (int i = 0; i < expected.size(); i++) {
            assertThat(actual.get(i).key()).isEqualTo(expected.get(i).key());
            assertThat(actual.get(i).value()).isEqualTo(expected.get(i).value());
        }
    }

    private static void closeAllSnapshots(List<OpenSnapshotCheck> openSnapshots) {
        for (OpenSnapshotCheck s : openSnapshots) {
            try {
                s.snapshot().close();
            } catch (Exception ignored) {
            }
        }
        openSnapshots.clear();
    }

    private static byte[] repeatedValue(int seed, int length) {
        if (length == 0) {
            return new byte[0];
        }
        byte[] v = new byte[length];
        Arrays.fill(v, (byte) ('A' + (Math.abs(seed) % 26)));
        v[0] = (byte) (seed & 0xFF);
        return v;
    }
}

package io.jlsm.property;

import io.jlsm.api.ClosableIterator;
import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.DurabilityMode;
import io.jlsm.api.Entry;
import io.jlsm.api.KVDatabase;
import io.jlsm.api.WriteBatch;
import io.jlsm.oracle.ByteArrayMapOracle;
import io.jlsm.oracle.ByteArrayMapOracle.OracleEntry;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class WriteBatchPropertyTest {

    public enum ItemKind { PUT, DELETE, DELETE_RANGE }

    public record BatchItem(ItemKind kind, byte[] key, byte[] toKey, byte[] value) {}

    @Provide
    public Arbitrary<BatchItem> batchItems() {
        Arbitrary<ItemKind> kindArb = Arbitraries.frequencyOf(
                net.jqwik.api.Tuple.of(5, Arbitraries.just(ItemKind.PUT)),
                net.jqwik.api.Tuple.of(3, Arbitraries.just(ItemKind.DELETE)),
                net.jqwik.api.Tuple.of(2, Arbitraries.just(ItemKind.DELETE_RANGE))
        );

        return Combinators.combine(
                kindArb,
                PropertyGenerators.weightedValidKeys(),
                PropertyGenerators.weightedValidKeys(),
                PropertyGenerators.weightedValues()
        ).as(BatchItem::new);
    }

    @Provide
    public Arbitrary<List<List<BatchItem>>> batchWorkloads() {
        return batchItems()
                .list()
                .ofMinSize(1)
                .ofMaxSize(15)
                .list()
                .ofMinSize(1)
                .ofMaxSize(8);
    }

    @Property(tries = 25, seed = "7484429180056379034")
    void p06BatchExecutionEquivalenceRegressionSeed(@ForAll("batchWorkloads") List<List<BatchItem>> workload) throws Exception {
        runBatchExecutionCheck(workload);
    }

    @Property(tries = 35)
    void p06BatchExecutionEquivalenceWithRangeDeleteAndReopen(@ForAll("batchWorkloads") List<List<BatchItem>> workload) throws Exception {
        runBatchExecutionCheck(workload);
    }

    private void runBatchExecutionCheck(List<List<BatchItem>> workload) throws Exception {
        Path tempDir = Files.createTempDirectory("jlsm-batch-prop-");
        DatabaseOptions options = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withMemtableBytes(4096L);
        ByteArrayMapOracle oracle = new ByteArrayMapOracle();

        try {
            List<byte[]> allKeys = new ArrayList<>();
            try (KVDatabase db = KVDatabase.open(tempDir, options)) {
                for (List<BatchItem> batchData : workload) {
                    try (WriteBatch batch = WriteBatch.create()) {
                        int ops = 0;
                        for (BatchItem item : batchData) {
                            allKeys.add(item.key());
                            switch (item.kind()) {
                                case PUT -> {
                                    batch.put(item.key(), item.value());
                                    oracle.put(item.key(), item.value());
                                    ops++;
                                }
                                case DELETE -> {
                                    batch.delete(item.key());
                                    oracle.delete(item.key());
                                    ops++;
                                }
                                case DELETE_RANGE -> {
                                    int cmp = Arrays.compareUnsigned(item.key(), item.toKey());
                                    byte[] from;
                                    byte[] to;
                                    if (cmp != 0) {
                                        from = cmp < 0 ? item.key() : item.toKey();
                                        to = cmp < 0 ? item.toKey() : item.key();
                                    } else {
                                        from = item.key();
                                        to = Arrays.copyOf(from, from.length + 1);
                                        to[from.length] = 0x01;
                                    }
                                    allKeys.add(from);
                                    allKeys.add(to);
                                    batch.deleteRange(from, to);
                                    oracle.deleteRange(from, to);
                                    ops++;
                                }
                            }
                        }
                        if (ops > 0) {
                            db.write(batch);
                        }
                    }
                }
            }

            try (KVDatabase reopened = KVDatabase.open(tempDir, options)) {
                for (byte[] key : allKeys) {
                    assertThat(reopened.get(key)).isEqualTo(oracle.get(key));
                }

                List<OracleEntry> oracleEntries = oracle.scan(null, null);
                List<Entry> actualEntries = new ArrayList<>();
                try (ClosableIterator<Entry> it = reopened.scan(null, null)) {
                    while (it.hasNext()) {
                        actualEntries.add(it.next());
                    }
                }

                assertThat(actualEntries.size()).isEqualTo(oracleEntries.size());
                for (int i = 0; i < oracleEntries.size(); i++) {
                    assertThat(actualEntries.get(i).key()).isEqualTo(oracleEntries.get(i).key());
                    assertThat(actualEntries.get(i).value()).isEqualTo(oracleEntries.get(i).value());
                }
            }
        } finally {
            deleteRecursively(tempDir);
        }
    }

    @Property(tries = 25, seed = "-9166871325391999229")
    void p06BatchInternalOrderPreservation(@ForAll("batchItems") BatchItem item1, @ForAll("batchItems") BatchItem item2) throws Exception {
        Path tempDir = Files.createTempDirectory("jlsm-batch-order-");
        DatabaseOptions options = DatabaseOptions.defaults();

        byte[] sharedKey = "shared_key".getBytes(StandardCharsets.UTF_8);

        try (KVDatabase db = KVDatabase.open(tempDir, options)) {
            try (WriteBatch batch = WriteBatch.create()) {
                if (item1.kind() == ItemKind.PUT) {
                    batch.put(sharedKey, item1.value());
                } else {
                    batch.delete(sharedKey);
                }

                if (item2.kind() == ItemKind.PUT) {
                    batch.put(sharedKey, item2.value());
                } else {
                    batch.delete(sharedKey);
                }

                db.write(batch);
            }

            byte[] expected = item2.kind() == ItemKind.PUT ? item2.value() : null;
            assertThat(db.get(sharedKey)).isEqualTo(expected);
        } finally {
            deleteRecursively(tempDir);
        }
    }

    @Property(tries = 20, seed = "-1035284381785127456")
    void p06BatchAllOrNothingOnValidationFailure(@ForAll("batchItems") BatchItem validItem) throws Exception {
        Path tempDir = Files.createTempDirectory("jlsm-batch-fail-");
        DatabaseOptions options = DatabaseOptions.defaults();

        try (KVDatabase db = KVDatabase.open(tempDir, options)) {
            byte[] baselineKey = "baseline_k".getBytes(StandardCharsets.UTF_8);
            byte[] baselineVal = "baseline_v".getBytes(StandardCharsets.UTF_8);
            db.put(baselineKey, baselineVal);

            try (WriteBatch batch = WriteBatch.create()) {
                batch.put(validItem.key(), validItem.value());
                assertThatThrownBy(() -> batch.put(new byte[0], bytes("val")))
                        .isInstanceOf(IllegalArgumentException.class);
            }

            assertThat(db.get(baselineKey)).isEqualTo(baselineVal);
            if (!Arrays.equals(validItem.key(), baselineKey)) {
                assertThat(db.get(validItem.key())).isNull();
            }
        } finally {
            deleteRecursively(tempDir);
        }
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static void deleteRecursively(Path path) {
        try {
            if (Files.exists(path)) {
                try (var stream = Files.walk(path)) {
                    stream.sorted((a, b) -> b.compareTo(a))
                            .forEach(p -> {
                                try {
                                    Files.deleteIfExists(p);
                                } catch (IOException ignored) {
                                }
                            });
                }
            }
        } catch (IOException ignored) {
        }
    }
}

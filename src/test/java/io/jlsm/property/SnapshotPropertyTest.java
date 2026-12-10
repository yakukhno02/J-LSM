package io.jlsm.property;

import io.jlsm.api.ClosableIterator;
import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.DurabilityMode;
import io.jlsm.api.Entry;
import io.jlsm.api.KVDatabase;
import io.jlsm.api.Snapshot;
import io.jlsm.oracle.ByteArrayMapOracle;
import io.jlsm.oracle.ByteArrayMapOracle.OracleEntry;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class SnapshotPropertyTest {

    public enum OpType { PUT, DELETE, DELETE_RANGE, SNAPSHOT, CLOSE_OLD_SNAPSHOT, REOPEN }

    public record Step(OpType type, byte[] key, byte[] toKey, byte[] value) {}

    @Provide
    public Arbitrary<Step> steps() {
        Arbitrary<OpType> opTypes = Arbitraries.frequencyOf(
                net.jqwik.api.Tuple.of(5, Arbitraries.just(OpType.PUT)),
                net.jqwik.api.Tuple.of(2, Arbitraries.just(OpType.DELETE)),
                net.jqwik.api.Tuple.of(2, Arbitraries.just(OpType.DELETE_RANGE)),
                net.jqwik.api.Tuple.of(2, Arbitraries.just(OpType.SNAPSHOT)),
                net.jqwik.api.Tuple.of(1, Arbitraries.just(OpType.CLOSE_OLD_SNAPSHOT)),
                net.jqwik.api.Tuple.of(1, Arbitraries.just(OpType.REOPEN))
        );

        return Combinators.combine(
                opTypes,
                PropertyGenerators.weightedValidKeys(),
                PropertyGenerators.weightedValidKeys(),
                PropertyGenerators.weightedValues()
        ).as(Step::new);
    }

    @Provide
    public Arbitrary<List<Step>> stepWorkloads() {
        return steps().list().ofMinSize(10).ofMaxSize(70);
    }

    @Provide
    public Arbitrary<byte[]> invalidEmptyKeys() {
        return PropertyGenerators.weightedKeysIncludingEmpty()
                .filter(k -> k.length == 0);
    }

    private record OpenSnapshotRecord(Snapshot snapshot, ByteArrayMapOracle expectedOracle) {}

    @Property(tries = 25, seed = "6403027799294443957")
    void p08SnapshotIsolationRegressionSeed(@ForAll("stepWorkloads") List<Step> workload) throws Exception {
        runSnapshotIsolationCheck(workload);
    }

    @Property(tries = 35)
    void p08SnapshotIsolationWithRangeDeletesAndReopen(@ForAll("stepWorkloads") List<Step> workload) throws Exception {
        runSnapshotIsolationCheck(workload);
    }

    @Property(tries = 10)
    void p08SnapshotRejectsEmptyKeyLookup(@ForAll("weightedKeysOrEmpty") byte[] key) throws Exception {
        Path tempDir = Files.createTempDirectory("jlsm-snap-empty-");
        try (KVDatabase db = KVDatabase.open(tempDir, DatabaseOptions.defaults().withDurabilityMode(DurabilityMode.BUFFERED));
             Snapshot snap = db.snapshot()) {
            if (key.length == 0) {
                assertThatThrownBy(() -> snap.get(key)).isInstanceOf(IllegalArgumentException.class);
            } else {
                assertThat(snap.get(key)).isNull();
            }
        } finally {
            deleteRecursively(tempDir);
        }
    }

    @Provide
    Arbitrary<byte[]> weightedKeysOrEmpty() {
        return PropertyGenerators.weightedKeysIncludingEmpty();
    }

    private void runSnapshotIsolationCheck(List<Step> workload) throws Exception {
        Path tempDir = Files.createTempDirectory("jlsm-snap-prop-");
        DatabaseOptions options = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withMemtableBytes(1024L)
                .withCompactionTrigger(2)
                .withMaxOpenScans(4)
                .withMaxSnapshotBytes(8L * 1024 * 1024)
                .withMaxIndexBytes(32L * 1024 * 1024)
                .withMaxLiveTables(16);

        ByteArrayMapOracle liveOracle = new ByteArrayMapOracle();
        List<OpenSnapshotRecord> openSnapshots = new ArrayList<>();
        List<byte[]> keysSeen = new ArrayList<>();

        KVDatabase db = KVDatabase.open(tempDir, options);
        try {
            for (Step step : workload) {
                keysSeen.add(step.key());

                switch (step.type()) {
                    case PUT -> {
                        db.put(step.key(), step.value());
                        liveOracle.put(step.key(), step.value());
                    }
                    case DELETE -> {
                        db.delete(step.key());
                        liveOracle.delete(step.key());
                    }
                    case DELETE_RANGE -> {
                        int cmp = Arrays.compareUnsigned(step.key(), step.toKey());
                        if (cmp != 0) {
                            byte[] from = cmp < 0 ? step.key() : step.toKey();
                            byte[] to = cmp < 0 ? step.toKey() : step.key();
                            db.deleteRange(from, to);
                            liveOracle.deleteRange(from, to);
                        }
                    }
                    case SNAPSHOT -> {
                        Snapshot snap = db.snapshot();
                        openSnapshots.add(new OpenSnapshotRecord(snap, liveOracle.snapshot()));
                    }
                    case CLOSE_OLD_SNAPSHOT -> {
                        if (!openSnapshots.isEmpty()) {
                            OpenSnapshotRecord old = openSnapshots.removeFirst();
                            old.snapshot().close();
                        }
                    }
                    case REOPEN -> {
                        for (OpenSnapshotRecord snapRec : openSnapshots) {
                            snapRec.snapshot().close();
                        }
                        openSnapshots.clear();
                        db.close();
                        db = KVDatabase.open(tempDir, options);
                        assertScanMatches(db.scan(null, null), liveOracle.scan(null, null));
                    }
                }

                for (OpenSnapshotRecord snapRec : openSnapshots) {
                    for (byte[] k : keysSeen) {
                        assertThat(snapRec.snapshot().get(k)).isEqualTo(snapRec.expectedOracle().get(k));
                    }
                    assertScanMatches(snapRec.snapshot().scan(null, null), snapRec.expectedOracle().scan(null, null));
                }
            }

            assertScanMatches(db.scan(null, null), liveOracle.scan(null, null));
        } finally {
            for (OpenSnapshotRecord snapRec : openSnapshots) {
                try {
                    snapRec.snapshot().close();
                } catch (Exception ignored) {}
            }
            try {
                db.close();
            } finally {
                deleteRecursively(tempDir);
            }
        }
    }

    private static void assertScanMatches(ClosableIterator<Entry> it, List<OracleEntry> expectedScan) throws Exception {
        List<Entry> actualScan = new ArrayList<>();
        try (it) {
            while (it.hasNext()) {
                actualScan.add(it.next());
            }
        }
        assertThat(actualScan).hasSameSizeAs(expectedScan);
        for (int i = 0; i < expectedScan.size(); i++) {
            assertThat(actualScan.get(i).key()).isEqualTo(expectedScan.get(i).key());
            assertThat(actualScan.get(i).value()).isEqualTo(expectedScan.get(i).value());
        }
    }

    private static void deleteRecursively(Path dir) {
        if (dir == null || !Files.exists(dir)) {
            return;
        }
        try (var stream = Files.walk(dir)) {
            stream.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {}
            });
        } catch (IOException ignored) {}
    }
}

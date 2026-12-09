package io.jlsm.engine;

import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.DurabilityMode;
import io.jlsm.api.ErrorCode;
import io.jlsm.api.KVDatabase;
import io.jlsm.api.Snapshot;
import io.jlsm.api.StorageException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MemTableHistoryBudgetTest {

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("Repeated overwrites of a single key without open snapshots stay bounded in heap and WAL size")
    void overwritesWithoutOpenSnapshotsStayBoundedInHeapAndWal(@TempDir Path tempDir) throws Exception {
        String projectClasses = Path.of(KVDatabase.class.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
        String testClasses = Path.of(MemTableHistoryBudgetTest.class.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
        String classpath = projectClasses + java.io.File.pathSeparator + testClasses
                + java.io.File.pathSeparator + System.getProperty("java.class.path");
        Path javaBin = Path.of(System.getProperty("java.home"), "bin", "java");

        ProcessBuilder pb = new ProcessBuilder(
                javaBin.toString(),
                "-Xmx64m",
                "-cp",
                classpath,
                SingleKeyOverwriteWorker.class.getName(),
                tempDir.toString()
        );
        pb.redirectErrorStream(true);
        Process process = pb.start();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertThat(process.waitFor()).as("Subprocess failed:\n%s", output).isZero();

        try (var files = Files.list(tempDir)) {
            long walCount = files.filter(p -> p.getFileName().toString().endsWith(".wal")).count();
            assertThat(walCount).isLessThanOrEqualTo(3L);
        }
    }

    public static final class SingleKeyOverwriteWorker {
        public static void main(String[] args) {
            Path dir = Path.of(args[0]);
            DatabaseOptions opts = DatabaseOptions.defaults()
                    .withDurabilityMode(DurabilityMode.BUFFERED)
                    .withMemtableBytes(64L * 1024);
            try (DefaultStorageEngine db = EngineTestSupport.openEngine(dir, opts)) {
                byte[] value = new byte[1000];
                Arrays.fill(value, (byte) 'v');
                for (int i = 0; i < 150_000; i++) {
                    db.put(bytes("hot-key"), value);
                }
                EngineInvariantValidator.validateAll(db);
                System.exit(0);
            } catch (Throwable t) {
                t.printStackTrace();
                System.exit(1);
            }
        }
    }

    @Test
    @DisplayName("Snapshot pins historical overwritten and deleted versions and releases history budget on close")
    void snapshotRetainsHistoryAcrossOverwriteAndDeleteThenPrunesOnClose(@TempDir Path tempDir) throws Exception {
        DatabaseOptions opts = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withMemtableBytes(8L * 1024 * 1024);

        try (DefaultStorageEngine db = EngineTestSupport.openEngine(tempDir, opts)) {
            byte[] bigVal = new byte[1000];
            Arrays.fill(bigVal, (byte) 'v');
            for (int i = 0; i < 60; i++) {
                db.put(bytes("k-" + i), bigVal);
            }
            db.put(bytes("hot"), bytes("v0"));

            Snapshot snap = db.snapshot();
            try {
                // Overwrite hot key repeatedly: only snapshot-visible v0 must be retained (no unbounded bloat)
                for (int i = 1; i <= 50; i++) {
                    Arrays.fill(bigVal, (byte) ('a' + (i % 26)));
                    db.put(bytes("hot"), bigVal);
                }
                db.delete(bytes("hot"));

                // Overwrite and delete the 60 distinct keys while snap pins their 1000B historical versions
                for (int i = 0; i < 60; i++) {
                    db.delete(bytes("k-" + i));
                    assertThat(db.get(bytes("k-" + i))).isNull();
                    assertThat(snap.get(bytes("k-" + i))).hasSize(1000);
                }
                assertThat(db.get(bytes("hot"))).isNull();
                assertThat(snap.get(bytes("hot"))).isEqualTo(bytes("v0"));

                long bytesWithOpenSnap = db.activeMemTable().byteSize();
                assertThat(bytesWithOpenSnap).isEqualTo(db.activeMemTable().recomputeByteSize());
                assertThat(bytesWithOpenSnap).isGreaterThan(50_000L);
                assertThat(db.memoryBudgetManager().allocatedBytes()).isEqualTo(bytesWithOpenSnap);

                snap.close();

                long bytesAfterSnapClose = db.activeMemTable().byteSize();
                assertThat(bytesAfterSnapClose).isLessThan(5_000L);
                assertThat(bytesAfterSnapClose).isEqualTo(db.activeMemTable().recomputeByteSize());
                assertThat(db.memoryBudgetManager().allocatedBytes()).isEqualTo(bytesAfterSnapClose);
                EngineInvariantValidator.validateAll(db);
            } finally {
                snap.close();
            }
        }
    }

    @Test
    @DisplayName("maxSnapshotBytes strictly rejects snapshots exceeding configured pinned limit and recovers on close")
    void maxSnapshotBytesLimitEnforcedAndReleasedOnClose(@TempDir Path tempDir) throws Exception {
        DatabaseOptions opts = DatabaseOptions.defaults()
                .withDurabilityMode(DurabilityMode.BUFFERED)
                .withMemtableBytes(1024L * 1024)
                .withMaxSnapshotBytes(2500L);

        try (KVDatabase db = KVDatabase.open(tempDir, opts)) {
            db.put(bytes("alpha"), new byte[1500]);

            try (Snapshot snap1 = db.snapshot()) {
                assertThat(snap1.get(bytes("alpha"))).hasSize(1500);

                // Second snapshot would pin another ~1537 bytes > 2500 bytes total
                assertThatThrownBy(db::snapshot)
                        .isInstanceOf(StorageException.class)
                        .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(ErrorCode.LIMIT_EXCEEDED));
            }

            // Closing snap1 releases its pinned budget so opening a new snapshot succeeds
            try (Snapshot snap2 = db.snapshot()) {
                assertThat(snap2.get(bytes("alpha"))).hasSize(1500);
            }
        }
    }
}

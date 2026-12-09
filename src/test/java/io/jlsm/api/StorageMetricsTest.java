package io.jlsm.api;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class StorageMetricsTest {

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("Metrics record operational counters, memory usage, and formatted summary")
    void testMetricsCalculationAndFormatting(@TempDir Path tempDir) throws Exception {
        try (KVDatabase db = KVDatabase.open(tempDir, DatabaseOptions.defaults())) {
            db.put(bytes("k1"), bytes("v1"));
            db.put(bytes("k2"), bytes("v2"));
            db.get(bytes("k1"));
            db.delete(bytes("k2"));

            StorageMetrics metrics = db.metrics();
            assertThat(metrics).isNotNull();
            assertThat(metrics.putsCount()).isEqualTo(2L);
            assertThat(metrics.getsCount()).isEqualTo(1L);
            assertThat(metrics.deletesCount()).isEqualTo(1L);
            assertThat(metrics.activeMemTableBytes()).isGreaterThan(0L);
            assertThat(metrics.memoryUtilization()).isBetween(0.0, 1.0);
            assertThat(metrics.toSummaryString()).contains("StorageMetrics");
        }

        StorageMetrics zeroOps = new StorageMetrics(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
        assertThat(zeroOps.memoryUtilization()).isZero();
        assertThat(zeroOps.isMemoryPressured()).isFalse();
        assertThat(zeroOps.totalDiskUsageBytes()).isZero();
        assertThat(zeroOps.totalOperations()).isZero();
        assertThat(zeroOps.writeOpsRatio()).isZero();
        assertThat(zeroOps.readOpsRatio()).isZero();

        StorageMetrics justBelow = new StorageMetrics(3, 1, 1, 3, 100, 200, 79, 100, 2, 1000, 250, 1, 2, 1, 50, 99);
        assertThat(justBelow.memoryUtilization()).isEqualTo(0.79);
        assertThat(justBelow.isMemoryPressured()).isFalse();
        assertThat(justBelow.totalDiskUsageBytes()).isEqualTo(1250L);
        assertThat(justBelow.totalOperations()).isEqualTo(8L);
        assertThat(justBelow.writeOpsRatio()).isEqualTo(0.5);
        assertThat(justBelow.readOpsRatio()).isEqualTo(0.5);

        StorageMetrics atThreshold = new StorageMetrics(1, 0, 0, 0, 80, 0, 80, 100, 0, 0, 0, 0, 0, 0, 0, 1);
        assertThat(atThreshold.memoryUtilization()).isEqualTo(0.80);
        assertThat(atThreshold.isMemoryPressured()).isTrue();

        StorageMetrics exactMb = new StorageMetrics(
                10, 5, 2, 1,
                1024L * 1024L, 0L,
                2L * 1024L * 1024L, 4L * 1024L * 1024L,
                3, 3L * 1024L * 1024L, 1024L * 1024L,
                1, 2, 1, 0, 99);
        assertThat(exactMb.toSummaryString())
                .contains("put=10, get=5, del=2, scan=1")
                .contains("mem=2.00MB/4.00MB (50.0%)")
                .contains("tables=3 (3.00MB)")
                .contains("wal=1.00MB")
                .contains("flushes=2, compactions=1");

        StorageMetrics overBudget = new StorageMetrics(1, 0, 0, 0, 150, 0, 150, 100, 0, 0, 0, 0, 0, 0, 0, 1);
        assertThat(overBudget.memoryUtilization()).isEqualTo(1.0);
        assertThat(overBudget.isMemoryPressured()).isTrue();
        assertThat(overBudget.backgroundCleanupFailures()).isZero();

        StorageMetrics withCleanupFailures = new StorageMetrics(
                1, 2, 3, 4, 10, 20, 30, 100, 1, 200, 50, 0, 1, 1, 0, 10, 3L);
        assertThat(withCleanupFailures.backgroundCleanupFailures()).isEqualTo(3L);
    }
}

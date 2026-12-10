package io.jlsm.engine;

import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.ErrorCode;
import io.jlsm.api.StorageException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MemoryBudgetManagerTest {

    @Test
    @DisplayName("Acquire and release memory within budget thresholds")
    void testBasicAcquireAndRelease() throws Exception {
        MemoryBudgetManager manager = new MemoryBudgetManager(1000L);
        assertThat(manager.maxBudgetBytes()).isEqualTo(1000L);
        assertThat(manager.highWatermarkBytes()).isEqualTo(800L);
        assertThat(manager.lowWatermarkBytes()).isEqualTo(500L);

        manager.acquire(300L);
        assertThat(manager.allocatedBytes()).isEqualTo(300L);
        assertThat(manager.isUnderMemoryPressure()).isFalse();

        manager.acquire(300L);
        assertThat(manager.allocatedBytes()).isEqualTo(600L);
        assertThat(manager.isUnderMemoryPressure()).isFalse();

        manager.release(400L);
        assertThat(manager.allocatedBytes()).isEqualTo(200L);

        manager.release(500L); // releases more than allocated
        assertThat(manager.allocatedBytes()).isEqualTo(0L);
    }

    @Test
    @DisplayName("Backpressure stalls writers when crossing high watermark until memory is released")
    void testBackpressureStallAndRelease() throws Exception {
        MemoryBudgetManager manager = new MemoryBudgetManager(1000L);
        manager.acquire(700L);

        CountDownLatch threadStarted = new CountDownLatch(1);
        CountDownLatch threadCompleted = new CountDownLatch(1);
        AtomicBoolean completed = new AtomicBoolean(false);

        Thread writer = new Thread(() -> {
            try {
                threadStarted.countDown();
                // 700 + 200 = 900 >= 800 (high watermark) -> stalls!
                manager.acquire(200L);
                completed.set(true);
                threadCompleted.countDown();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        writer.start();

        assertThat(threadStarted.await(2, TimeUnit.SECONDS)).isTrue();
        // Give thread a moment to block
        Thread.sleep(100);
        assertThat(completed.get()).isFalse();

        // Release to drop below low watermark (500L): 900 - 500 = 400 <= 500
        manager.release(500L);

        assertThat(threadCompleted.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(completed.get()).isTrue();
        assertThat(manager.backpressureWaitNanos()).isGreaterThan(0L);

        writer.join();
    }

    @Test
    @DisplayName("Effective budget calculates safe bounds under constrained heap")
    void testEffectiveBudgetCalculation() {
        DatabaseOptions defaults = DatabaseOptions.defaults();
        long budget = MemoryBudgetManager.calculateEffectiveBudget(defaults);
        assertThat(budget).isGreaterThan(0L);
        DatabaseOptions smallOpts = DatabaseOptions.defaults()
                .withMemtableBytes(100_000L)
                .withMaxSnapshotBytes(100_000L);
        assertThat(MemoryBudgetManager.calculateEffectiveBudget(smallOpts)).isGreaterThanOrEqualTo(1024L * 1024);

        MemoryBudgetManager mgr = new MemoryBudgetManager(1000L);
        mgr.update(800L);
        assertThat(mgr.allocatedBytes()).isEqualTo(800L);
        assertThat(mgr.isUnderMemoryPressure()).isTrue();
        mgr.update(-400L);
        assertThat(mgr.allocatedBytes()).isEqualTo(400L);
        mgr.update(0L);
        assertThat(mgr.allocatedBytes()).isEqualTo(400L);
        mgr.setAllocated(-50L);
        assertThat(mgr.allocatedBytes()).isZero();

        // Invalid budget throws
        assertThatThrownBy(() -> new MemoryBudgetManager(0L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("Tracks utilization, setAllocated transitions, interrupted backpressure, and close")
    void testUtilizationSetAllocatedInterruptAndClose() throws Exception {
        MemoryBudgetManager manager = new MemoryBudgetManager(1000L);
        assertThat(manager.budgetUtilization()).isEqualTo(0.0);
        assertThat(manager.isBackpressured()).isFalse();

        manager.acquire(0L);
        manager.release(0L);
        assertThat(manager.allocatedBytes()).isZero();

        manager.setAllocated(900L);
        assertThat(manager.budgetUtilization()).isEqualTo(0.9);
        assertThat(manager.isUnderMemoryPressure()).isTrue();
        assertThat(manager.isBackpressured()).isFalse();

        // Dropping from above lowWatermark to below lowWatermark wakes waiters
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);
        Thread waiter = new Thread(() -> {
            started.countDown();
            try {
                manager.checkBackpressure();
            } catch (StorageException e) {
                if (e.code() == ErrorCode.INTERRUPTED) {
                    interrupted.countDown();
                }
            }
        });
        waiter.start();
        assertThat(started.await(2, TimeUnit.SECONDS)).isTrue();
        Thread.sleep(50);
        waiter.interrupt();
        assertThat(interrupted.await(2, TimeUnit.SECONDS)).isTrue();
        waiter.join();
        assertThat(manager.isBackpressured()).isTrue();
        manager.resetWaitNanos();
        assertThat(manager.isBackpressured()).isFalse();

        // setAllocated dropping below low watermark
        manager.setAllocated(200L);
        assertThat(manager.isUnderMemoryPressure()).isFalse();
        manager.checkBackpressure();

        // close unblocks and turns future acquire/checkBackpressure into no-ops
        manager.close();
        manager.acquire(500L);
        manager.checkBackpressure();
        assertThat(manager.allocatedBytes()).isEqualTo(200L);
    }

    @Test
    @DisplayName("Exact highWatermarkBytes (==) and lowWatermarkBytes (==) boundaries for backpressure, release, and setAllocated")
    void testExactWatermarkBoundaries() throws Exception {
        MemoryBudgetManager manager = new MemoryBudgetManager(1000L); // high=800, low=500

        // allocated == highWatermarkBytes - 1 (799) does NOT block or flag pressure
        manager.setAllocated(799L);
        assertThat(manager.isUnderMemoryPressure()).isFalse();
        manager.checkBackpressure();
        assertThat(manager.backpressureWaitNanos()).isZero();

        // allocated == highWatermarkBytes (800) DOES flag pressure and block checkBackpressure until <= lowWatermarkBytes (500)
        manager.setAllocated(800L);
        assertThat(manager.isUnderMemoryPressure()).isTrue();

        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch released = new CountDownLatch(1);
        Thread waiter = new Thread(() -> {
            entered.countDown();
            try {
                manager.checkBackpressure();
                released.countDown();
            } catch (StorageException e) {
                throw new RuntimeException(e);
            }
        });
        waiter.start();
        assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
        Thread.sleep(60);
        assertThat(released.getCount()).isEqualTo(1L);

        // release to 501 (lowWatermark + 1) must KEEP waiter blocked
        manager.release(299L);
        assertThat(manager.allocatedBytes()).isEqualTo(501L);
        Thread.sleep(60);
        assertThat(released.getCount()).isEqualTo(1L);

        // release 1 byte landing on exact lowWatermarkBytes (500) MUST wake waiter
        manager.release(1L);
        assertThat(manager.allocatedBytes()).isEqualTo(500L);
        assertThat(released.await(2, TimeUnit.SECONDS)).isTrue();
        waiter.join();

        // Test setAllocated boundary: old=800 -> 501 stays blocked -> 500 wakes waiter
        manager.setAllocated(800L);
        CountDownLatch entered2 = new CountDownLatch(1);
        CountDownLatch released2 = new CountDownLatch(1);
        Thread waiter2 = new Thread(() -> {
            entered2.countDown();
            try {
                manager.checkBackpressure();
                released2.countDown();
            } catch (StorageException e) {
                throw new RuntimeException(e);
            }
        });
        waiter2.start();
        assertThat(entered2.await(2, TimeUnit.SECONDS)).isTrue();
        Thread.sleep(60);

        manager.setAllocated(501L);
        Thread.sleep(60);
        assertThat(released2.getCount()).isEqualTo(1L);

        manager.setAllocated(500L);
        assertThat(released2.await(2, TimeUnit.SECONDS)).isTrue();
        waiter2.join();
    }

    @Test
    @DisplayName("Validates DatabaseOptions constructor watermarks, exact calculateEffectiveBudget formula, bounded waitNanos, and close unblocking")
    void testBudgetOptionsWatermarksAndCloseUnblockWaiter() throws Exception {
        DatabaseOptions customOpts = DatabaseOptions.defaults()
                .withMemtableBytes(4_000_000L)
                .withMaxSnapshotBytes(500_000L);
        long expectedBudget = Runtime.getRuntime().maxMemory() < 128L * 1024 * 1024
                ? MemoryBudgetManager.calculateEffectiveBudget(customOpts)
                : 8_500_000L;
        assertThat(MemoryBudgetManager.calculateEffectiveBudget(customOpts)).isEqualTo(expectedBudget);

        MemoryBudgetManager fromOpts = new MemoryBudgetManager(customOpts);
        assertThat(fromOpts.maxBudgetBytes()).isEqualTo(expectedBudget);
        assertThat(fromOpts.highWatermarkBytes()).isEqualTo((long) (expectedBudget * 0.80));
        assertThat(fromOpts.lowWatermarkBytes()).isEqualTo((long) (expectedBudget * 0.50));

        // Interrupt flag is restored when checkBackpressure catches InterruptedException, and waitNanos is reasonable (elapsed = end - start, not +)
        MemoryBudgetManager mgr = new MemoryBudgetManager(1000L);
        mgr.setAllocated(900L);
        AtomicBoolean interruptFlagPreserved = new AtomicBoolean(false);
        CountDownLatch startedInt = new CountDownLatch(1);
        CountDownLatch finishedInt = new CountDownLatch(1);
        Thread tInt = new Thread(() -> {
            startedInt.countDown();
            try {
                mgr.checkBackpressure();
            } catch (StorageException e) {
                interruptFlagPreserved.set(e.code() == ErrorCode.INTERRUPTED && Thread.currentThread().isInterrupted());
                finishedInt.countDown();
            }
        });
        tInt.start();
        assertThat(startedInt.await(2, TimeUnit.SECONDS)).isTrue();
        Thread.sleep(40);
        tInt.interrupt();
        assertThat(finishedInt.await(2, TimeUnit.SECONDS)).isTrue();
        tInt.join();
        assertThat(interruptFlagPreserved.get()).isTrue();
        assertThat(mgr.backpressureWaitNanos()).isPositive().isLessThan(10_000_000_000L);

        // close() while a waiter is blocked inside checkBackpressure() wakes and exits via !closed condition
        CountDownLatch enteredClose = new CountDownLatch(1);
        CountDownLatch exitedClose = new CountDownLatch(1);
        Thread tClose = new Thread(() -> {
            enteredClose.countDown();
            try {
                mgr.checkBackpressure();
                exitedClose.countDown();
            } catch (StorageException e) {
                throw new RuntimeException(e);
            }
        });
        tClose.start();
        assertThat(enteredClose.await(2, TimeUnit.SECONDS)).isTrue();
        Thread.sleep(40);
        mgr.close();
        assertThat(exitedClose.await(2, TimeUnit.SECONDS)).isTrue();
        tClose.join();
    }
}

package io.jlsm.engine;

import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.StorageException;
import io.jlsm.compaction.CompactionPlanner;
import io.jlsm.compaction.DefaultCompactor;
import io.jlsm.internal.io.StandardStorageIO;
import io.jlsm.internal.io.StorageIO;

import java.nio.file.Path;

/**
 * Shared test harness helpers for package {@code io.jlsm.engine} tests that inspect internal engine state
 * or trigger synchronous maintenance without casting public {@code KVDatabase} instances.
 */
final class EngineTestSupport {

    private EngineTestSupport() {}

    static DefaultStorageEngine openEngine(Path dir, DatabaseOptions options) throws StorageException {
        StorageIO storageIO = new StandardStorageIO();
        RecoveryResult recovery = new RecoveryManager(storageIO, dir, options).recover();
        return new DefaultStorageEngine(storageIO, dir, options, recovery);
    }

    static DefaultStorageEngine openEngine(
            Path dir,
            DatabaseOptions options,
            CompactionPlanner planner
    ) throws StorageException {
        StorageIO storageIO = new StandardStorageIO();
        RecoveryResult recovery = new RecoveryManager(storageIO, dir, options).recover();
        return new DefaultStorageEngine(
                storageIO,
                dir,
                options,
                recovery,
                new DefaultCompactor(dir, storageIO),
                planner
        );
    }
}

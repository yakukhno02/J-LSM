package io.jlsm.engine;

import io.jlsm.api.DatabaseOptions;
import io.jlsm.api.StorageException;
import io.jlsm.internal.io.StandardStorageIO;
import io.jlsm.internal.io.StorageIO;

import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Package-private test support for opening {@link DefaultStorageEngine} directly without downcasting.
 */
final class EngineTestSupport {

    private EngineTestSupport() {}

    static DefaultStorageEngine openEngine(Path dir, DatabaseOptions options) throws StorageException {
        return openEngine(new StandardStorageIO(), dir, options);
    }

    static DefaultStorageEngine openEngine(StorageIO storageIO, Path dir, DatabaseOptions options) throws StorageException {
        try {
            Files.createDirectories(dir);
        } catch (java.io.IOException e) {
            throw new StorageException(io.jlsm.api.ErrorCode.IO, "Failed to create directory: " + dir, e);
        }
        RecoveryResult recoveryResult = new RecoveryManager(storageIO, dir, options).recover();
        return new DefaultStorageEngine(storageIO, dir, options, recoveryResult);
    }
}

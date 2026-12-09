package io.jlsm.engine;

import io.jlsm.api.ClosableIterator;
import io.jlsm.api.Entry;
import io.jlsm.api.StorageException;
import io.jlsm.manifest.ManifestSnapshot;
import io.jlsm.manifest.TableMeta;
import io.jlsm.manifest.WalList;
import io.jlsm.manifest.WalMeta;
import io.jlsm.mem.MemTable;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Validates global engine invariants after operations:
 * 1. get(k) returns identical value as scan(null, null) for all keys.
 * 2. memoryBudgetManager.allocatedBytes() == activeMemTable.byteSize() + immutableMemTable.byteSize(),
 *    and each MemTable's tracked byteSize equals its recomputed exact footprint.
 * 3. .wal and .sst files on disk strictly correspond to the active MANIFEST snapshot (no leaks, no missing files),
 *    and all WAL ownership sources (WalList, active writer, MemTable attached WAL IDs) agree.
 */
public final class EngineInvariantValidator {

    private EngineInvariantValidator() {}

    public static void validateAll(DefaultStorageEngine engine) throws StorageException {
        validateMemoryBudget(engine);
        validateDiskManifestConsistency(engine);
        validateGetMatchesScan(engine);
    }

    public static void validateMemoryBudget(DefaultStorageEngine engine) {
        MemTable active = engine.activeMemTable();
        MemTable immutable = engine.immutableMemTable();
        assertThat(active.byteSize())
                .as("Active MemTable byteSize must match recomputed byteSize")
                .isEqualTo(active.recomputeByteSize());
        if (immutable != null) {
            assertThat(immutable.byteSize())
                    .as("Immutable MemTable byteSize must match recomputed byteSize")
                    .isEqualTo(immutable.recomputeByteSize());
        }

        long activeBytes = active.byteSize();
        long immutableBytes = immutable != null ? immutable.byteSize() : 0L;
        long expectedTotal = activeBytes + immutableBytes;
        long actualAllocated = engine.memoryBudgetManager().allocatedBytes();

        assertThat(actualAllocated)
                .as("Memory budget allocatedBytes must exactly match activeMemTable + immutableMemTable")
                .isEqualTo(expectedTotal);
    }

    public static void validateDiskManifestConsistency(DefaultStorageEngine engine) {
        Path directory = engine.directory();
        ManifestSnapshot snapshot = engine.manifestStore().currentSnapshot();
        WalList walList = snapshot.walList();

        assertThat(walList.activeId())
                .as("Manifest WalList must have a single active unsealed WAL equal to engine.activeWalId()")
                .hasValue(engine.activeWalId());

        Set<Long> manifestWalIds = new HashSet<>();
        for (WalMeta wal : walList) {
            manifestWalIds.add(wal.walId());
        }
        Set<Long> activeMemWalIds = engine.activeMemTable().attachedWalIds();
        assertThat(activeMemWalIds)
                .as("Active MemTable attached WAL IDs must be subset of Manifest WalList")
                .isSubsetOf(manifestWalIds);
        assertThat(activeMemWalIds)
                .as("Active MemTable must track engine.activeWalId()")
                .contains(engine.activeWalId());

        MemTable immutable = engine.immutableMemTable();
        if (immutable != null) {
            assertThat(immutable.attachedWalIds())
                    .as("Immutable MemTable attached WAL IDs must be subset of Manifest WalList")
                    .isSubsetOf(manifestWalIds);
        }

        Set<String> expectedFiles = new HashSet<>();
        expectedFiles.add(RecoveryManager.MANIFEST_FILE_NAME);
        expectedFiles.add(RecoveryManager.LOCK_FILE_NAME);

        for (WalMeta wal : walList) {
            expectedFiles.add(RecoveryManager.walFileName(wal.walId()));
        }

        for (TableMeta table : snapshot.tables()) {
            expectedFiles.add(RecoveryManager.sstFileName(table.tableId()));
        }

        try (Stream<Path> stream = Files.list(directory)) {
            Set<String> actualFiles = stream
                    .map(p -> p.getFileName().toString())
                    .collect(Collectors.toSet());

            // Ignore temporary compaction/flush files that might be currently in flight
            Set<String> persistentActualFiles = actualFiles.stream()
                    .filter(name -> !name.endsWith(".tmp"))
                    .collect(Collectors.toSet());

            assertThat(persistentActualFiles)
                    .as("Files on disk must strictly correspond to active MANIFEST snapshot")
                    .isEqualTo(expectedFiles);
        } catch (IOException e) {
            throw new AssertionError("Failed to list database directory: " + directory, e);
        }
    }

    public static void validateGetMatchesScan(DefaultStorageEngine engine) throws StorageException {
        try (ClosableIterator<Entry> scanIt = engine.scan(null, null)) {
            while (scanIt.hasNext()) {
                Entry entry = scanIt.next();
                byte[] getVal = engine.get(entry.key());
                assertThat(Arrays.equals(getVal, entry.value()))
                        .as("get(k) must match scan(null, null) for key %s", Arrays.toString(entry.key()))
                        .isTrue();
            }
        }
    }
}

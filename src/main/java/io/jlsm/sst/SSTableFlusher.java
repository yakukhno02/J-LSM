package io.jlsm.sst;

import io.jlsm.api.StorageException;
import io.jlsm.internal.model.RecordCursor;
import io.jlsm.manifest.TableMeta;

import java.io.IOException;

public interface SSTableFlusher {
    // Створює durable .sst файл на диску.
    // Важливо: Flusher НЕ змінює Manifest і НЕ видаляє WAL! Це робить Dev 1 після завершення.
    TableMeta build(long fileId, RecordCursor sortedEntries) throws StorageException;

    /**
     * Best-effort cleanup hook for an already-flushed SSTable file (e.g. rolling back failed splits).
     * Custom flushers without filesystem state inherit a no-op default.
     *
     * @param fileId identifier of the SSTable to remove
     * @throws IOException if file deletion fails
     */
    default void deleteTableIfExists(long fileId) throws IOException {
    }
}

# DEVELOPMENT.md: Технічна специфікація та спільний контракт розробки J-LSM

**Версія:** 1.0  
**Цільова платформа:** Java 21 (виключно `java.base`, без сторонніх бібліотек у main)  
**Формат поставки:** Автономна бібліотека (JAR), без UI та мережевого рівня  
**Призначення документа:** Нормативне технічне керівництво для двох розробників (**Dev 1** та **Dev 2**), а також системний промпт-контракт для AI-асистентів (LLM / Cursor / Copilot). Будь-який код, згенерований людиною чи штучним інтелектом, повинен суворо відповідати цим специфікаціям.

## 0. Інструкція для AI-асистента (AI Agent Operating Rules)

Якщо цей документ завантажено в контекст AI-асистента для написання чи рев'ю коду, ШІ **зобов'язаний** дотримуватися таких правил:

1. **Ізоляція ролей:** Завжди уточнюйте або визначайте, для якої ролі генерується код:
   * **Dev 1 (RAM & Recovery):** реалізує пакети `mem`, `wal`, `manifest`, `engine`. Не модифікує внутрішню реалізацію SSTable та Compaction.
   * **Dev 2 (Disk I/O & Compaction):** реалізує пакети `internal.io`, `sst`, `merge`, `compaction`. Не змінює логіку WAL, MemTable та координатора Engine.
2. **Незмінність спільних контрактів:** Інтерфейси в пакетах `io.jlsm.api` та `io.jlsm.internal.model` (включно з `RecordLimits`, `CompactionStrategy`, `StorageMetrics`) є замороженими. Заборонено додавати, видаляти чи змінювати сигнатури методів без узгодженого контрактного PR.
3. **Правило володіння даними (Defensive Copying):**
   * Усі масиви `byte[]`, що надходять з публічного API або повертаються клієнту, **повинні копіюватися** (`Arrays.copyOf` або `clone()`).
   * Утиліта порівняння ключів — **виключно `Arrays.compareUnsigned()`**. Жодних перетворень у `String` чи стандартного `Comparable<byte[]>`.
4. **Робота з файлами та I/O:**
   * Ніколи не викликати `Files.readAllBytes()` для файлів SSTable.
   * Весь I/O здійснюється виключно через інтерфейси `StorageIO` та `ChannelIO` з використанням прямих або виділених буферів `ByteBuffer` розміром до 4096 байтів.
5. **Обробка помилок:**
   * Не ковтати `IOException`. Будь-яка невідповідність бінарного формату або контрольної суми — це `StorageException(ErrorCode.CORRUPTION)` або типізовані `CorruptedLogException` / `CorruptedTableException`.

## 1. Загальна архітектура системи

J-LSM реалізує спрощене Log-Structured Merge (LSM) дерево. Записи спочатку додаються в журнал випереджального запису (WAL) на диску, після чого фіксуються в оперативній пам'яті (MemTable). При заповненні MemTable скидається на диск у незмінний файл SSTable. Періодично фоновий процес Compactor зливає декілька SSTable в один, видаляючи застарілі версії ключів і надгробки (Tombstones).

```mermaid
flowchart TD
    Client["Клієнтський застосунок"] --> API["io.jlsm.api.KVDatabase (put / get / delete / deleteRange / write / scan / snapshot)"]
    API --> Engine["DefaultStorageEngine (Dev 1): stateLock + MemoryBudgetManager + lifecycle"]

    subgraph Dev1Scope["Зона Dev 1: RAM, WAL, Snapshots, Lifecycle & Manifest"]
        Engine --> WAL["WalWriter / WalReader (Append-only + CRC32 + 0x03/0x04)"]
        Engine --> ActiveMT["Active MemTable (SkipList + MVCC + RangeTombstones)"]
        ActiveMT -.->|"Freeze при ліміті"| ImmMT["Immutable MemTable"]
        Engine --> Snap["DefaultSnapshot (MVCC Sequence + Table Pinning)"]
        Engine --> Manifest["ManifestStore (Атомарний каталог + TableMeta.level)"]
        Engine --> Recovery["RecoveryManager (Replay WAL після крашу)"]
    end

    subgraph Dev2Scope["Зона Dev 2: Disk I/O, SSTable, Merge & Compaction"]
        ImmMT -->|"Синхронний Flush при ротації"| Flusher["SSTableFlusher (4KB DataBlocks + BloomFilter + SparseIndex)"]
        Flusher --> SSTFiles["SSTable файли (.sst)"]
        Worker["CompactorWorker (Один фоновий потік)"] --> Planner["CompactionPlanner (SizeTiered / Leveled)"]
        Planner --> Compactor["DefaultCompactor (K-Way Merge + Dedup + buildSplit)"]
        SSTFiles --> Compactor
        Compactor --> SSTFiles
        DiskReader["DiskStorageReader (RangeTombstones + Bloom + Search)"] --> TableReader["TableHandle (pin/unpin + indexBytes + cleanObsoleteTables)"]
        SSTFiles --> TableReader
        MergeCursor["DefaultMergedIterator (PriorityQueue + RangeTombstones)"]
    end

    Engine --> Reads["Точковий пошук resolve(key, maxSeq)"]
    Reads --> ActiveMT
    Reads --> ImmMT
    Reads --> DiskReader

    Engine --> Scans["Діапазонний скан (scan / snapshot.scan)"]
    Scans --> ActiveMT
    Scans --> ImmMT
    Scans --> MergeCursor
    TableReader --> MergeCursor

    subgraph IOScope["Шар абстракції диска (Dev 2)"]
        IO["StorageIO / ChannelIO / ChannelIOUtils (Підтримка Fault Injection)"]
    end

    WAL --> IO
    Manifest --> IO
    SSTFiles --> IO
```

## 2. Матриця відповідальності (Dev 1 vs Dev 2)

| Модуль | Пакет | Відповідальний | Вхідні залежності | Що надає назовні |
| :---- | :---- | :---- | :---- | :---- |
| **I/O Abstraction** | `io.jlsm.internal.io` | **Dev 2** | `java.nio.channels` | Інтерфейси `StorageIO`, `ChannelIO`, `ChannelIOUtils`, `LockHandle` (і тестовий `FaultInjectingStorage` у `src/test/java`) |
| **Shared Model** | `io.jlsm.internal.model` | **Спільно** | Немає | `ByteKey`, `InternalRecord`, `RecordKind`, `KeyRange`, `RangeTombstone`, `RecordLimits` |
| **MemTable** | `io.jlsm.mem` | **Dev 1** | `internal.model` | Сортована пам'ять `ConcurrentSkipListMap`, MVCC-курсори для scan, діапазонні надгробки |
| **WriteBatch & Snapshots** | `io.jlsm.api`, `engine`, `mem` | **Dev 1** | `wal`, `mem`, `sst` | Атомарний пакетний запис (WriteBatch) та консистентні знімки (Snapshot, Scope Extension) |
| **Range Deletes** | `io.jlsm.internal.model`, `mem`, `wal`, `sst`, `merge`, `engine` | **Спільно** | Усі модулі | Інтервальні томбстоуни `RangeTombstone`, бінарні кодеки WAL 0x04 та SSTable 0x02, затінення ключів (Scope Extension) |
| **WAL Engine** | `io.jlsm.wal` | **Dev 1** | `internal.io`, `model` | Серіалізація кадрів, перевірка CRC32, tail recovery |
| **Manifest Store** | `io.jlsm.manifest` | **Dev 1** | `internal.io` | Журнал стану (Catalog), атомарний commit add/remove |
| **SSTable Codecs** | `io.jlsm.sst` | **Dev 2** | `internal.io`, `model` | Блоки 4 КБ, `SparseIndex`, `Footer`, `TableHandle`, `BloomFilter` (Scope Extension) |
| **Merging Cursors** | `io.jlsm.merge` | **Dev 2** | `internal.model` | K-way merge курсор, дедуплікація за Sequence Number |
| **Compactor** | `io.jlsm.compaction` | **Dev 2** | `sst`, `merge` | Білдер злиття SSTables із розбиттям на цільові розміри (SSTable Splitting, Scope Extension) |
| **Engine & API** | `io.jlsm.engine`, `api` | **Dev 1** | Усі модулі | Оркестрація, блокування, фоновий воркер, публікація |

## 3. Точні інтерфейси та моделі даних (Shared Contracts)

Усі наведені нижче класи та інтерфейси є **нормативними**. Вони розміщуються у відповідних пакетах у каталозі `src/main/java`.

### 3.1 Публічний API (`io.jlsm.api`)

```java
package io.jlsm.api;

import java.nio.file.Path;

public interface KVDatabase extends AutoCloseable {  
    static KVDatabase open(Path directory, DatabaseOptions options) throws StorageException {  
        // Делегує до внутрішнього фабричного методу Dev 1  
        return io.jlsm.engine.DatabaseFactory.open(directory, options);  
    }  
    // Перевантаження у DatabaseFactory.open(directory, options, compactionPlanner)
    // дозволяє передати власний планувальник; стандартно використовується options.compactionStrategy().

    void put(byte[] key, byte[] value) throws StorageException;  
    byte[] get(byte[] key) throws StorageException;  
    void delete(byte[] key) throws StorageException;  
    void deleteRange(byte[] fromKey, byte[] toKey) throws StorageException;  

    // Атомарне застосування пакета операцій (all-or-nothing)
    void write(WriteBatch batch) throws StorageException;
      
    // Діапазон [fromKey, toKey). null означає unbounded  
    ClosableIterator<Entry> scan(byte[] fromKey, byte[] toKey) throws StorageException;  
      
    // Консистентний MVCC-знімок стану сховища (Scope Extension)
    Snapshot snapshot() throws StorageException;

    // Примусовий fsync усіх незафіксованих буферів на диск  
    void sync() throws StorageException;  

    // Гаряче резервне копіювання та телеметрія
    default void backup(Path backupDirectory) throws StorageException {
        throw new UnsupportedOperationException("Backup not supported");
    }
    default StorageMetrics metrics() throws StorageException { return null; }
      
    @Override  
    void close() throws StorageException;  
}
```

```java
package io.jlsm.api;

public sealed interface WriteBatch extends AutoCloseable permits io.jlsm.engine.DefaultWriteBatch {
    static WriteBatch create() {
        return new io.jlsm.engine.DefaultWriteBatch();
    }
    WriteBatch put(byte[] key, byte[] value);
    WriteBatch delete(byte[] key);
    WriteBatch deleteRange(byte[] fromKey, byte[] toKey);
    int operationCount();
    long byteSize();
    boolean isEmpty();
    void clear();
    @Override
    void close();
}

public interface Snapshot extends AutoCloseable {
    byte[] get(byte[] key) throws StorageException;
    ClosableIterator<Entry> scan(byte[] fromKey, byte[] toKey) throws StorageException;
    long sequenceNumber();
    @Override
    void close();
}

public interface ClosableIterator<T> extends AutoCloseable {  
    boolean hasNext() throws StorageException;  
    T next() throws StorageException; // Кидає NoSuchElementException, якщо досягнуто кінця  
    @Override  
    void close() throws StorageException;  
}
```

```java
package io.jlsm.api;

import java.util.Arrays;

public final class Entry {  
    private final byte[] key;  
    private final byte[] value;  
    private final boolean isTombstone;

    public Entry(byte[] key, byte[] value, boolean isTombstone) {  
        this.key = key == null ? new byte[0] : key.clone();  
        this.value = value == null ? null : value.clone();  
        this.isTombstone = isTombstone;  
    }

    public byte[] key() { return key.clone(); }  
    public byte[] value() { return value == null ? null : value.clone(); }  
    public boolean isTombstone() { return isTombstone; }

    @Override  
    public boolean equals(Object o) {  
        if (this == o) return true;  
        if (!(o instanceof Entry other)) return false;  
        return isTombstone == other.isTombstone   
                && Arrays.equals(key, other.key)   
                && Arrays.equals(value, other.value);  
    }

    @Override  
    public int hashCode() {  
        int result = Arrays.hashCode(key);  
        result = 31 * result + Arrays.hashCode(value);  
        return 31 * result + Boolean.hashCode(isTombstone);  
    }  
}
```

```java
package io.jlsm.api;

public enum CompactionStrategy { SIZE_TIERED, LEVELED }

public record DatabaseOptions(  
        DurabilityMode durabilityMode,  
        long memtableBytes,  
        int compactionTrigger,  
        int maxOpenScans,  
        long maxSnapshotBytes,  
        long maxIndexBytes,  
        int maxLiveTables,
        CompactionStrategy compactionStrategy
) {  
    public DatabaseOptions(
            DurabilityMode durabilityMode, long memtableBytes, int compactionTrigger,
            int maxOpenScans, long maxSnapshotBytes, long maxIndexBytes, int maxLiveTables
    ) {
        this(durabilityMode, memtableBytes, compactionTrigger, maxOpenScans,
             maxSnapshotBytes, maxIndexBytes, maxLiveTables, CompactionStrategy.SIZE_TIERED);
    }

    public static DatabaseOptions defaults() {  
        return new DatabaseOptions(  
                DurabilityMode.SYNC,  
                4L * 1024 * 1024, // 4 MB  
                4,                // compaction при 4 таблицях  
                4,                // max concurrent scans  
                8L * 1024 * 1024, // 8 MB RAM для snapshot scans  
                32L * 1024 * 1024,// 32 MB для Sparse Index  
                16,               // max live SST files (тригер в enforceStorageLimits)  
                CompactionStrategy.SIZE_TIERED  
        );  
    }  
}
```

```java
package io.jlsm.api;

public enum DurabilityMode { SYNC, BUFFERED }

public enum ErrorCode {  
    IO, CORRUPTION, UNSUPPORTED_FORMAT, UNSUPPORTED_STORAGE,  
    LOCKED, CLOSED, POISONED, FAILED, INTERRUPTED,  
    LIMIT_EXCEEDED, RESOURCE_LIMIT  
}

public record StorageMetrics(
        long putsCount, long getsCount, long deletesCount, long scansCount,
        long activeMemTableBytes, long immutableMemTableBytes,
        long totalMemoryBytes, long maxMemoryBudgetBytes,
        int liveTablesCount, long totalSSTableBytes, long totalWalBytes,
        int activeScansCount, long flushCount, long compactionCount,
        long backpressureWaitNanos, long highSequence,
        long backgroundCleanupFailures // додатковий 16-аргументний конструктор передає 0L
) { ... }
```

> **Узгоджені правила публічного API (обов'язкові для всіх модулів):**
> * **Порожні ключі:** усі ключі (`put`, `get`, `delete`, `WriteBatch`, `Snapshot`) та межі `deleteRange` або непорожні межі `scan` не можуть бути `null` чи `new byte[0]` (`IllegalArgumentException` через `RecordLimits`). `null` дозволено лише як необмежений край у `scan(fromKey, toKey)`.
> * **Ліміт 4063 B:** сумарна довжина `key + value` або `fromKey + toKey` не перевищує `4063` байтів (`RecordLimits.MAX_KEY_VALUE_TOTAL_BYTES`) і перевіряється до виділення `sequence`.
> * **Ресурси та закриття БД:** `Snapshot` і `ClosableIterator` повинні закриватися; при перевищенні `maxOpenScans` або `maxSnapshotBytes` кидається `StorageException(ErrorCode.LIMIT_EXCEEDED)`. Після `KVDatabase.close()` відкриті ітератори (`db.scan` і `snapshot.scan`) у `hasNext()`/`next()` кидають `StorageException(ErrorCode.CLOSED)`; власний `iterator.close()` завершує обхід тихо (`hasNext() == false`).
> * **`WriteBatch` / `Snapshot` vs `KVDatabase` після `close()`:** `WriteBatch` не потокобезпечний, не очищується автоматично при `db.write(batch)` (повторний запис повторює операції до виклику `clear()`). Виклик локально закритих `WriteBatch` / `Snapshot` кидає `IllegalStateException`, тоді як звернення до закритої `KVDatabase` чи до курсорів після `KVDatabase.close()` кидає `StorageException(ErrorCode.CLOSED)`.
> * **`DatabaseOptions` (`with...`) та `jqwik` seeds:** конфігурація реалізована як незмінний `record` з `with...`-методами та негайною валідацією (замість окремого `Builder`); у `jqwik` фіксовані `seed` зберігаються для регресійної детермінованості поряд із unseeded/multi-seed прогонами (`BloomFilterPropertyTest`, `DifferentialOracleTest`).
> * **`ErrorCode.POISONED`:** рушій переходить у `POISONED` лише при збої flush/compaction після початку коміту `MANIFEST`; помилки прибирання після коміту фіксуються в `StorageMetrics.backgroundCleanupFailures`.

```java
package io.jlsm.api;

import java.nio.file.Path;

public class StorageException extends Exception {  
    private final ErrorCode code;  
    public StorageException(ErrorCode code, String message) { super(message); this.code = code; }  
    public StorageException(ErrorCode code, String message, Throwable cause) { super(message, cause); this.code = code; }  
    public ErrorCode code() { return code; }  
}

public final class CorruptedLogException extends StorageException {  
    private final Path path;  
    private final long offset;  
    public CorruptedLogException(Path path, long offset, String detail) {  
        super(ErrorCode.CORRUPTION, "Corrupted log at " + path + ":" + offset + " - " + detail);  
        this.path = path; this.offset = offset;  
    }  
    public Path path() { return path; }  
    public long offset() { return offset; }  
}

public final class CorruptedTableException extends StorageException {  
    private final Path path;  
    private final long offset;  
    public CorruptedTableException(Path path, long offset, String detail) {  
        super(ErrorCode.CORRUPTION, "Corrupted table at " + path + ":" + offset + " - " + detail);  
        this.path = path; this.offset = offset;  
    }  
    public Path path() { return path; }  
    public long offset() { return offset; }  
}
```

### 3.2 Спільні внутрішні моделі (`io.jlsm.internal.model`)

```java
package io.jlsm.internal.model;

import java.util.Arrays;

public final class ByteKey implements Comparable<ByteKey> {  
    private final byte[] bytes;  
    private final int hashCode;

    private ByteKey(byte[] bytes) {  
        this.bytes = bytes.clone();  
        this.hashCode = Arrays.hashCode(this.bytes);  
    }

    public static ByteKey copyOf(byte[] bytes) {  
        return new ByteKey(bytes == null ? new byte[0] : bytes);  
    }

    public byte[] bytes() { return bytes.clone(); }  
    public int length() { return bytes.length; }

    @Override  
    public int compareTo(ByteKey other) {  
        return Arrays.compareUnsigned(this.bytes, other.bytes);  
    }

    @Override  
    public boolean equals(Object o) {  
        if (this == o) return true;  
        if (!(o instanceof ByteKey other)) return false;  
        return Arrays.equals(this.bytes, other.bytes);  
    }

    @Override  
    public int hashCode() { return hashCode; }  
}
```

```java
package io.jlsm.internal.model;

public enum RecordKind { PUT, DELETE, BATCH, RANGE_DELETE }

public sealed interface InternalRecord permits InternalRecord.Put, InternalRecord.Delete, InternalRecord.RangeDelete {
    ByteKey key();
    byte[] value();
    RecordKind kind();
    long sequence();
    boolean isTombstone();

    record Put(ByteKey key, byte[] value, long sequence) implements InternalRecord {
        @Override public RecordKind kind() { return RecordKind.PUT; }
        @Override public boolean isTombstone() { return false; }
    }

    record Delete(ByteKey key, long sequence) implements InternalRecord {
        @Override public byte[] value() { return null; }
        @Override public RecordKind kind() { return RecordKind.DELETE; }
        @Override public boolean isTombstone() { return true; }
    }

    record RangeDelete(ByteKey fromKey, ByteKey toKey, long sequence) implements InternalRecord {
        @Override public ByteKey key() { return fromKey; }
        @Override public byte[] value() { return toKey.bytes(); }
        @Override public RecordKind kind() { return RecordKind.RANGE_DELETE; }
        @Override public boolean isTombstone() { return true; }
        public RangeTombstone toRangeTombstone() { return new RangeTombstone(fromKey, toKey, sequence); }
    }
}

public record RangeTombstone(ByteKey fromKey, ByteKey toKey, long sequenceNumber) {
    public boolean covers(ByteKey targetKey, long targetSequence) {
        return containsKey(fromKey, toKey, targetKey) && sequenceNumber > targetSequence;
    }
    public boolean containsKey(ByteKey targetKey) {
        return containsKey(fromKey, toKey, targetKey);
    }
    public static boolean containsKey(ByteKey fromKey, ByteKey toKey, ByteKey targetKey) {
        return fromKey.compareTo(targetKey) <= 0 && targetKey.compareTo(toKey) < 0;
    }
}
```

```java
package io.jlsm.internal.model;

import io.jlsm.api.StorageException;

public interface RecordCursor extends AutoCloseable {  
    boolean advance() throws StorageException;  
    InternalRecord current(); // Кидає IllegalStateException, якщо advance() не викликано або повернув false  
    @Override  
    void close() throws StorageException;  
}
```

```java
package io.jlsm.internal.model;

public final class RecordLimits {
    public static final int MAX_KEY_VALUE_TOTAL_BYTES = 4063;
    public static void validateNonEmptyKey(byte[] key, String paramName);
    public static void validateKeyValueLength(int keyLen, int valLen);
    public static void validateRangeBoundsLength(int fromLen, int toLen);
}
```

### 3.3 Контракти взаємодії між Dev 1 та Dev 2

#### Контракт I/O диска (Dev 2 реалізує, Dev 1 і Dev 2 використовують)

```java
package io.jlsm.internal.io;

import java.io.IOException;  
import java.nio.ByteBuffer;  
import java.nio.file.Path;

public interface ChannelIO extends AutoCloseable {  
    int read(ByteBuffer dst, long position) throws IOException;  
    int write(ByteBuffer src, long position) throws IOException;  
    long size() throws IOException;  
    void truncate(long size) throws IOException;  
    void force(boolean metadata) throws IOException;  
    @Override void close() throws IOException;  
}

public interface StorageIO {  
    ChannelIO openRead(Path file) throws IOException;  
    ChannelIO createNew(Path file) throws IOException;  
    ChannelIO openReadWrite(Path file) throws IOException;  
    void atomicMove(Path source, Path target) throws IOException;  
    void syncDirectory(Path directory) throws IOException;  
    void deleteIfExists(Path file) throws IOException;  
    LockHandle acquireLock(Path lockFile) throws IOException;  
}

public interface LockHandle extends AutoCloseable {  
    @Override void close() throws IOException;  
}
```

#### Контракт Flush (Dev 1 викликає, Dev 2 реалізує)

```java
package io.jlsm.sst;

import io.jlsm.api.StorageException;  
import io.jlsm.internal.model.RecordCursor;  
import io.jlsm.manifest.TableMeta;

public interface SSTableFlusher {  
    // Створює durable .sst файл на диску.  
    // Важливо: Flusher НЕ змінює Manifest і НЕ видаляє WAL! Це робить Dev 1 після завершення.  
    TableMeta build(long fileId, RecordCursor sortedEntries) throws StorageException;  

    // Видаляє створений .sst файл (зокрема при відкаті невдалого split compaction).  
    default void deleteTableIfExists(long fileId) throws java.io.IOException {}  
}
```

#### Контракт Disk Reader (Dev 1 викликає, Dev 2 реалізує)

```java
package io.jlsm.sst;

import io.jlsm.api.StorageException;  
import io.jlsm.internal.model.ByteKey;  
import io.jlsm.internal.model.InternalRecord;  
import io.jlsm.internal.model.RecordCursor;  
import java.util.List;  
import java.util.Optional;

public interface DiskStorageReader {  
    // Точковий пошук по списку відкритих таблиць. Перемагає запис з максимальним sequence!  
    Optional<InternalRecord> search(List<TableHandle> pinnedTables, ByteKey key) throws StorageException;  
    Optional<InternalRecord> search(List<TableHandle> pinnedTables, ByteKey key, long maxSequence) throws StorageException;

    // Діапазонний скан по диску з K-way злиттям і дедуплікацією версій (з фільтром maxSequence та RangeTombstone)  
    RecordCursor scanDisk(List<TableHandle> pinnedTables, ByteKey fromKey, ByteKey toKey) throws StorageException;  
    RecordCursor scanDisk(List<TableHandle> pinnedTables, ByteKey fromKey, ByteKey toKey, long maxSequence) throws StorageException;
}
```

#### Контракт Compaction (Dev 1 планує, Dev 2 виконує злиття)

```java
package io.jlsm.compaction;

import io.jlsm.api.StorageException;  
import io.jlsm.manifest.TableMeta;  
import io.jlsm.sst.TableHandle;  
import java.util.List;  
import java.util.Optional;

public interface Compactor {  
    // Виконує K-Way Merge переданих таблиць.  
    // Якщо всі таблиці порожні або всі записи знищені Tombstones, повертає Optional.empty().  
    // retainTombstones визначається через CompactionPlan.retainTombstones() (!includesBaseGeneration):  
    // false при ущільненні з базовим поколінням, true при minor compaction чи неповному охопленні.  
    Optional<TableMeta> build(long outputId, List<TableHandle> pinnedInputs, boolean retainTombstones)   
            throws StorageException;  

    // Розбиття вихідного потоку на таблиці цільового розміру targetFileSizeBytes (Scope Extension)
    default List<TableMeta> buildSplit(java.util.function.LongSupplier nextFileIdSupplier,
            List<TableHandle> pinnedInputs, boolean retainTombstones, long targetFileSizeBytes)
            throws StorageException { ... }
}

// Стратегія планування compaction (обирається через DatabaseOptions.compactionStrategy():
// SIZE_TIERED або LEVELED; власний планувальник можна передати у DatabaseFactory.open(..., planner))
public interface CompactionPlanner {
    Optional<CompactionPlan> plan(List<TableHandle> liveTables);
    Optional<CompactionPlan> planFullCompaction(List<TableHandle> liveTables);
    default void recordCompaction(CompactionPlan plan, List<TableHandle> newTables) {}
}
```

> **Жорсткість контрактів (PR 1):**
> * `MemTable.get(key, maxSequence)`, `MemTable.scan(from, to, maxSequence)`, `MemTable.rangeTombstones()`, `TableHandle.rangeTombstones()` і обидва `maxSequence`-методи `DiskStorageReader` є **абстрактними** (без небезпечних `default`-реалізацій); єдиний capability-default — `TableHandle.mightContain(key)`.
> * `TableMeta` має поле `int level` (із 5-аргументним конструктором сумісності `level = 0`), а `CompactionPlan` має 4 поля `(selectedTables, targetFileSizeBytes, includesBaseGeneration, tierIndex)` із похідним методом `retainTombstones() { return !includesBaseGeneration; }`.
> * `TableHandle.close()` знімає виключно власник-посилання (ідемпотентно), тоді як `pin()`/`unpin()` належать читачам (цільова реалізація у `DefaultTableHandle` — в PR Dev 2).

## 4. Специфікація бінарних форматів (Byte-level Specification)

Усі числа серіалізуються у форматі **BIG_ENDIAN**.  
Контрольна сума — стандартний **IEEE 802.3 CRC32** (`java.util.zip.CRC32`).

### 4.1 Загальний заголовок файлів (32 байти)

Файли `.wal` та `.sst` починаються з однакового 32-байтового заголовка:

```text
 0                   1                   2                   3  
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1  
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+  
|                       Magic (4 байти)                         |  
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+  
|                   Format Version = 1 (4 байти)                |  
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+  
|                       File ID (8 байтів)                      |  
|                                                               |  
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+  
|         Block Size (4 байти) [WAL: 0, SST: 4096]              |  
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+  
|     Reserved / Flags (4 байти) [WAL/legacy: 0, SST flags]     |  
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+  
|                     Header Size = 32 (4 байти)                |  
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+  
|                   Header CRC32 (байти 0..27)                  |  
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

* **Magic значення:**  
  * WAL: `0x4A57414C` (ASCII: `JWAL`)  
  * SST: `0x4A535354` (ASCII: `JSST`)

### 4.2 Формат кадру WAL (Write-Ahead Log Frame)

Кадри йдуть послідовно після заголовка (зміщення 32). Кожен кадр містить:

```text
+----------------+----------------+----------------+----------------+----------------+------------------+------------------+  
| CRC32 (4B)     | Sequence (8B)  | Type (1B)      | KeyLen (4B)    | ValLen (4B)    | Key (KeyLen B)   | Val (ValLen B)   |  
+----------------+----------------+----------------+----------------+----------------+------------------+------------------+
```

* CRC32: обчислюється над усіма наступними байтами кадру: від `Sequence` до кінця `Val`.  
* Type: `0x01` для PUT, `0x02` для DELETE, `0x03` для BATCH (Scope Extension Dev 1), `0x04` для RANGE_DELETE (Scope Extension).  
* Для DELETE поле `ValLen` обов'язково дорівнює 0, байти `Val` відсутні.  
* Для кадру RANGE_DELETE (0x04): `KeyLen` = `FromKeyLen`, `ValLen` = `ToKeyLen`, за ними йдуть `FromKey` та `ToKey`.
* Для кадру BATCH (0x03):
  * `Sequence` (8B) — початковий sequence number батчу.
  * `KeyLen` (4B) використовується як `OpCount` (кількість операцій у батчі).
  * `ValLen` (4B) використовується як `PayloadLength` (сумарний розмір серіалізованих записів батчу).
  * Вміст Payload: `[OpType: 1B (0x01/0x02/0x04) | KeyLen: 4B | ValLen: 4B | KeyBytes | ValBytes] * OpCount`.
  * CRC32 обчислюється над усім кадром батчу. Пошкоджений хвіст логу усікається цілком (All-or-Nothing).

### 4.3 Формат SSTable

```text
+-------------------------------------------------------------------------------+  
| Common Header (32 байти, Magic = JSST, BlockSize = 4096)                      |  
+-------------------------------------------------------------------------------+  
| Data Block 0 (Рівно 4096 байтів)                                              |  
+-------------------------------------------------------------------------------+  
| Data Block 1 (Рівно 4096 байтів)                                              |  
+-------------------------------------------------------------------------------+  
| ...                                                                           |  
+-------------------------------------------------------------------------------+  
| Bloom Filter Block (Змінна довжина: m = n * 10 бітів, Scope Extension Dev 2) |  
+-------------------------------------------------------------------------------+  
| Sparse Index Block (Змінна довжина)                                           |  
+-------------------------------------------------------------------------------+  
| Footer (Рівно 40 байтів)                                                      |  
+-------------------------------------------------------------------------------+
```

#### Структура Data Block (рівно 4096 байтів):

1. `recordCount` (4 байти, int) — кількість записів у блоці.  
2. `usedBytes` (4 байти, int) — зміщення кінця корисних даних у блоці (від 8 до 4092).  
3. Послідовність записів: `[Sequence(8B) | KeyLen(4B) | ValLen(4B) | Flags(1B) | Key | Value]`  
   * Flags: `0x00 = PUT`, `0x01 = DELETE`, `0x02 = RANGE_DELETE` (`Key` містить `fromKey`, `Value` містить `toKey`).  
4. Zero Padding: байти `0x00` від `usedBytes` до зміщення 4092.  
5. `blockCRC32` (4 байти): зміщення 4092..4095. CRC32 обчислюється над першими 4092 байтами блоку!

#### Структура Sparse Index:

Розміщується після останнього Data Block (та опційного Bloom Filter Block, якщо його увімкнено; точне зміщення задається в `Footer.indexOffset`).

1. `blockCount` (4 байти, int) — кількість блоків $N$.  
2. Для кожного блоку $i$ від $0$ до $N-1$:  
   * `blockOffset` (8 байтів, long)  
   * `blockSize` (4 байти, int = 4096)  
   * `firstKeyLen` (4 байти, int)  
   * `firstKeyBytes` (`firstKeyLen` байтів)  
3. `indexCRC32` (4 байти) — контрольна сума всіх попередніх байтів індексу.

#### Структура Footer (останні 40 байтів файлу):

| Поле | Тип | Зміщення у Footer | Опис |
| :---- | :---- | :---- | :---- |
| `indexOffset` | long (8B) | 0..7 | Зміщення початку Sparse Index у файлі |
| `indexLength` | long (8B) | 8..15 | Довжина індексу в байтах (включно з `indexCRC32`) |
| `totalRecordCount` | long (8B) | 16..23 | Загальна кількість записів у файлі |
| `blockCount` | int (4B) | 24..27 | Кількість блоків $N$ |
| `formatVersion` | int (4B) | 28..31 | Завжди 1 |
| `magic` | int (4B) | 32..35 | `0x4A4C534D` (ASCII: JLSM) |
| `footerCRC32` | int (4B) | 36..39 | CRC32 над першими 36 байтами Footer |

### 4.4 Формат MANIFEST (Каталог стану)

Файл MANIFEST зберігає історію знімків стану системи у вигляді append-only логу:

* **Manifest Header (16 байтів):**  
  `Magic(4B: 0x4A4D414E = JMAN) | Version(4B: 1) | Reserved(4B: 0) | CRC32(4B: байти 0..11)`  
* **Snapshot Frame:**  
  `payloadLength(4B) | Payload | frameCRC32(4B: довжина + payload)`  
* **Payload структура:**  
  ```text
  epoch:long (8B) | nextFileId:long (8B) | highSequence:long (8B)  
  walCount:int (4B) | tableCount:int (4B)  
  walCount * [walId:long (8B) | isSealed:byte (1B)]  
  tableCount * [tableId:long (8B) | minSeq:long (8B) | maxSeq:long (8B) | recordCount:long (8B) | fileSize:long (8B) | level:int (4B)]
  ```

> **Примітка M10:** формат запису таблиці в `MANIFEST` розширено до 44 байтів (`... | fileSize(8B) | level(4B)`) із оновленням golden-фікстури `manifest-minimal.bin`, щоб рівні `LeveledCompactionPlanner` зберігалися після рестарту.

## 5. Покрокові алгоритми операцій (Execution Workflows)

### 5.1 Алгоритм put(key, value), delete(key) та deleteRange(fromKey, toKey) (Dev 1)

```mermaid
sequenceDiagram
    autonumber
    actor Client as Клієнт
    participant Engine as DefaultStorageEngine
    participant Budget as MemoryBudgetManager
    participant WAL as WalLog
    participant MT as Active MemTable

    Client->>Engine: put(key, value) / delete / deleteRange
    Engine->>Engine: Валідація через RecordLimits (<= 4063B)
    Engine->>Budget: checkBackpressure() + enforceStorageLimits()
    Engine->>Engine: Захопити stateLock та ensureOpen()

    opt Досягнуто ліміту MemTable / WAL / пам'яті
        Engine->>Engine: rotateMemTable() [Active -> Immutable + новий WAL + MANIFEST]
        Engine->>Engine: flushImmutableMemTable() [Синхронний Flush + clean WAL]
        Engine->>Engine: scheduleCompaction() [За потреби фонове ущільнення]
    end

    Engine->>Engine: seq = ++highSequence
    Engine->>WAL: append(...) / appendRangeDelete(...) + CRC32
    opt durabilityMode == SYNC
        WAL->>WAL: channel.force(false)
    end

    Engine->>MT: insert(ByteKey, InternalRecord(seq), maxOpenSnapshotSeq)
    Engine->>Budget: update(delta)
    Engine->>Engine: Відпустити stateLock
    Engine-->>Client: void (Успіх)
```

1. **Валідація аргументів:** через `RecordLimits` перевірити непорожні ключі, `value != null` (для `put`), `fromKey < toKey` (для `deleteRange`) та сумарний розмір `<= 4063` B до інкременту `sequence`. При порушенні — `IllegalArgumentException`.  
2. **Контроль тиску та лімітів:** `memoryBudgetManager.checkBackpressure()` та `enforceStorageLimits()` (за потреби примусове ущільнення або `LIMIT_EXCEEDED`).  
3. **Захоплення блокування та превентивна ротація:** `stateLock.lock()`, `ensureOpen()` і `checkAndRotateMemTable()` — при заповненні `activeMemTable`, активного WAL або тиску пам'яті виконується `rotateMemTable()` (переведення в `immutableMemTable`, відкриття нового `.wal`, коміт `MANIFEST`), синхронний `flushImmutableMemTable()` та `scheduleCompaction()`.  
4. **Запис у журнал (WAL):** отримати `seq = ++highSequence`, записати бінарний кадр у `.wal` (`force(false)` для `DurabilityMode.SYNC`).  
5. **Оновлення пам'яті:** вставити `InternalRecord` у `activeMemTable.insert(..., maxOpenSnapshotSequence)` з обліком `historyMap` і оновити `memoryBudgetManager.update(delta)`.  
6. **Звільнення блокування:** `stateLock.unlock()`.

### 5.2 Алгоритм write(WriteBatch) (Dev 1 — Scope Extension)

```mermaid
sequenceDiagram
    autonumber
    actor Client as Клієнт
    participant Engine as DefaultStorageEngine
    participant Budget as MemoryBudgetManager
    participant WAL as WalLog
    participant MT as Active MemTable

    Client->>Engine: write(batch)
    Engine->>Engine: Валідація (DefaultWriteBatch, непорожній)
    Engine->>Budget: checkBackpressure() + enforceStorageLimits()
    Engine->>Engine: Захопити stateLock та checkAndRotateMemTable()
    Engine->>Engine: startSeq = highSequence + 1
    Engine->>WAL: appendBatch(startSeq, ops) [кадр 0x03 з PUT/DELETE/RANGE_DELETE + CRC32]
    Engine->>Engine: highSequence += ops.size()
    Engine->>MT: Послідовне insert(..., maxSnapSeq) + Budget.update(delta)
    Engine->>Engine: checkAndRotateMemTable()
    Engine->>Engine: Відпустити stateLock
    Engine-->>Client: void (Успіх)
```

1. **Валідація:** перевірити `DefaultWriteBatch` і непорожній список операцій (порожній батч — швидке повернення без WAL).  
2. **Контроль пам'яті та лімітів:** `memoryBudgetManager.checkBackpressure()` і `enforceStorageLimits()`.  
3. **Захоплення блокування та ротація:** `stateLock.lock()`, `ensureOpen()`, `checkAndRotateMemTable()`.  
4. **Атомарний запис у WAL:** сформувати єдиний кадр `BATCH (0x03)` із послідовністю `startSeq = highSequence + 1`; при збої диска WAL виконує `truncate` до позиції перед батчем.  
5. **Оновлення MemTable та лімітів:** після успіху WAL збільшити `highSequence += count`, застосувати кожну операцію (`PUT`, `DELETE`, `RANGE_DELETE`) у `activeMemTable` і викликати `checkAndRotateMemTable()`.  
6. **Звільнення блокування:** `stateLock.unlock()`.

### 5.3 Алгоритм get(key) та snapshot.get(key) (Dev 1 + Dev 2)

```mermaid
flowchart TD
    Start(["get(key) / snapshot.get(key)"]) --> Validate["RecordLimits: валідація ключа"]
    Validate --> Lock["Захопити stateLock"]
    Lock --> CheckMem["Пошук bestMem у Active + Immutable MemTable (<= maxSeq, з урахуванням RangeTombstones)"]
    CheckMem --> FastPath{"bestMem != null і seq > maxTableSequence?"}

    FastPath -->|"Так: RAM новіший за всі SSTables"| UnlockFast["Відпустити stateLock без pin()"]
    UnlockFast --> CheckTomb

    FastPath -->|"Ні: можлива новіша версія на диску"| PinTables["pin(liveTables), потім відпустити stateLock"]
    PinTables --> DiskSearch["DiskStorageReader.search(pinnedTables, key, maxSeq)"]
    DiskSearch --> LoopTables["Таблиці: новіші -> старіші"]
    LoopTables --> CheckFilter{"BloomFilter містить або є RangeTombstone?"}
    CheckFilter -->|"Ні: пропуск таблиці"| NextTable["До наступної таблиці"]
    NextTable --> LoopTables
    CheckFilter -->|"Так"| ReadBlock["SparseIndex -> 4KB Data Block -> scan + RangeTombstone"]
    ReadBlock --> LoopTables
    LoopTables -->|"Усі таблиці перевірено"| MergeBest["Обрати запис із найбільшим sequence (RAM vs Disk)"]
    MergeBest --> Unpin["finally: unpinTables() + cleanObsoleteTables()"]
    Unpin --> CheckTomb{"Запис відсутній / DELETE / RangeTombstone?"}

    CheckTomb -->|"Так"| RetNull(["Повернути null"])
    CheckTomb -->|"Ні"| RetVal(["Повернути копію value"])
```

*Примітка щодо узгодженості та оптимізації (Cluster B + Саботаж #16):* точковий пошук у `DefaultStorageEngine.get` і `DefaultSnapshot.get` використовує спільне правило `resolveRecord(...)`. Під `stateLock` порівнюється знайдена в пам'яті версія з `maxTableSequence`: якщо вона новіша (`sequence > maxTableSequence`), результат повертається без `pin()` дискових таблиць; інакше всі живі таблиці закріплюються (`pin()`) ще **до** зняття `stateLock`, передаються в `DiskStorageReader.search` (який перевіряє і Bloom Filter, і `RangeTombstone`), а в `finally` виконується `unpinTables(...)` із викликом `cleanObsoleteTables()` при закритті застарілої таблиці останнім читачем.

### 5.4 Алгоритм scan(fromKey, toKey) (Dev 1 + Dev 2)

1. **Захоплення MVCC-позиції та pin таблиць (Dev 1):**  
   * Під `stateLock` перевірити стан `OPEN` та ліміт `maxOpenScans`, зафіксувати `snapshotSeq = highSequence`.  
   * Відкрити MVCC-курсори `activeMemTable.scan(fromKey, toKey, snapshotSeq)` та (за наявності) `immutableMemTable.scan(fromKey, toKey, snapshotSeq)` поверх `ConcurrentSkipListMap` без повної матеріалізації чи копіювання діапазону.  
   * Зафіксувати (`pin()`) поточний список `List<TableHandle>` дискових таблиць (збільшити їх ref-counter) та зібрати активні `RangeTombstone`.  
   * Зареєструвати новий `ClosableIterator` у реєстрі відкритих ітераторів.  
2. **K-Way Merge (Dev 2):**  
   * Ініціалізувати `DefaultMergedIterator` (`PriorityQueue<CursorHead>`) з компаратором:  
     1. За зростанням `key` (`ByteKey` беззнаково).  
     2. При однакових ключах — за спаданням `sequence` (найновіша версія першою).  
    * Під час кожного виклику `advance()`:  
      * Отримати запис з найменшим ключем.  
      * Пропустити (дедуплікувати) всі наступні записи з тим самим ключем і меншим `sequence`.  
      * Перевірити затінення активними `RangeTombstone` (`RangeTombstone.sequenceNumber > record.sequence`, а для `RangeDelete` — збереження не поглинутих діапазонів з тим самим `fromKey`) та фільтрувати точкові Tombstones, повертаючи `Entry(key, value, false)`.  
3. **Закриття ітератора:**  
   * При виклику `iterator.close()` або досягненні EOF відпустити pins дискових таблиць (`unpin()`) і видалити ітератор з реєстру.

### 5.5 Алгоритм Flush (Dev 1 + Dev 2)

```mermaid
sequenceDiagram
    autonumber
    participant Engine as DefaultStorageEngine (Dev 1)
    participant Flusher as SSTableFlusher (Dev 2)
    participant Disk as Диск (.sst.tmp -> .sst)
    participant Manifest as ManifestStore (Dev 1)

    Engine->>Engine: Отримати cursor з immutableMemTable (під stateLock)
    Engine->>Flusher: build(sstFileId, cursor)

    loop Формування блоків по 4KB
        Flusher->>Disk: writeBlock(DataBlock 4KB + CRC32)
        Flusher->>Flusher: Додати запис у SparseIndex (offset, firstKey)
    end

    Flusher->>Disk: writeBloomFilter(BloomFilter 156B+ / header)
    Flusher->>Disk: writeIndex(SparseIndex + CRC32)
    Flusher->>Disk: writeFooter(Footer 40B + CRC32)
    Flusher->>Disk: channel.force(true)
    Flusher->>Disk: atomicMove(.sst.tmp -> .sst)
    Flusher->>Disk: syncDirectory() [при збої: видалити .sst]
    Flusher-->>Engine: TableMeta(id, minSeq, maxSeq, records, size, level=0)

    Engine->>Engine: DefaultTableHandle.open(sstPath, tableMeta)
    Engine->>Manifest: commit(remove: flushedWALs, add: tableMeta 44B)
    Engine->>Engine: liveTables.add, immutableMemTable = null, release budget
    Engine->>Disk: walLog.deleteRetired(flushedWALs)
    Engine->>Engine: scheduleCompaction() [за потреби фонове злиття]
```

### 5.6 Алгоритм фонового злиття Compaction (Dev 2 + Dev 1)

1. **Тригер та планування (Dev 1 + Dev 2):** Після Flush або при рестарті/перевищенні `maxLiveTables` планувальник (`SizeTieredCompactionPlanner` або `LeveledCompactionPlanner`) перевіряє потребу в ущільненні. У STCS планування спрацьовує лише за наявності достатньої кількості неповних таблиць (`< fullTableThresholdBytes()`), щоб база в простої не зациклювалась.  
2. **Підготовка (Dev 1):** Під `stateLock` фіксуються відібрані `pinnedInputs`, резервуються ідентифікатори вихідних файлів, а також передається флаг `retainTombstones = !plan.includesBaseGeneration()`.  
3. **Виконання злиття (Dev 2):**  
   * Відкривається K-Way Merge курсор (`DefaultMergedIterator` із відсортованим вікном активних `RangeTombstone`) по `pinnedInputs`.  
   * Вихідний потік записується через `build` або `buildSplit` (із розбиттям на цільовий розмір файлу без розриву записів одного ключа). У разі збою всі тимчасові й часткові `.sst` файли видаляються до зняття `pin()`.  
   * **Правило очищення Tombstone:** Надгробки знищуються остаточно (`retainTombstones == false`) **лише** тоді, коли `plan.includesBaseGeneration() == true` (немає жодної старішої необраної таблиці на тому самому чи нижчих рівнях).  
   * Якщо після злиття не залишилося жодного запису, новий файл не створюється.  
4. **Атомарна публікація (Dev 1):**  
   * Під `stateLock` виконується запис у MANIFEST: одночасно видаляються всі вхідні tableId і додається нова outputTable (якщо вона не порожня).  
   * Оновлюються посилання на відкриті таблиці в `StorageEngine`.  
   * Старі файли `.sst` позначаються як застарілі й фізично видаляються з диска, як тільки їхній ref-counter від відкритих scans стане рівним 0.

### 5.7 Алгоритм аварійного відновлення Recovery (Dev 1)

При старті `KVDatabase.open()`:

1. Захопити блокування каталогу через `StorageIO.acquireLock("LOCK")`. Якщо файл зайнятий іншим процесом — кинути `StorageException(ErrorCode.LOCKED)`.  
2. Прочитати MANIFEST:  
   * Знайти останній валідний знімок Catalog.  
   * Якщо наприкінці файлу виявлено незавершений кадр через збій живлення (Torn Write), обрізати файл до останнього цілісного кадру через `truncate()` та викликати `force(true)`.  
3. Валідація дискових таблиць: перевірити наявність і цілісність заголовків усіх `.sst` файлів, перелічених у Catalog.  
4. Відновлення з WAL:  
   * Відкрити всі незакриті WAL-файли з каталогу в порядку зростання їхніх ID.  
   * Прочитати кадри послідовно. Для кожного валідного кадру звірити CRC32.  
   * Якщо останній кадр обірвано — обрізати хвіст (Torn-write recovery). Якщо пошкоджено заголовок чи CRC32 всередині файлу — кинути `CorruptedLogException`.  
   * Завантажити відновлені записи у MemTable. Якщо розмір перевищує поріг — викликати аварійний Flush у SSTable з прапорцем `retainTombstones = true`.  
5. Визначити актуальний `highSequence = max(manifest.highSequence, recoveredSeq)`.  
6. Створити новий активний `.wal` файл, зареєструвати його в MANIFEST і перейти в стан OPEN.

## 6. Стратегія симуляції збоїв (Fault Injection Plan)

Для тестування надійності **Dev 2** надає тестову обгортку `FaultInjectingStorage`, яка дозволяє програмувати збої I/O:

```java
public interface FaultInjector {  
    void failAfterBytesWritten(long byteCount);  
    void failOnFsync(boolean shouldFail);  
    void corruptNextWrite(boolean corruptCRC);  
    void setDiskFull(boolean diskFull);  
    void failOnCreateNew(boolean shouldFail);  
    void failOnAtomicMove(boolean shouldFail);  
    void failOnDeleteIfExists(boolean shouldFail);  
    void failOnSyncDirectory(boolean shouldFail);  
    void failOnNthIoCall(long callNumber);  
    long ioCallCount();  
    void setMaxReadBytesPerCall(int maxBytesPerCall);  
    void setMaxWriteBytesPerCall(int maxBytesPerCall);  
    long readCallCount();  
    long writeCallCount();  
    void reset();  
}
```

### Матриця тестів стійкості:

| ID тесту | Точка інжекції відмови | Симуляція збою | Очікувана поведінка системи |
| :---- | :---- | :---- | :---- |
| **FI-01** | `WalWriter.append` / `appendBatch` | Обрив запису на середині заголовка чи кадру WAL (Torn Write) | Після restart база детектує неповний кадр на EOF, успішно обрізає хвіст (`truncate`), попередні записи відновлено без часткових батчів. |
| **FI-02** | `WalWriter.append` | Інверсія 1 біта всередині закритого кадру WAL (Bit Rot) | При спробі відновлення кидається `CorruptedLogException`. База відмовляється відкриватися на пошкоджених даних. |
| **FI-03** | `SSTableFlusher.build` | Збій процесу під час запису SSTable до запису Footer (`.sst.tmp`) | Файл `.sst.tmp` ігнорується та видаляється під час старту, файл `.sst` не створюється. Дані на 100% відновлюються з WAL-файлу. |
| **FI-04** | `ManifestStore.commit` | Падіння живлення під час дозапису в `MANIFEST` або після rename SSTable до видалення `.wal` | Неповний кадр маніфесту обрізається до попереднього валідного знімка; паралельні SSTable + WAL дедуплікуються за `sequence`. |
| **FI-05** | `ChannelIO.force` | Симуляція помилки контролера диска при `fsync` у `DurabilityMode.SYNC` | Метод `put()` кидає `StorageException(ErrorCode.IO)` і відкочує недозаписаний кадр WAL. Запис не потрапляє в MemTable. |
| **FI-06** | `FaultInjector.setDiskFull` / `Compactor` | Помилка нестачі місця на диску при записі або падіння процесу під час `Compactor.build` / `buildSplit` | `put()` відкидає зміну (`StorageException`) без зміни MemTable; незавершені `.sst.tmp` / розбиті таблиці відкочуються, вхідні SSTables незмінні. |
| **FI-07** | `DefaultTableHandle` / `ChannelIOUtils` | Пошкодження Header/Footer (`0x4A4C534D`), `SparseIndex`, CRC блоку чи короткі неаварійні `read`/`write` | Пошкоджені структури викликають `StorageException(ErrorCode.CORRUPTION)` без глушення або часткового кешування; короткі I/O (`n < remaining`) прозоро дочитуються/дописуються. |

## 7. Покроковий план розробки та інтеграції

```mermaid
gantt
    title Графік паралельної розробки (віхи M0–M10)
    dateFormat  YYYY-MM-DD
    axisFormat  Віха %j

    section Спільні контракти
    M0 - Інтерфейси, моделі, бінарні layout, mock fixtures :done, m0, 2026-10-01, 3d

    section Dev 1 (RAM, WAL, Snapshots & Recovery)
    M1 - MemTable та WalWriter з CRC32                     :done, m1_1, after m0, 5d
    M2 - WalReader, ManifestStore та початковий Recovery   :done, m2_1, after m1_1, 5d
    M3 - StorageEngine оркестрація та життєвий цикл        :done, m3_1, after m2_1, 5d

    section Dev 2 (Disk, SSTable & Compaction)
    M1 - StorageIO, Block 4KB кодеки та SSTableWriter      :done, m1_2, after m0, 5d
    M2 - SparseIndex, Footer та SSTableReader              :done, m2_2, after m1_2, 5d
    M3 - K-Way MergedIterator та чистий Compactor          :done, m3_2, after m2_2, 5d

    section Інтеграційні та фінальні гейти
    M4 - Спільна інтеграція Flush (MemTable -> SSTable)    :done, m4, after m3_1, 4d
    M5 - Інтеграція фонового Compactor та scan()           :done, m5, after m4, 4d
    M6 - Закриття проміжного аудиту (баги 1-7, WAL FSM)    :done, m6, after m5, 4d
    M7 - CLI демонстрація JLsmCli, REPL, бенчмарк, інспектор :done, m7, after m6, 3d
    M8 - Scope Extensions (WriteBatch, BloomFilter, Snapshot, RangeDelete) :done, m8, after m7, 4d
    M9 - LeveledCompactionPlanner, оракул та регресії #8-#22 :done, m9, after m8, 4d
    M10 - Стабілізація, рефакторинг контрактів і PITest STRONGER :done, m10, after m9, 4d
```

### Етап 1: Віха M0 (Спільний старт — обов'язково для обох)

1. Створити єдиний Maven-репозиторій. Додати `module-info.java` та структуру пакетів.  
2. Зафіксувати спільні моделі (`ByteKey`, `InternalRecord`, `RecordCursor`).  
3. Створити директорію `src/test/resources/fixtures` із заздалегідь згенерованими `.bin` файлами мінімального WAL та SSTable із перевіреними вручну значеннями CRC32.

### Етап 2: Паралельна розробка (M1 — M3)

* **Dev 1** працює в ізоляції: тестує `WalWriter` і `MemTable`. Замість реального диска використовує in-memory реалізацію `StorageIO`.  
* **Dev 2** працює в ізоляції: тестує запис та читання файлів `.sst`. Замість живого рушія подає статичні списки записів через мок-курсор `RecordCursor`.

### Етап 3: Перша точка інтеграції — Flush (M4)

* **Dev 1** підключає реальний `SSTableFlusher` від Dev 2 до процесу ротації MemTable.  
* Тест інтеграції: запис 10 000 ключів → спрацьовує Flush → створюється перший легітимний `.sst` файл → WAL видаляється → точковий `get()` вичитує дані з файлу.

### Етап 4: Друга точка інтеграції — Compaction & Scan (M5)

* Підключення фонового воркера. Коли накопичується 4 файли SSTable, воркер викликає `Compactor` від Dev 2.  
* Запуск диференційного тесту D-01: 100 000 випадкових операцій паралельно на J-LSM та `java.util.TreeMap`. Стан має бути 100% ідентичним.

### Етап 5: Закриття аудиту та інтерфейси (M6 — M7)

* **Віха M6:** Усунення зауважень проміжного аудиту (баги №1–№7). Єдина машина станів життєвого циклу WAL (`ACTIVE -> SEALED -> FLUSHED`), точний облік дельти пам'яті, відкат WAL при часткових помилках запису, введення `sealed interface InternalRecord`, очищення кастів `TableHandle`, додавання 8 перевірок гіпотез викладача та багатопотокового стрес-тесту.  
* **Віха M7:** Створення інтерактивної демонстраційної утиліти `JLsmCli` з REPL, покроковим демо для захисту, бенчмарком та інспектором файлів.

### Етап 6: Scope Extension та фінальний захист (M8 — M9)

* **Віха M8 (Scope Extension — добір до ≥ 3 000 core LOC на людину):**
  * **Dev 1:** Атомарні пакети запису `WriteBatch` (інтерфейс, бінарний кадр WAL 0x03 BATCH, все-або-нічого відновлення, тест стійкості R-03 та property-тест P-06) та консистентні знімки `Consistent Read Snapshots` (інтерфейс `Snapshot`, ізоляція на рівні фіксованого sequence number, версіонування в `DefaultMemTable`, закріплення SSTables через ref-counting, property-тест P-08).
  * **Dev 2:** Фільтри Блума для SSTable (`BloomFilter`, хешування, інтеграція в точковий пошук, тест P-07) та розширений `Compactor` з розбиттям вихідного потоку на таблиці фіксованого розміру (SSTable Splitting / Leveled Compaction Planner).
  * **Спільно (Scope Extension #4):** Видалення діапазонів `Range Deletes / Range Tombstones` (інтерфейси `deleteRange` у `KVDatabase` та `WriteBatch`, бінарний кадр WAL 0x04, прапорець блоків SSTable 0x02, інтервальні томбстоуни `RangeTombstone` та затінення в `DefaultMergedIterator`, повна інтеграція зі Snapshot-ізоляцією, 8 наскрізних інтеграційних тестів `RangeDeleteTest`).
* **Віха M9:** Фінальний прогін мутаційного тестування **Pitest (≥ 80%)**, лінійне покриття **≥ 90%**, аудит обсягу коду ядра (разом ≥ 6 000 LOC на команду) та захист проєкту.

### Етап 7: Фінальний аудит і стабілізація (Віха M10 — план роботи Dev 1 та Dev 2)

Після мерджу **PR 1 (`feat/shared-contracts-cleanup`)** обидва розробники працюють паралельно у власних гілках від нового `main`, не змінюючи заморожених контрактів у `io.jlsm.api` та `io.jlsm.internal.model` (підключення `CompactionStrategy` у рушії/CLI повертає `LeveledCompactionPlanner` (+354 LOC) до ядра, а разом із `WalList`/`WalLog` та `RangeTombstones` обсяг ядра перевищує поріг **≥ 6 000 LOC**):

#### 1. Гілка Dev 1 (`fix/dev1-manifest-memtable-engine`) — пакети `mem`, `wal`, `manifest`, `engine`, `cli`

1. **MANIFEST, Recovery та Diagnostics (баги #10, #11, #19, саботаж #08, Cluster A):**
   * У `RecoveryManager.recover`: спершу відкривати read-write `DefaultManifestStore` (відновлює/обрізає torn tail і кидає `ErrorCode.CORRUPTION` при пошкодженому magic/кадрі), а `StorageDiagnostics.cleanupOrphanFiles` запускати **після** цього і лише коли `MANIFEST` існував до відкриття.
   * У `StorageDiagnostics.inspect`: суворо read-only режим (`openRead` без `truncate`) та коректний підрахунок `tornFrames` для `MANIFEST` і `.wal`.
   * Зберігати `TableMeta.level` (4B) у `DefaultManifestStore` + оновити `MANIFEST` golden-фікстуру та §4.4 цього документа.
   * Прибрати 4 копії стану WAL (`Cluster A`): впровадити імутабельний `WalList` та єдиного власника операцій `WalLog`, оптимізувати ротацію/закриття порожніх `.wal` при частих `open`/`close` (баг #12) і перевірити порядок replay WAL при відновленні (саботаж #08).
2. **MemTable, WAL і Snapshots (баги #8, #9, Cluster D):**
   * У `DefaultMemTable`: єдиний метод `account(delta)` для live map + `historyMap` + `rangeTombstones`; відсікати перезаписані версії, які не видно жодному відкритому `Snapshot` (`minActiveSnapshotSequence`).
   * Додати перевірку розміру активного WAL до тригера ротації MemTable, щоб багаторазовий перезапис одного ключа не роздував `.wal`.
   * Реалізувати жорстке обмеження `maxSnapshotBytes` (`ErrorCode.LIMIT_EXCEEDED`) та облік пам'яті, закріпленої відкритими знімками.
   * Уніфікувати валідацію порожніх ключів та ліміту 4063B через `RecordLimits` у `put`, `get`, `delete`, `scan`, `deleteRange`, `WriteBatch`, `Snapshot` до інкременту `sequence` (баг #9).
3. **Життєвий цикл Engine та помилки (баги #20, #21, #22, Clusters B, C, E, саботажі #12, #16, #30, #34):**
   * **Cluster B:** єдина функція читання `resolve(key, maxSequence)` для `DefaultStorageEngine.get` і `DefaultSnapshot.get` із fast-path перевіркою `maxTableSequence` під `stateLock` (і `pin` до розблокування — саботаж #16).
   * **Cluster C / баг #22:** єдина точка `failMaintenance(operation, durableStateUnknown, cause)` — перехід у `ErrorCode.POISONED` лише при помилці після початку коміту `MANIFEST`; очищення retired `.wal` / obsolete `.sst` виконувати після `immutableMemTable = null` як best-effort із записом у `StorageMetrics.backgroundCleanupFailures`.
   * **Баги #20, #21:** резервування бюджету та ротація наприкінці великого `write(batch)`; атомарна перевірка `maxOpenScans` + реєстрація курсора під `stateLock`; для обох видів ітераторів після `db.close()` кидати `StorageException(ErrorCode.CLOSED)`.
   * Підключити вибір `DatabaseOptions.compactionStrategy()` (`SIZE_TIERED` / `LEVELED`) у `DefaultStorageEngine` та `JLsmCli` (щоб `LeveledCompactionPlanner` входив у core LOC), додати перевірку інваріанта `includesBaseGeneration` у `performCompaction`, прибрати заглушені `catch` блоки.

#### 2. Гілка Dev 2 (`fix/dev2-sst-compaction-planners`) — пакети `internal.io`, `sst`, `merge`, `compaction`

1. **SSTable декодери, пошук та стійкість (баги #13, #16, #17, #18, саботажі #23, #31):**
   * **Баг #13:** виправити `SparseIndex.findCandidateBlockIndex` / `DefaultTableHandle.scan`, щоб при пошуку/скані ключа, записи чи `RangeTombstone` якого перетинають межу блоку 4 КБ, не пропускався попередній блок.
   * **Баги #16, #17, саботаж #23:** у `BloomFilter` та `SparseIndex` виконувати перевірку magic, версії та **CRC32 до алокації** масивів/списків (гарантовано `StorageException(ErrorCode.CORRUPTION)` без `OOM` або `UNSUPPORTED_FORMAT`), і перевірити покриття заголовка Bloom-блоку контрольною сумою.
   * **Баг #18, саботаж #31:** у `DefaultSSTableFlusher.build` та `DefaultCompactor.buildSplit` гарантувати видалення створеного `.sst` при збої `syncDirectory` або провалі наступної розбитої таблиці, а також скидати лічильники блоків у `buildSplit`.
2. **Контракт володіння `TableHandle` (Cluster E):**
   * У `DefaultTableHandle`: розділити owner-посилання та reader-посилання (`pin()` / `unpin()`): `close()` ідемпотентно знімає лише owner-посилання (повторний `close()` не закриває таблицю, поки є активні `pin`), а `pin()` на закритому handle без живих посилань кидає виняток. Прибрати заглушені `catch` блоки та оновити застарілий коментар у `Compactor.java`.
3. **Планувальники Compaction та Range Tombstones (баги #14, #15, Clusters F, G, саботаж #24):**
   * **Баг #14 (Cluster G):** виправити `LeveledCompactionPlanner.isBaseGenerationIncluded`, щоб враховувались необрані старіші таблиці на самому цільовому рівні; використовувати `TableMeta.level` / рівень таблиці, уникати зайвого перекриття граничних ключів у `buildSplit`.
   * **Баг #15, саботаж #24:** у `SizeTieredCompactionPlanner` запускати планування лише за наявності достатньої кількості таблиць менших за `targetFileSizeBytes` (щоб БД у стані спокою не зациклювалась у холостих ущільненнях), але передавати повний контекст старших таблиць для розрахунку `includesBaseGeneration`; гарантувати впорядкування таблиць за `sequence`, а не `fileId`.
   * **Cluster F (оптимізація затінення):** централізувати відсортовану фільтрацію `RangeTombstone` (усунення квадратичної складності в `DefaultMergedIterator`) і видалити невикористовуваний дублікат `InternalRecord.RangeDelete.covers`.

#### 3. Фінальний спільний етап (`test/oracles-and-final-docs`) — після мерджу гілок Dev 1 та Dev 2

1. Розширити `TreeMapOracle`, `D-01` та генератори `jqwik` операціями `deleteRange`, `write(batch)`, `snapshot()`, рестартами (`open`/`close` з перезаписом у 3 сесіях), граничними ключами/довжинами (до 4063B) і прогонами на обох стратегіях (`SIZE_TIERED`, `LEVELED`).
2. Додати наскрізні регресійні тести для всіх багів #8–#22, непійманих саботажів (#08, #12, #16, #23, #24, #27, #30, #31, #34), побітове пошкодження файлів WAL/SST/MANIFEST, повний fault-sweep кроків flush (`failOnNthIoCall`), конкурентний тест `maxOpenScans`, контракт `TableHandle`, прибрати `@SuppressWarnings("all")` у `DataBlockEncoderTest` та перейменувати `grader*`-методи.
3. Провести фінальний прогін **JaCoCo (≥ 90%)**, **PITest (`STRONGER`, ≥ 80%)** без штучних виключень та перевірку **core LOC (≥ 6 000)** разом із фінальною синхронізацією документації. **Фактично підтверджено:** 449 тестів (`0` помилок, `0` пропущено), JaCoCo не-CLI ядро **95.33% line** (`4 448 / 4 666`) / **91.88% branch** (`2 026 / 2 205`), PITest `STRONGER` **92.55%** (**93%** за підсумком PITest, `3 266 / 3 529` мутантів, test strength **95%**), core LOC **7 383** (сувора класифікація пакетів `mem`/`wal`/`manifest`/`sst`/`merge`/`compaction`/`engine` у 49 файлах; **8 403** у 78 не-CLI файлах).

## 8. Definition of Done (Критерії готовності)

Проєкт вважається завершеним і готовим до здачі, якщо:

1. Бібліотека збирається командою `./mvnw clean package` без жодних сторонніх залежностей у runtime (чиста Java 21).  
2. Усі модульні, property-based (jqwik), диференційні та fault-injection тести проходять успішно (**449 / 449** тестів, зелений білд).  
3. Покриття рядків коду ядра тестами (JaCoCo) становить **≥ 90%** (фактично **95.33%** line, **91.88%** branch для не-CLI ядра).  
4. Мутаційний бал ядра (Pitest Mutation Score, `STRONGER`) становить **≥ 80%** (фактично **92.55%** / **93%** за підсумком PITest, `3 266 / 3 529`, test strength **95%**).  
5. Проведено успішну демонстрацію відновлення бази після аварійного відключення процесу (`kill -9`) посеред серії записів.
6. Обсяг core-коду становить **≥ 6 000 LOC** (фактично **7 383** чистих рядків коду в 49 core-файлах за суворою класифікацією / **8 403** у 78 не-CLI файлах).

# J-LSM: Вбудоване Key-Value сховище — Дизайн-документ

| **Параметр**        | **Значення**                                                |
|---------------------|-------------------------------------------------------------|
| **Проєкт**          | J-LSM (Java Log-Structured Merge Key-Value Engine)          |
| **Тип документа**   | Дизайн-документ архітектури та стратегії тестування         |
| **Стек**            | Java 21 (java.base, без зовнішніх фреймворків)              |
| **Формат поставки** | Автономна бібліотека (JAR), без UI та мережевого рівня      |
| **Команда**         | 2 розробники (Розподіл: RAM & Recovery / Disk & Compaction) |
| **Перевіряє**       | Грибенко Дмитро В'ячеславович                               |

## 1. Резюме

**J-LSM** — це готова бібліотека для Java, яка допомагає зберігати дані у форматі «ключ-значення» (Key-Value). Вона працює за принципом LSM-дерева: нові дані спочатку швидко записуються в пам'ять та журнал, а потім упорядковано зберігаються на диску. Це забезпечує надійність і цілісність даних навіть у разі раптового вимкнення чи збою системи.

Головна мета проєкту — дослідити та практично реалізувати базові механізми LSM-дерев: послідовний запис у журнал (WAL), збереження відсортованих даних на диск у вигляді окремих файлів (SSTable) з індексом для швидкого пошуку, а також фонове об'єднання цих файлів для видалення застарілих записів.

Критерії успішності:

- Успішне відновлення даних після раптових аварій або програмних помилок.

- Ефективне читання з диска невеликими порціями (по 4 КБ) без завантаження всього файла в оперативну пам'ять.

- Повна відповідність за логікою роботи еталонній моделі в пам'яті (TreeMap).

- Високий рівень якості та перевірки коду тестами (покриття ≥ 90%, мутаційний бал ≥ 80%).

## 2. Контекст і межі

Бібліотека розробляється як вбудований рушій зберігання даних. Вона працює всередині тієї ж програми Java, що й основний застосунок, і напряму взаємодіє з файловою системою за допомогою стандартних засобів Java I/O.

### Межі системи:

- **Формат даних:** Ключі та значення приймаються як звичайні масиви байтів (byte[]). Сховище автоматично сортує всі ключі за їх байтовим порядком.

- **Синхронізація:** Можна налаштувати, чи потрібно відразу примусово зберігати кожен запис на диск для надійності, чи використовувати швидший буферизований запис.

- **Робота з файлами:** Всі файли сховища (.wal та .sst) зберігаються в окремій папці. Додаткові сторонні сервіси чи фонові процеси не потрібні.

## 3. Цілі та не-цілі

### Цілі (Goals)

- **G1:** Реалізація повного циклу роботи з даними: Оперативна пам'ять → Журнал запису → Файли на диску → Фонове об'єднання файлів.

- **G2:** Надійне відновлення даних у разі раптового вимкнення програми чи пошкодження файлів за допомогою контрольних сум (CRC32).

- **G3:** Економне використання пам'яті: файли читаються блоками фіксованого розміру, без завантаження великих обсягів у пам'ять.

- **G4:** Послідовне читання діапазонів: можливість отримувати всі дані у визначеному проміжку ключів із правильним сортуванням.

- **G5:** Глибоке тестування: перевірка правильності роботи автоматичними тестами, симуляцією збоїв та перевіркою стійкості коду.

### Не-цілі (Non-Goals)

- **Графічний інтерфейс та мережа:** Відсутні візуальні інтерфейси або мережеві протоколи. Взаємодія відбувається виключно через кодовий Java API.

- **Кеш блоків:** Кешування сторінок SSTable у пам'яті залишається поза скоупом, оскільки системний Page Cache ОС ефективно забезпечує дискове кешування без накладних витрат у Heap.

- **Складні транзакції:** Розподілені або багатокрокові ізольовані транзакції (з рівнями ізоляції Serializable) залишаються поза скоупом. Проте в межах Scope Extensions додаються:
  1. **Atomic Write Batch** — атомарне пакетне застосування групи операцій `put`, `delete` та `deleteRange` за принципом all-or-nothing (Dev 1).
  2. **Consistent Read Snapshots** — консистентні знімки для point-in-time читання з MVCC ізоляцією (Dev 1).
  3. **Range Deletes (Range Tombstones)** — високоефективне видалення діапазонів ключів `[fromKey, toKey)` через інтервальні томбстоуни без поточкового перебору (Cross-cutting / Dev 1 & Dev 2).

- **Фільтри Блума та багаторівневий Compaction:** Початково оптимізації читання та складні стратегії злиття були поза скоупом. У межах Scope Extension для Dev 2 додаються:
  1. **Bloom Filters per SSTable** (бітові фільтри для відсікання зайвих дискових звернень).
  2. **Leveled / Size-Tiered Compaction із розбиттям SSTable (SSTable Splitting)**: вихідний потік компакшену більше не зливається в один нескінченний файл, а нарізається на файли цільового розміру (target file size) із евристикою вибору рівнів злиття.

- **Стиснення даних:** Дані зберігаються без стиснення для спрощення тестування та перевірки точних розмірів файлів.

## 4. Розподіл зон відповідальності в команді

Проєкт розробляється командою з двох інженерів з чітким розподілом завдань на роботу з оперативною пам'яттю та з диском.

![Архітектура J-LSM: модулі RAM & Recovery, Disk I/O & Compaction та файлове сховище](assets/j-lsm-architecture.png)

| **Модуль**                | **Відповідальний** | **Зона відповідальності**                                                                                            | **Ключові артефакти**                                                |
|---------------------------|--------------------|----------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------|
| **RAM & Crash Recovery**  | **Розробник 1**    | Управління даними в пам'яті, запис у журнал дій, обробка помилок та відновлення стану після збоїв                    | MemTable, WalWriter, WalReader, RecoveryManager                      |
| **Disk I/O & Compaction** | **Розробник 2**    | Формат файлів на диску, читання та запис блоками, створення індексів для швидкого пошуку та фонове об'єднання файлів | SSTableFlusher, DiskStorageReader, TableHandle, SparseIndex, BloomFilter, Compactor, MergedIterator |

## 5. Архітектура та інтерфейси

### 5.1 Публічний інтерфейс (Public API)

Зовнішній інтерфейс максимально простий і ховає всю внутрішню складність роботи з файлами та синхронізацією:

```java
public interface KVDatabase extends AutoCloseable {
    static KVDatabase open(Path directory, DatabaseOptions options) throws StorageException {
        return io.jlsm.engine.DatabaseFactory.open(directory, options);
    }

    void put(byte[] key, byte[] value) throws StorageException;
    byte[] get(byte[] key) throws StorageException;
    void delete(byte[] key) throws StorageException;

    /**
     * Атомарне застосування пакета операцій (all-or-nothing).
     */
    void write(WriteBatch batch) throws StorageException;

    /**
     * Видалення всіх ключів у напіввідкритому діапазоні {@code [fromKey, toKey)}.
     */
    void deleteRange(byte[] fromKey, byte[] toKey) throws StorageException;
    
    // Ітератор діапазону [fromKey, toKey) з детермінованим порядком
    ClosableIterator<Entry> scan(byte[] fromKey, byte[] toKey) throws StorageException;

    // Консистентний точковий знімок сховища (MVCC snapshot)
    Snapshot snapshot() throws StorageException;

    // Онлайн hot-backup сховища в окремий каталог
    default void backup(Path backupDirectory) throws StorageException {
        throw new UnsupportedOperationException("Backup not supported");
    }

    // Поточні метрики стану та продуктивності сховища
    default StorageMetrics metrics() throws StorageException {
        return null;
    }
    
    // Примусовий запис даних на фізичний носій
    void sync() throws StorageException;
    
    @Override
    void close() throws StorageException;
}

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

public final class Entry {
    public Entry(byte[] key, byte[] value, boolean isTombstone) { ... } // defensive clone()
    public byte[] key() { ... }
    public byte[] value() { ... }
    public boolean isTombstone() { ... }
}
```

Також у публічному API (`io.jlsm.api`) зафіксовано:

- `public enum CompactionStrategy { SIZE_TIERED, LEVELED }` — стратегія планування компакшену в `DatabaseOptions` (за замовчуванням `SIZE_TIERED`, також може передаватися явно у `DatabaseFactory.open`).
- `DatabaseOptions` включає `compactionStrategy` (а також `maxLiveTables` як тригер для компакшену/throttling у `enforceStorageLimits` і `maxSnapshotBytes` як жорсткий ліміт пам'яті, закріпленої відкритими знімками).
- `ErrorCode.POISONED` — окремий код помилки для аварійно зупиненого рушія (відрізняється від `ErrorCode.CORRUPTION`, який позначає пошкодження файлів на диску).
- `StorageMetrics` містить лічильник `backgroundCleanupFailures` для обліку помилок best-effort прибирання (видалення відпрацьованих `.wal` / застарілих `.sst`).

#### Зафіксовані правила публічного API

1. **Заборона порожніх ключів:** усі точки входу (`put`, `get`, `delete`, `deleteRange`, `WriteBatch`, `Snapshot`, а також непорожні межі `scan`) відхиляють `null` та порожній ключ `new byte[0]` через `IllegalArgumentException` (`RecordLimits`). Лише `null` у межах `scan(fromKey, toKey)` позначає необмежений край діапазону.
2. **Єдиний ліміт 4063 байтів:** сумарна довжина `key.length + value.length` (для `put` / `WriteBatch`) і `fromKey.length + toKey.length` (для `deleteRange`) не перевищує `4063` байтів (`RecordLimits.MAX_KEY_VALUE_TOTAL_BYTES`) і перевіряється **до** виділення `sequence` або зміни стану.
3. **Життєвий цикл ресурсів і закритих ітераторів:** `Snapshot` і `ClosableIterator` (від `db.scan` і `snapshot.scan`) закріплюють ресурси та повинні закриватися викликачем; перевищення `maxOpenScans` або `maxSnapshotBytes` кидає `StorageException(ErrorCode.LIMIT_EXCEEDED)`. Після `db.close()` обидва види відкритих ітераторів кидають `StorageException(ErrorCode.CLOSED)` у `hasNext()` / `next()`, тоді як власний виклик `iterator.close()` завершує ітерацію без винятку (`hasNext() == false`).
4. **Контракт `WriteBatch` і розрізнення винятків після `close()`:** екземпляр `WriteBatch` не є потокобезпечним, не очищується автоматично після `KVDatabase.write(batch)` (повторний виклик застосовує ті самі операції повторно до виклику `clear()`). Виклик методів на локально закритих об'єктах `WriteBatch` або `Snapshot` кидає `IllegalStateException`, тоді як звернення до закритої `KVDatabase` або до відкритих ітераторів після `KVDatabase.close()` кидає `StorageException(ErrorCode.CLOSED)`.
5. **Конфігурація `DatabaseOptions` та регресійна відтворюваність тестів:** замість окремого mutable `Builder` використовується незмінний `record` з `with...`-методами та негайною валідацією інваріантів на кожному кроці (зокрема `maxLiveTables >= compactionTrigger`). Властивості `jqwik` зберігають фіксовані `seed` для детермінованої регресії в CI поряд із unseeded/multi-seed прогонами (`BloomFilterPropertyTest`, `DifferentialOracleTest`).
6. **Політика аварійної зупинки (`POISONED`):** рушій переходить у стан `POISONED` лише тоді, коли помилка фонової або сервісної операції (flush / compaction) виникла після початку коміту в `MANIFEST` (коли стійкий стан на диску може бути невідомим). Помилки до коміту відкочують тимчасові артефакти й повертають виняток без зупинки БД.


### 5.2 Внутрішні контракти між шарами

Для паралельної розробки та зручного поєднання модулів створено основні внутрішні контракти:

#### Контракт скидання на диск (Flush Contract):

Коли оперативна пам'ять заповнюється (наприклад, досягає 4 МБ), накопичені дані передаються модулю збереження на диск:

```java
public interface SSTableFlusher {
    // Приймає відсортовані записи, формує новий durable .sst файл і повертає його метадані
    TableMeta build(long fileId, RecordCursor sortedEntries) throws StorageException;

    // Очищення .sst файлу при відкаті часткових результатів (напр. при split compaction)
    default void deleteTableIfExists(long fileId) throws IOException {}
}
```

#### Контракт читання з диска (Disk Search Contract):

Модулі пам'яті та диска об'єднуються через спільні методи для пошуку окремих ключів або сканування діапазонів (включно з MVCC-обмеженням {@code maxSequence}):

```java
public interface DiskStorageReader {
    // Точкове читання по відкритих таблицях: повертає найновіший запис <= maxSequence
    Optional<InternalRecord> search(List<TableHandle> tables, ByteKey key) throws StorageException;
    Optional<InternalRecord> search(List<TableHandle> tables, ByteKey key, long maxSequence)
            throws StorageException;

    // Повертає сортований ітератор по всіх активних SSTables із урахуванням RangeTombstone
    RecordCursor scanDisk(List<TableHandle> tables, ByteKey fromKey, ByteKey toKey) throws StorageException;
    RecordCursor scanDisk(List<TableHandle> tables, ByteKey fromKey, ByteKey toKey, long maxSequence)
            throws StorageException;
}
```

Спільні інваріанти між шарами також закріплюються на рівні типів: `MemTable` (абстрактні `get/scan(..., maxSequence)`, `rangeTombstones()`, `insert(..., maxOpenSnapshotSequence)`, `pruneHistory(...)`, `recomputeByteSize()`, `deleteRange(...)`), `TableHandle` (абстрактні `rangeTombstones()`, `indexBytes()`, єдиний capability-default `mightContain`), `CompactionPlan` (похідний метод `retainTombstones() == !includesBaseGeneration`), `TableMeta(..., int level)` та спільний валідатор `io.jlsm.internal.model.RecordLimits`.

### 5.4 Життєвий цикл та реалізація операцій

#### 5.4.1 Операція запису (put(key, value))

1.  **Послідовний запис у WAL:** Після 32-байтового заголовка файлу (`JWAL`) формується бінарний фрейм: `[CRC32 (4 байти)][Sequence (8 байтів)][Тип: 0x01 (1 байт)][KeyLen (4 байти)][ValLen (4 байти)][Key][Value]`. Запис виконується в кінець поточного `.wal` файлу через `ChannelIO.write()`. Відповідно до конфігурації викликається `force(false)` для негайного скидання на фізичний диск або операція буферизується ОС.

2.  **Вставка в MemTable:** Дані вставляються в активну MemTable (структура ConcurrentSkipListMap або TreeMap з ReadWriteLock) виключно після успішного підтвердження запису у WAL, що гарантує відсутність фантомних записів у RAM при аварії I/O. Ключі впорядковуються за беззнаковим байтовим порядком (Arrays.compareUnsigned).

3.  **Контроль порогу та Flush Trigger:** Оновлюється лічильник зайнятої пам'яті в MemTable. Якщо розмір досягає `memTableMaxBytes` (за замовчуванням 4 МБ):

    - Поточна Active MemTable заморожується в Immutable MemTable, поточний `.wal` закривається як `sealed`, створюються нова порожня Active MemTable та новий `.wal` файл із фіксацією в `MANIFEST`.

    - **Синхронний Flush:** під координацією рушія (`flushImmutableMemTable()`) Immutable MemTable синхронно скидається на диск через `SSTableFlusher.build()` у незмінний `.sst`, після чого оновлюється `MANIFEST` і старий `.wal` видаляється.

    - За досягнення порогу таблиць (`SizeTieredCompactionPlanner` або `LeveledCompactionPlanner` згідно з `DatabaseOptions.compactionStrategy()` чи явним параметром у `DatabaseFactory.open`) у фоновому однопотоковому пулі планується та виконується **фонове ущільнення (Compaction)** через `DefaultCompactor`.

#### 5.4.2 Пакетний запис (write(WriteBatch) — Scope Extension Dev 1)

1. **Валідація та резервування:** Перевіряється `batch != null`, `batch.operationCount() > 0` та валідність меж через `RecordLimits`. Вираховується точний розмір пам'яті та резервується бюджет у `MemoryBudgetManager` під весь батч (із ініціюванням ротації/flush при досягненні порогу бюджету).
2. **Атомарне блокування:** Захоплюється блокування стану `stateLock.lock()`.
3. **Виділення номерів Sequence:** Виділяється безперервний відрізок `[startSeq, startSeq + count - 1]`.
4. **Запис у WAL:** У `activeWalWriter` записується єдиний фрейм `BATCH (0x03)` з власним CRC32 над усім пакетом операцій.
5. **Вставка в MemTable:** Усі записи послідовно вставляються в `activeMemTable`.
6. **All-or-Nothing при крашах:** У разі обриву живлення чи `kill -9` посередині запису батчу в WAL пошкоджений хвіст логу відкидається цілком (`truncate`), і жоден запис батчу не потрапляє до бази під час відновлення.

#### 5.4.3 Операція видалення (delete(key))

1.  У WAL записується фрейм типу 0x02 (DELETE) з ValLen = 0.

2.  У MemTable додається маркер видалення (Tombstone): Entry(key, null, isTombstone = true).

3.  Фізичне видалення даних з диска не відбувається миттєво; Tombstone маскує старіші версії даних до моменту виконання Compaction.

#### 5.4.4 Видалення діапазонів (deleteRange(fromKey, toKey) — Scope Extension)

Операція видаляє всі ключі в напіввідкритому інтервалі `[fromKey, toKey)` без необхідності попереднього пошуку або ітерації по окремих ключах:
1. **Запис у WAL:** У журнал записується бінарний кадр типу `0x04` (RANGE_DELETE) із власним CRC32, де серіалізуються `[FromKeyLen (4B)][ToKeyLen (4B)][FromKey][ToKey]`.
2. **Збереження в MemTable:** У внутрішній інтервальний індекс додається незмінний об'єкт `RangeTombstone(fromKey, toKey, sequence)`.
3. **Затінення при читанні (Shadowing):** При виклику `get(key)` та `scan(from, to)` система перевіряє, чи не перекривається ключ активним діапазонним томбстоуном з більшим або рівним `sequence`. Якщо так — ключ вважається видаленим.
4. **Скидання на диск та злиття:** Діапазонні томбстоуни кодуються в блоках даних SSTable з прапорцем `FLAG_RANGE_DELETE = 0x02`. Під час Compaction `DefaultMergedIterator` динамічно реєструє зустрічні `RangeTombstone` і затінює старіші точкові записи та томбстоуни.

#### 5.4.5 Точкове читання (get(key))

Пошук використовує єдине правило розв'язання версій `resolve(key, maxSequence)` (спільне для `DefaultStorageEngine.get` та `DefaultSnapshot.get`) і виконується без гонок із compaction:

1.  **Fast-Path у пам'яті під `stateLock`:** під утримуваним `stateLock` шукається найкраща версія (точковий запис або `RangeTombstone`) в `activeMemTable` та `immutableMemTable`. Якщо знайдений запис має `sequence > maxTableSequence`, жоден дисковий файл не може бути новішим — результат (значення або `null` для Tombstone / затінення) повертається негайно без `pin()` таблиць.

2.  **Pinning під `stateLock` та пошук на диску (`DiskStorageReader.search`):** якщо швидкий шлях не спрацював, усі живі `TableHandle` закріплюються (`pin()`) **до** звільнення `stateLock` (унеможливлює видалення таблиці фоновим compaction під час читання), після чого пошук виконується через `DiskStorageReader.search(..., best, maxSequence)`:

    - **Перевірка `RangeTombstone` та `maxSequence`:** таблиці пропускаються, якщо їхній `maxSequence` не може перевершити вже знайдену версію, але інтервальні надгробки таблиці перевіряються навіть при промаху фільтра Блума (щоб `RangeDelete` не було пропущено).

    - **Перевірка Bloom Filter (Scope Extension Dev 2):** спочатку перевіряється бітовий фільтр Блума таблиці (`mightContain`). Якщо фільтр повертає `false`, зчитування 4 КБ блоку даних і бінарний пошук за індексом пропускаються.

    - **Sparse Index + Data Block 4 КБ:** бінарний пошук у `SparseIndex` знаходить потрібний блок `[firstKey_i <= key < firstKey_{i+1}]`, зчитується 4 КБ блок і вибирається запис із найвищим `sequence <= maxSequence`.

3.  Якщо запис не знайдено або перекритий точковим/діапазонним Tombstone — у блоці `finally` виконується `unpin()` закріплених таблиць і повертається `null`.

#### 5.4.6 Читання діапазону (scan(fromKey, toKey))

Використовується алгоритм K-way Merge сортованих MVCC-ітераторів без копіювання вмісту MemTable:

1.  Під `stateLock` фіксується `readSequence = highSequence`, закріплюються (`pin()`) активні дискові таблиці `TableHandle` та поточні `RangeTombstone`. Ініціалізуються живі MVCC-курсори `activeMemTable.scan(fromKey, toKey, readSequence)`, `immutableMemTable.scan(fromKey, toKey, readSequence)` (якщо наявна) та курсори по дискових таблицях (`DefaultDiskStorageReader.scanDisk(..., readSequence)` — початковий блок визначається бінарним пошуком через `SparseIndex`).

2.  Усі курсори об'єднуються в пріоритетну чергу (`DefaultMergedIterator` / Min-Heap):

    - Первинний пріоритет: беззнаковий лексикографічний порядок ключів.

    - Вторинний пріоритет: спадний порядок `sequence` (найновіша версія має перевагу).

3.  **Дедуплікація та фільтрація:** для кожного ключа видається лише версія з найбільшим `sequence`; старіші версії того самого ключа пропускаються. Точкові та діапазонні надгробки (`Tombstone` / `RangeTombstone`) приховують перекриті старіші записи та не повертаються назовні. При закритті (`close()`) відпускаються pins (`unpin()`) усіх дискових таблиць.

#### 5.4.7 Фонове ущільнення (Compaction)

Однопотоковий фоновий виконавець (`Compactor`) зливає відібрані планувальником (`DatabaseOptions.compactionStrategy()`: `SIZE_TIERED` за замовчуванням або `LEVELED`, а також явний планувальник у `DatabaseFactory.open`) файли SSTable в один чи кілька цільових файлів (`DefaultCompactor.build` / `buildSplit`) шляхом потокового K-way merge, повідомляючи планувальник через `CompactionPlanner.recordCompaction(...)` і зберігаючи рівень `TableMeta.level`. У `SizeTieredCompactionPlanner` планування запускається лише за наявності достатньої кількості неповних таблиць (`< fullTableThresholdBytes()`), щоб база у стані спокою припиняла холості ущільнення, але в перевірку базового покоління передається повний список живих таблиць. Під час злиття в `DefaultMergedIterator` активні `RangeTombstone` підтримуються у відсортованому вікні (усуває квадратичне зростання вартості при великій кількості інтервальних надгробків), а Tombstones остаточно знищуються (`!plan.retainTombstones()`) лише тоді, коли `plan.includesBaseGeneration() == true`.


### 5.3 Формати зберігання даних

#### Формат журналу попереднього запису (WAL)

Файл `.wal` починається із загального 32-байтового заголовка (`Magic = 0x4A57414C "JWAL" | Version=1 | FileId (8B) | BlockSize=0 (4B) | Reserved=0 (4B) | HeaderSize=32 (4B) | HeaderCRC32 (4B)`). Далі операції записуються послідовно; кожен кадр містить:

| **CRC32**            | **Sequence** | **Тип запису**      | **Довжина ключа / OpCount** | **Довжина значення / PayloadLen** | **Ключ / Payload** | **Значення**   |
|----------------------|--------------|---------------------|-----------------------------|-----------------------------------|--------------------|----------------|
| 4 байти (IEEE 802.3) | 8 байтів     | 1 байт (`0x01..04`) | 4 байти                     | 4 байти                           | Змінна довжина     | Змінна довжина |

*CRC32* обчислюється від поля `Sequence` до кінця кадру.

*Типи записів:* 
- `0x01` — звичайне додавання/оновлення (PUT)
- `0x02` — позначка про точкове видалення (DELETE)
- `0x03` — атомарний пакетний запис (BATCH — Scope Extension Dev 1). Кадр батчу містить: `CRC32 (4B) | StartSeq (8B) | Type=0x03 (1B) | OpCount (4B) | PayloadLen (4B) | Payload [OpType (1B) | KeyLen (4B) | ValLen (4B) | Key | Val] * OpCount`.
- `0x04` — видалення діапазону (RANGE_DELETE — Scope Extension). Кадр містить: `CRC32 (4B) | Seq (8B) | Type=0x04 (1B) | FromKeyLen (4B) | ToKeyLen (4B) | FromKey | ToKey`.

#### Формат файлу таблиці сортованих рядків (SSTable)

Файли на диску розбиті на блоки по 4 КБ. Наприкінці файла зберігається покажчик (індекс), який допомагає швидко знаходити потрібні блоки з даними.

| Секція | Опис структури та вміст |
| --- | --- |
| Common Header (Заголовок) | 32 байти: `Magic 0x4A535354 ("JSST", 4B) \| FormatVersion=1 (4B) \| FileId (8B) \| BlockSize=4096 (4B) \| Flags (4B, байти 20..23: 0x01=RANGE_TOMBSTONES_KNOWN, 0x02=HAS_RANGE_TOMBSTONES, 0 для legacy) \| HeaderSize=32 (4B) \| HeaderCRC32 (4B)`. |
| Data Blocks (Блоки даних) | Послідовні блоки фіксованого розміру 4096 байтів кожен (Data Block 0, Data Block 1, ...). Кожен блок містить:<br>• Заголовок блоку: `recordCount` (4B) \| `usedBytes` (4B)<br>• Записи: `Seq (8B) \| KeyLen (4B) \| ValLen (4B) \| Flags (1B) \| Key \| Value`<br>Прапорці (Flags): `0x00` (PUT), `0x01` (DELETE), `0x02` (RANGE_DELETE — Key містить fromKey, Value містить toKey).<br>• Zero Padding до зміщення 4092 + `blockCRC32` (4B у байтах `4092..4095`). |
| Bloom Filter Block | Блок фільтра Блума (Scope Extension Dev 2): бітовий масив ($m/n \approx 10$, $k=7$) між блоками даних та індексом |
| Sparse Index Block (Рідкісний індекс) | Блок індексу для швидкого пошуку блоків даних:<br>• Кількість записів індексу (4 байти)<br>• Записи: Offset (8B) \| BlockSize (4B) \| FirstKeyLen (4B) \| FirstKeyBytes |
| Footer (Підніжжя) | Фіксована кінцева секція (40 байтів):<br>• Index Offset (8B) \| Index Length (8B) \| Total Records (8B) \| Block Count (4B) \| Format Version (4B) \| Magic Number 0x4A4C534D (4B) \| Footer CRC32 (4B) |


## 6. Стратегія тестування

Тестування гарантує правильність роботи сховища шляхом порівняння з еталонною моделлю, перевірки крайових випадків та симуляції аварійних ситуацій.


### 6.1 Test Oracle

1.  **Еталонні моделі у пам'яті (`ByteArrayMapOracle` та `TreeMapOracle`):** Незалежні реалізації на базі стандартного `TreeMap` з беззнаковим порівнянням `byte[]` (`ByteArrayMapOracle` не використовує жодних типів з `src/main`), що моделюють `put`, `delete`, `deleteRange`, `WriteBatch`, `Snapshot` і багатосесійні рестарти. Будь-які операції в J-LSM повинні давати 100% ідентичний результат.

2.  **Перевірка структури файлів (SSTableDumpOracle):** Інструмент для зчитування дискових файлів, який перевіряє правильність збереження блоків та індексів.

### 6.2 Каталог перевірок

#### L1 — Модульні тести (Unit Tests)

- **U-01:** Перевірка правильного порівняння байтових ключів різної довжини.

- **U-02:** Перевірка запису та зчитування журнальних даних із розрахунком контрольних сум.

- **U-03:** Точний запис та читання окремого блока даних розміром 4 КБ.

- **U-04:** Створення та обробка позначок про видалення ключів.

- **U-05:** Зчитування підсумкових даних файла та реакція на пошкоджений формат.

#### L2 — Властивості та інваріанти (Property-Based Tests, інструмент: jqwik)

- **P-01 (Збереження та відновлення):** Будь-які згенеровані дані після кодування та декодування повинні повністю збігатися з початковими.

- **P-02 (Впорядкованість індексу):** Ключі в індексі повинні йти суворо в порядку зростання.

- **P-03 (Швидкий пошук за індексом):** Будь-який існуючий ключ повинен точно знаходитися в тому блоці, який вказано в індексі.

- **P-04 (Безпечність фонового об'єднання):** Об'єднання декількох файлів у один не повинно змінювати чи втрачати жодних актуальних даних.

- **P-05 (Пріоритет видалення):** Якщо ключ було видалено, будь-який запит повинен повертати порожній результат, навіть якщо раніше існувало значення.

- **P-06 (All-or-Nothing Invariant — Scope Extension Dev 1):** Для будь-якого згенерованого випадкового `WriteBatch` стан сховища підтверджує, що видимі або 100% записів пакета, або жоден.

- **P-07 (Bloom Filter No False Negatives — Scope Extension Dev 2):** Для будь-якого набору збережених у SSTable ключів фільтр Блума завжди повертає `true` (відсутність хибнонегативних спрацювань).

- **P-08 (Consistent Snapshot Read Isolation — Scope Extension Dev 1):** Для будь-якого відкритого `Snapshot` з фіксованим `sequenceNumber` усі операції `get` та `scan` спостерігають виключно мутації з послідовністю $\le snapshotSeq$. Наступні паралельні записи, оновлення, видалення чи злиття файлів не впливають на стан читання знімка.

#### L3 — Диференційні тести (Differential Testing)

- **D-01 (Порівняння основних і розширених операцій):** Виконання 100 000 випадкових операцій (`put`, `delete`, `deleteRange`, `WriteBatch`, `Snapshot`, `get`, `scan`, періодичні flush/compaction та рестарти) паралельно на J-LSM (`SIZE_TIERED` і `LEVELED`) та `ByteArrayMapOracle` із постійною перевіркою інваріантів.

- **D-02 (Порівняння читання діапазонів):** Перевірка ідентичності `scan(fromKey, toKey)` з `delete`, `deleteRange` та діапазонним затіненням відносно `ByteArrayMapOracle`.

- **D-03 (Багатосідовий фаззінг на межах блоків і рівнів):** Випадкові послідовності по кількох сідах із великими значеннями (до 2100 B), ключами зі старшим бітом, довгими ключами (1500 B), `deleteRange`, `WriteBatch`, `Snapshot` та частими рестартами для обох стратегій ущільнення.

#### L4 — Стійкість та відновлення (Resilience & Crash Simulation)

- **R-01 (Тест раптового вимкнення):** Штучне аварійне завершення програми під час запису. Після повторного запуску всі підтверджені дані повинні успішно відновитися.

- **R-02 (Обрізаний журнал запису):** Симуляція неповного запису останнього кадру в журнал. Система повинна відновити цілісну частину і продовжити роботу без падінь.

- **R-03 (Torn Batch Crash Recovery — Scope Extension Dev 1):** Симуляція падіння посередині запису кадру `WriteBatch` у WAL. Після рестарту перевіряється, що жоден запис частково записаного батчу не відновлено.

- **R-04 (Пошкодження даних у файлі):** Навмисна зміна байтів у журналі чи SSTable. Система повинна помітити помилку завдяки контрольній сумі CRC32, зупинити зчитування пошкоджених даних (`CorruptedLogException` / `StorageException(ErrorCode.CORRUPTION)`) і повідомити про це.

#### L5 — Мутаційне тестування та якість коду

- **G-01 (Покриття коду тестами):** Перевірка того, що тести виконують щонайменше 90% рядків коду ядра (`JaCoCo`).

- **G-02 (Мутаційне тестування):** Повний прогін `PITest` із мутаторами `STRONGER` по всіх 9 core-пакетах (включаючи property, диференційні та стрес-тести; виключено лише CLI та дочірні JVM-тести `MemoryConstraintTest*`, `CrashRecoveryKillTest*`, `WriteBatchCrashRecoveryTest*`) із порогом **≥ 80%**.

### 6.3 Архітектура Fault Injection та матриця збоїв

#### 6.3.1 Архітектурні рішення для симуляції аварій

- **Декоратор файлових операцій (`FaultInjectingStorage` + `FaultInjectingChannelIO`):** Обгортка над `StorageIO` і `ChannelIO`, що реалізує інтерфейс `FaultInjector` та дозволяє детерміновано симулювати апаратні відмови, часткові короткі передачі даних й обриви живлення: `failAfterBytesWritten(bytes)`, `failOnFsync(shouldFail)`, `corruptNextWrite(corruptCRC)`, `setDiskFull(diskFull)`, `failOnCreateNew`, `failOnAtomicMove`, `failOnDeleteIfExists`, `failOnSyncDirectory`, `failOnNthIoCall`, `setMaxReadBytesPerCall`, `setMaxWriteBytesPerCall`.

- **Атомарний запис SSTable (Shadow Writing) та політика очищення при старті:** Нові дискові файли створюються у тимчасових файлах (`.sst.tmp`). Перейменування у фінальний `.sst` виконується атомарно (`Files.move` із `ATOMIC_MOVE` та fallback при `AtomicMoveNotSupportedException`) лише після запису Footer та виклику `force(true)`, із подальшим `syncDirectory()`. Для закриття вікна аварії між створенням файлу та комітом `MANIFEST` обрано стратегію «garbage at startup»: спочатку `MANIFEST` відкривається у read-write режимі для відновлення валідного стану, після чого неперелічені сироти `.sst.tmp` / `.sst` / незарезервовані `.wal` видаляються (лише за наявності збереженого `MANIFEST`).

- **Ідемпотентність та відновлення WAL / MANIFEST (Log Truncation):** Валідація кожного кадру за CRC32. При виявленні обірваного чи пошкодженого хвоста файлу відновлення зупиняється на останньому коректному кадрі та обрізає пошкоджений хвіст (`channel.truncate()`), а спільні цикли `ChannelIOUtils.readFully` / `writeFully` гарантують завершення коротких неаварійних I/O.

#### 6.3.2 Матриця тестів стійкості (Fault Injection Matrix)

- **FI-01 (Torn Write у WAL):** Обрив запису посеред кадру WAL (`WalWriter.append`, включно з частковим записом заголовка чи `WriteBatch`). Очікувана поведінка: відновлення всіх попередніх цілісних записів, автоматичне обрізання битого хвоста файлу, продовження нормальної роботи. Захист: валідація CRC32 та `truncate`.

- **FI-02 (Bit Rot у WAL):** Інверсія байта в записаному фреймі всередині WAL. Очікувана поведінка: розпізнавання пошкодження через розбіжність CRC32, зупинка зчитування з викиданням `CorruptedLogException`. Захист: контрольна сума CRC32 IEEE 802.3 у кожному кадрі.

- **FI-03 (Crash під час Flush):** Аварійне переривання під час запису SSTable до запису Footer (`.sst.tmp`). Очікувана поведінка: ігнорування та видалення файлу `.sst.tmp`, відсутність сироти `.sst`, повне відновлення стану зі збереженого WAL (який видаляється лише після коміту `MANIFEST`). Захист: shadow writing та затримка видалення журналу.

- **FI-04 (Torn Write / Crash у MANIFEST та між створенням SSTable і видаленням WAL):** Збій під час дозапису в `MANIFEST` або падіння одразу після перейменування SSTable до видалення старого `.wal`. Очікувана поведінка: неповний кадр маніфесту обрізається до останнього валідного знімка; при наявності і SSTable, і WAL система дедуплікує записи за sequence number без втрати або дублювання стану. Захист: CRC32-кадри маніфесту та ідемпотентне злиття.

- **FI-05 (Помилка fsync контролера диска):** Відмова `ChannelIO.force()` у `DurabilityMode.SYNC` при `put()`. Очікувана поведінка: метод `put()` повертає `StorageException(ErrorCode.IO)` і відкочує недозаписаний кадр WAL; MemTable залишається незмінною (немає розбіжності RAM та диска). Захист: порядок WAL → MemTable та rollback офсету.

- **FI-06 (Disk Full під час запису або Crash під час Compaction):** Симуляція нестачі місця на диску при `put()` або аварійного збою під час `Compactor.build()` / `buildSplit()`. Очікувана поведінка: `put()` кидає `StorageException` без зміни MemTable; при провалі ущільнення тимчасові й частково створені таблиці видаляються, а вхідні SSTables та pre-failure стан залишаються незмінними. Захист: незмінність (immutability) активних SSTable файлів та rollback створених артефактів.

- **FI-07 (Пошкодження структур SSTable, MANIFEST та часткові неаварійні I/O):** Пошкодження Header/Footer (Magic `0x4A4C534D`), Bloom-блоку, Sparse Index, `MANIFEST` або CRC32 блоку даних перевіряється **до** виділення буферів і викликає `StorageException(ErrorCode.CORRUPTION)` без глушення помилок чи кешування неповних даних (`lastKey`, `rangeTombstones`), а короткі неаварійні `read`/`write` (`n < remaining`) прозоро дочитуються/дописуються через `ChannelIOUtils`.

## 7. Наскрізні інженерні аспекти

### 7.1 Управління ресурсами пам'яті та гарантії RAM

#### 7.1.1 Формальні гарантії використання RAM (Upper Bound)

Загальне споживання пам'яті бібліотекою обмежене формулою:

`RAM_total <= RAM_ActiveMemTable + RAM_ImmutableMemTable + RAM_SparseIndex + RAM_IO_Buffers + RAM_MergeHeap`

- **Active MemTable:** до 4 МБ (налаштовуваний ліміт `memTableMaxBytes`). Єдиний лічильник `byteSize()` враховує живу мапу, історію версій для знімків (`historyMap`) та `rangeTombstones`; перезаписані версії, не потрібні жодному відкритому `Snapshot`, відсікаються, а ротація також враховує обсяг активного WAL.

- **Immutable MemTable та Snapshots:** до 4 МБ (максимум одна активна Immutable-таблиця), а загальний обсяг закріпленої відкритими знімками пам'яті обмежується жорстким лімітом `maxSnapshotBytes` (`ErrorCode.LIMIT_EXCEEDED`). При заповненні Active MemTable виконується ротація і синхронний Flush (`flushImmutableMemTable()`), а `MemoryBudgetManager` застосовує механізм зворотного тиску (Backpressure) на бюджеті пам'яті для паралельних записів.

- **Sparse Index:** близько 10-15 МБ на 1 ГБ дискових даних. Зберігається лише 1 покажчик (Offset, BlockSize, FirstKey) на кожні 4 КБ даних.

- **I/O Buffers:** не більше (кількість активних потоків \* 4 КБ). Повне читання SSTables у пам'ять заборонено; читання виконується суворо через циклічні буфери по 4 КБ.

- **Merge Heap (Scan та Compaction):** обмежується розміром K * 4 КБ, де K — кількість файлів, що зливаються одночасно.

#### 7.1.2 Методика верифікації та перевірки обмежень пам'яті

1.  **JVM Heap Constraint Test (`MemoryConstraintTest`, `-Xmx32m`):** Виділений тест запускається у форкнутому процесі JVM із жорстким обмеженням купи `-Xmx32m`. У сховище записується потік даних обсягом 500 МБ, після чого БД повторно відкривається і верифікується без `OutOfMemoryError`.

2.  **Верифікація зворотного тиску та бюджету RAM (`MemoryBudgetManagerTest`):** Багатопотоковий модульний тест перевіряє, що при перевищенні високого порогу бюджету пам'яті (`high watermark`) нові виклики `acquire()` коректно блокуються до звільнення пам'яті (`release()`), а також коректно обробляються переривання та закриття бюджету.

3.  **Навантажувальна перевірка під конкурентністю (`EngineConcurrencyStressTest`):** Паралельні потоки виконують конкурентні `put`/`get`/`delete`/`scan`, ротації MemTable і фоновий compaction без `OutOfMemoryError`, втрати записів чи взаємного блокування.

### 7.2 Детермінізм та безпека I/O

- Порівняння ключів завжди виконується за єдиними правилами незалежно від налаштувань операційної системи.

- Файли названі з використанням простих порядкових номерів (наприклад, 000001.wal, 000002.sst), що забезпечує зрозумілий порядок їх зчитування при старті.

## 8. План реалізації та контрольні точки

| Етап | Результат та критерії приймання |
| --- | --- |
| M0 | Узгоджено формати файлів та внутрішні контракти. Налаштовано проєкт і системи автоматичного тестування. |
| M1 | Розробник 1: Реалізовано зберігання даних у пам'яті та базовий запис у журнал.<br>Розробник 2: Реалізовано запис даних на диск окремими блоками. |
| M2 | Розробник 1: Реалізовано читання журналу та відновлення після збоїв.<br>Розробник 2: Реалізовано покажчик (індекс) для швидкого пошуку блоків на диску. |
| M3 | Інтеграція: автоматичне збереження накопичених у пам'яті даних на диск. Успішне проходження базових тестів. |
| M4 | Реалізація фонового об'єднання дискових файлів та очищення від видалених записів. |
| M5 | Реалізація послідовного читання діапазонів даних (scan). |
| M6 | Перевірка стійкості коду мутаційними тестами, усунення багів проміжного аудиту (1–7) та закриття прогалин життєвого циклу WAL. |
| M7 | Інтерактивна демонстраційна утиліта JLsmCli: REPL, покроковий сценарій захисту, інспектор файлів та бенчмарк. |
| M8 | **Scope Extension (Фінальний добір LOC):**<br>• Розробник 1: `Atomic Write Batches` (інтерфейс, кадр WAL 0x03, All-or-Nothing recovery, тест R-03) та `Consistent Read Snapshots` (інтерфейс `Snapshot`, версіонування `DefaultMemTable`, ref-count pinning, тест P-08).<br>• Розробник 2: `Bloom Filters per SSTable` (бітові фільтри, хешування, інтеграція в точковий пошук, тест P-07) та `SSTable Splitting / Leveled Compaction Planner`.<br>• Спільно: `Range Deletes / Range Tombstones` (інтерфейс `deleteRange`, бінарний кадр WAL 0x04, прапорець SSTable 0x02, інтервальне затінення в `DefaultMergedIterator` та `DefaultDiskStorageReader`, наскрізний набір тестів `RangeDeleteTest`). |
| M9 | Фінальний аудит коду (≥ 3 000 core LOC на інженера), повний прогін PIT (≥ 80%) та фінальний захист проєкту. |
| M10 | **Стабілізація за підсумками Early Final Audit:**<br>• **PR 1 (`feat/shared-contracts-cleanup`):** заморозка оновлених контрактів (`CompactionStrategy`, `ErrorCode.POISONED`, `StorageMetrics.backgroundCleanupFailures`, `sealed WriteBatch`, `RecordLimits`, `TableMeta.level`, `CompactionPlan`, прибрані небезпечні `default` методи в `MemTable`/`TableHandle`/`DiskStorageReader`).<br>• **Паралельно Dev 1 (`fix/dev1-manifest-memtable-engine`):** порядок відкриття `MANIFEST` / read-only діагностика (bugs 10, 11, 19), збереження `TableMeta.level` у `MANIFEST`, єдина машина станів WAL (Cluster A, bug 12, sabotage 08), облік/прунінг `historyMap` і WAL-ротація (bug 8, Cluster D), єдине правило читання `resolve` (Cluster B, sabotage 16), `failMaintenance` + `POISONED` (Cluster C, bug 22), ліміти `WriteBatch` і конкурентних `scan` (bugs 9, 20, 21), підключення `CompactionStrategy`.<br>• **Паралельно Dev 2 (`fix/dev2-sst-compaction-planners`):** `SparseIndex` seek для записів на межі блоку (bug 13), CRC/формат-перевірки до алокацій у `BloomFilter` і `SparseIndex` (bugs 16, 17, sabotage 23), rollback при збоях `DefaultSSTableFlusher`/`buildSplit` (bug 18, sabotage 31), одно-власницький `DefaultTableHandle.close()`/`pin()` (Cluster E), виправлення базового покоління й рівнів у `LeveledCompactionPlanner` (bug 14, Cluster G) і зупинки холостого ущільнення в `SizeTieredCompactionPlanner` (bug 15, sabotage 24).<br>• **Фінальний спільний етап (`test/oracles-and-final-docs`):** незалежний оракул `ByteArrayMapOracle` та розширений `TreeMapOracle`, `D-01`/`D-02`/`D-03` і генератори `jqwik` (`deleteRange`, `WriteBatch`, `Snapshot`, рестарти на `SIZE_TIERED` і `LEVELED`), повні регресії багів #8–#22, саботажів (#08, #12, #16, #23, #24, #27, #30, #31, #34), побітових пошкоджень і `PowerLossSimulatingStorageIO`, проходження JaCoCo (≥ 90%) і PITest (`STRONGER`, ≥ 80%). |


## 9. Аналіз ризиків

| **Ризик**                                          | **Вплив** | **Стратегія запобігання / Вирішення**                                                              |
|----------------------------------------------------|-----------|----------------------------------------------------------------------------------------------------|
| **Зависання або уповільнення Pitest**              | Високий   | Виключено лише UI CLI (`io.jlsm.cli.*`) і 3 child-JVM тести (`-Xmx` / `kill -9`); повний прогін `STRONGER` виконується паралельно (8 потоків, Java 21). |
| **Витік файлових дескрипторів під час сканування** | Середній  | Обов'язкове гарантоване закриття відкритих файлів після завершення зчитування.                     |
| **Розбіжності у сортуванні байтів між Java та ОС** | Високий   | Використання власного строго визначеного модуля порівняння ключів.                                 |

## 10. Фокус рецензування

1.  Чи є запропоновані внутрішні контракти достатніми для зручної та незалежної розробки двох модулів?

2.  Чи достатньо спрощеного фонового об'єднання файлів для демонстрації принципів LSM без переускладнення проєкту?

3.  Чи достатньо описаних перевірок відновлення та стійкості для підтвердження надійності сховища?
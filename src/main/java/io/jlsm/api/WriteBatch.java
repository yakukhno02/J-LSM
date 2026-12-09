package io.jlsm.api;

/**
 * An atomic batch of write mutations ({@code put}, {@code delete}, {@code deleteRange}).
 *
 * <p><strong>Contract:</strong>
 * <ul>
 *   <li>Keys and range bounds must be non-null and non-empty ({@code length > 0}); invalid arguments
 *       throw {@link IllegalArgumentException}.</li>
 *   <li>Combined length of {@code key + value} (or {@code fromKey + toKey}) must not exceed 4063 bytes.</li>
 *   <li>Instances are <strong>not thread-safe</strong> and must be populated and passed to
 *       {@link KVDatabase#write(WriteBatch)} by one caller at a time.</li>
 *   <li>{@link KVDatabase#write(WriteBatch)} does not clear the batch; a batch may be reused
 *       across multiple writes (replaying all buffered operations unless {@link #clear()} is called).</li>
 *   <li>Calling any method other than {@link #close()} after closing throws {@link IllegalStateException}.</li>
 * </ul>
 */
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

package io.jlsm.oracle;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Completely independent reference oracle backed solely by {@link TreeMap} with
 * {@link Arrays#compareUnsigned(byte[], byte[])}, sharing no production key/record types.
 */
public final class ByteArrayMapOracle {

    public record OracleEntry(byte[] key, byte[] value) {
        public OracleEntry {
            key = key.clone();
            value = value.clone();
        }
    }

    private final NavigableMap<byte[], byte[]> live = new TreeMap<>(Arrays::compareUnsigned);

    public void put(byte[] key, byte[] value) {
        Objects.requireNonNull(key, "key cannot be null");
        Objects.requireNonNull(value, "value cannot be null");
        live.put(key.clone(), value.clone());
    }

    public void delete(byte[] key) {
        Objects.requireNonNull(key, "key cannot be null");
        live.remove(key);
    }

    public void deleteRange(byte[] fromKey, byte[] toKey) {
        Objects.requireNonNull(fromKey, "fromKey cannot be null");
        Objects.requireNonNull(toKey, "toKey cannot be null");
        if (Arrays.compareUnsigned(fromKey, toKey) >= 0) {
            throw new IllegalArgumentException("fromKey must be strictly smaller than toKey");
        }
        live.subMap(fromKey, true, toKey, false).clear();
    }

    public byte[] get(byte[] key) {
        Objects.requireNonNull(key, "key cannot be null");
        byte[] value = live.get(key);
        return value == null ? null : value.clone();
    }

    public List<OracleEntry> scan(byte[] fromKey, byte[] toKey) {
        if (fromKey != null && toKey != null && Arrays.compareUnsigned(fromKey, toKey) > 0) {
            return List.of();
        }
        NavigableMap<byte[], byte[]> view;
        if (fromKey == null && toKey == null) {
            view = live;
        } else if (fromKey == null) {
            view = live.headMap(toKey, false);
        } else if (toKey == null) {
            view = live.tailMap(fromKey, true);
        } else {
            view = live.subMap(fromKey, true, toKey, false);
        }
        List<OracleEntry> out = new ArrayList<>(view.size());
        for (Map.Entry<byte[], byte[]> e : view.entrySet()) {
            out.add(new OracleEntry(e.getKey(), e.getValue()));
        }
        return out;
    }

    public ByteArrayMapOracle snapshot() {
        ByteArrayMapOracle copy = new ByteArrayMapOracle();
        for (Map.Entry<byte[], byte[]> e : live.entrySet()) {
            copy.live.put(e.getKey().clone(), e.getValue().clone());
        }
        return copy;
    }

    public int size() {
        return live.size();
    }

    public void clear() {
        live.clear();
    }
}

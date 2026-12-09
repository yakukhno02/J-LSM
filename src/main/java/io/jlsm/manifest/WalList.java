package io.jlsm.manifest;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;

/**
 * Immutable validated WAL catalog tracked in a {@link ManifestSnapshot}.
 * Enforces unique WAL IDs and at most one unsealed (active) WAL entry.
 */
public final class WalList implements Iterable<WalMeta> {

    private static final WalList EMPTY = new WalList(List.of());

    private final List<WalMeta> entries;

    private WalList(List<WalMeta> entries) {
        this.entries = entries;
    }

    public static WalList empty() {
        return EMPTY;
    }

    public static WalList of(List<WalMeta> wals) {
        Objects.requireNonNull(wals, "wals cannot be null");
        if (wals.isEmpty()) {
            return EMPTY;
        }
        List<WalMeta> copy = List.copyOf(wals);
        Set<Long> seenIds = new HashSet<>(copy.size() * 2);
        int unsealedCount = 0;
        for (WalMeta wal : copy) {
            Objects.requireNonNull(wal, "wals cannot contain null entries");
            if (!seenIds.add(wal.walId())) {
                throw new IllegalArgumentException("Duplicate walId in WAL catalog: " + wal.walId());
            }
            if (!wal.isSealed()) {
                unsealedCount++;
                if (unsealedCount > 1) {
                    throw new IllegalArgumentException("WAL catalog can contain at most one unsealed WAL");
                }
            }
        }
        return new WalList(copy);
    }

    public List<WalMeta> entries() {
        return entries;
    }

    public boolean isEmpty() {
        return entries.isEmpty();
    }

    public int size() {
        return entries.size();
    }

    public OptionalLong activeId() {
        for (WalMeta wal : entries) {
            if (!wal.isSealed()) {
                return OptionalLong.of(wal.walId());
            }
        }
        return OptionalLong.empty();
    }

    public long requireActiveId() {
        return activeId().orElseThrow(() ->
                new IllegalStateException("No unsealed active WAL present in catalog"));
    }

    public WalList sealAndAdd(long newActiveWalId) {
        List<WalMeta> next = new ArrayList<>(entries.size() + 1);
        for (WalMeta wal : entries) {
            if (wal.walId() == newActiveWalId) {
                throw new IllegalArgumentException("New active walId already exists in catalog: " + newActiveWalId);
            }
            next.add(wal.isSealed() ? wal : new WalMeta(wal.walId(), true));
        }
        next.add(new WalMeta(newActiveWalId, false));
        return new WalList(List.copyOf(next));
    }

    public WalList withoutIds(Set<Long> retiredWalIds) {
        Objects.requireNonNull(retiredWalIds, "retiredWalIds cannot be null");
        if (retiredWalIds.isEmpty() || entries.isEmpty()) {
            return this;
        }
        List<WalMeta> remaining = new ArrayList<>(entries.size());
        for (WalMeta wal : entries) {
            if (!retiredWalIds.contains(wal.walId())) {
                remaining.add(wal);
            }
        }
        return remaining.isEmpty() ? EMPTY : new WalList(List.copyOf(remaining));
    }

    @Override
    public Iterator<WalMeta> iterator() {
        return entries.iterator();
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof WalList other && entries.equals(other.entries);
    }

    @Override
    public int hashCode() {
        return entries.hashCode();
    }

    @Override
    public String toString() {
        return entries.toString();
    }
}

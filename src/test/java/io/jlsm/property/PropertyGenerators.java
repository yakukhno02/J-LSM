package io.jlsm.property;

import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * Shared weighted jqwik generators producing boundary, prefix, high-bit, empty,
 * and near-half-block keys and values across property-based tests.
 */
final class PropertyGenerators {

    private PropertyGenerators() {}

    static Arbitrary<byte[]> weightedValidKeys() {
        Arbitrary<byte[]> boundarySingleOrPair = Arbitraries.of(
                utf8("a"),
                utf8("b"),
                utf8("c"),
                new byte[]{0x00},
                new byte[]{0x01},
                new byte[]{0x7F},
                new byte[]{(byte) 0x80},
                new byte[]{(byte) 0xFE},
                new byte[]{(byte) 0xFF},
                new byte[]{0x01, (byte) 0xFF},
                new byte[]{(byte) 0xFF, 0x00}
        );

        Arbitrary<byte[]> prefixKeys = Arbitraries.of(
                utf8("k"),
                utf8("k/a"),
                utf8("k/b"),
                utf8("k/a/1"),
                utf8("k1"),
                utf8("k10"),
                utf8("k2")
        );

        Arbitrary<byte[]> highBitKeys = Arbitraries.bytes().array(byte[].class).ofMinSize(1).ofMaxSize(8)
                .map(raw -> {
                    byte[] copy = raw.clone();
                    copy[0] = (byte) (0x80 | (copy[0] & 0x7F));
                    return copy;
                });

        Arbitrary<byte[]> shortAsciiKeys = Arbitraries.strings().alpha().ofMinLength(1).ofMaxLength(16)
                .map(PropertyGenerators::utf8);

        Arbitrary<byte[]> nearHalfBlockKeys = Combinators.combine(
                Arbitraries.integers().between(1900, 2000),
                Arbitraries.integers().between(0, 15)
        ).as((len, tag) -> {
            byte[] buf = new byte[len];
            Arrays.fill(buf, (byte) ('a' + (tag % 4)));
            buf[buf.length - 1] = tag.byteValue();
            return buf;
        });

        return Arbitraries.frequencyOf(
                net.jqwik.api.Tuple.of(4, boundarySingleOrPair),
                net.jqwik.api.Tuple.of(3, prefixKeys),
                net.jqwik.api.Tuple.of(3, highBitKeys),
                net.jqwik.api.Tuple.of(3, shortAsciiKeys),
                net.jqwik.api.Tuple.of(1, nearHalfBlockKeys)
        );
    }

    static Arbitrary<byte[]> weightedKeysIncludingEmpty() {
        return Arbitraries.frequencyOf(
                net.jqwik.api.Tuple.of(1, Arbitraries.just(new byte[0])),
                net.jqwik.api.Tuple.of(9, weightedValidKeys())
        );
    }

    static Arbitrary<byte[]> weightedValues() {
        Arbitrary<byte[]> emptyVal = Arbitraries.just(new byte[0]);
        Arbitrary<byte[]> smallVal = Arbitraries.bytes().array(byte[].class).ofMinSize(1).ofMaxSize(32);
        Arbitrary<byte[]> mediumVal = Arbitraries.bytes().array(byte[].class).ofMinSize(64).ofMaxSize(256);
        Arbitrary<byte[]> nearHalfBlockVal = Combinators.combine(
                Arbitraries.integers().between(1900, 2050),
                Arbitraries.bytes()
        ).as((len, fill) -> {
            byte[] buf = new byte[len];
            Arrays.fill(buf, fill);
            return buf;
        });

        return Arbitraries.frequencyOf(
                net.jqwik.api.Tuple.of(2, emptyVal),
                net.jqwik.api.Tuple.of(4, smallVal),
                net.jqwik.api.Tuple.of(2, mediumVal),
                net.jqwik.api.Tuple.of(1, nearHalfBlockVal)
        );
    }

    private static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}

package io.trino.plugin.datasketches;

import io.airlift.slice.Slice;
import io.trino.spi.TrinoException;
import org.apache.datasketches.kll.KllDoublesSketch;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;

/**
 * Checks the sizes claimed by a serialized sketch against its actual length.
 * <p>
 * The DataSketches decoders allocate arrays from header fields before checking that the data is
 * there, so a few corrupt bytes can request gigabytes. Trino runs with ExitOnOutOfMemoryError,
 * which would turn one bad VARBINARY value into a dead worker. Each method returns the bytes to
 * decode. Offsets follow the PreambleUtil classes of datasketches-java 9.1.0; everything not
 * related to size is left for the library to validate.
 */
public final class SketchValidation
{
    // Tables that are allocated but not present in the serialized form may be this large regardless
    private static final int LG_FREE_TABLE_SLOTS = 16;

    private SketchValidation() {}

    public static byte[] hll(Slice value)
    {
        int lgK = value.getByte(3);
        int lgArray = value.getByte(4);
        int mode = value.getByte(7);
        check(lgK >= 4 && lgK <= 21);
        // Coupon and exception tables never outgrow the main array by more than one doubling
        check(lgArray >= 0 && lgArray <= lgK + 1);
        if ((mode & 3) == 2) {
            long slots = 1L << lgK;
            long arrayBytes = switch ((mode >> 2) & 3) {
                case 0 -> slots / 2;
                case 1 -> slots * 3 / 4;
                default -> slots;
            };
            check(value.length() >= 40 + arrayBytes);
            if (((mode >> 2) & 3) == 0) {
                int exceptions = value.getInt(36);
                check(exceptions >= 0 && 40 + arrayBytes + 4L * exceptions <= value.length());
            }
        }
        else if ((mode & 3) == 1) {
            int coupons = value.getInt(8);
            check(coupons >= 0 && 12 + 4L * coupons <= value.length());
        }
        return value.getBytes();
    }

    public static byte[] theta(Slice value)
    {
        long length = value.length();
        int preambleLongs = value.getByte(0) & 0x3F;
        if (value.getByte(1) == 4) {
            // compressed format
            int entryBits = value.getByte(3);
            int countBytes = value.getByte(4);
            check(entryBits >= 1 && entryBits <= 63 && countBytes >= 0 && countBytes <= 4);
            int offset = preambleLongs > 1 ? 16 : 8;
            long count = 0;
            for (int i = 0; i < countBytes; i++) {
                count |= (long) value.getUnsignedByte(offset + i) << (8 * i);
            }
            check(count * entryBits <= 8 * length);
            return value.getBytes();
        }
        if (preambleLongs > 1) {
            int count = value.getInt(8);
            check(count >= 0 && 8L * (preambleLongs + count) <= length);
        }
        boolean compact = value.getByte(2) == 3;
        if (!compact) {
            // updatable format, stores the whole hash table
            int lgTable = value.getByte(4);
            check(lgTable >= 0 && lgTable <= 26 && 8L * (preambleLongs + (1L << lgTable)) <= length);
        }
        return value.getBytes();
    }

    public static byte[] cpc(Slice value)
    {
        int lgK = value.getByte(3);
        int format = (value.getByte(5) >> 2) & 7;
        check(lgK >= 4 && lgK <= 26);
        if (format >= 2) {
            boolean hasPairs = format != 4 && format != 5;
            boolean hasWindow = format >= 4;
            // every pair and every window byte takes at least one bit of its compressed stream
            if (hasPairs) {
                int pairs = value.getInt(format >= 6 ? 12 : 8);
                int pairInts = value.getInt(switch (format) {
                    case 6 -> 16;
                    case 7 -> 32;
                    default -> 12;
                });
                check(pairInts >= 0 && 4L * pairInts <= value.length() && pairs >= 0 && pairs <= 32L * pairInts);
            }
            if (hasWindow) {
                int windowInts = value.getInt(switch (format) {
                    case 6 -> 20;
                    case 7 -> 36;
                    default -> 12;
                });
                check(windowInts >= 0 && 4L * windowInts <= value.length() && 1L << lgK <= 32L * windowInts);
            }
        }
        return value.getBytes();
    }

    /**
     * Also checks that the level sizes add up to N, since merging trusts both.
     */
    public static byte[] kll(Slice value)
    {
        boolean full = value.getByte(0) == 5;
        if (full) {
            boolean updatable = value.getByte(1) == 3;
            int levels = value.getUnsignedByte(18);
            check(levels >= 1 && levels <= 61);
            long itemsOffset = 20 + 4L * (levels + (updatable ? 1 : 0)) + 16;
            long items = (value.length() - itemsOffset) / 8;
            check(items >= 0);
            long level = value.getInt(20);
            check(level >= 0);
            long top = updatable ? value.getInt(20 + 4 * levels) : level + items;
            check(!updatable || top <= items);
            long weight = 0;
            for (int i = 0; i < levels; i++) {
                long next = i == levels - 1 ? top : value.getInt(20 + 4 * (i + 1));
                check(next >= level && next <= top);
                weight = Math.addExact(weight, Math.multiplyExact(next - level, 1L << i));
                level = next;
            }
            check(weight > 0 && weight == value.getLong(8));
        }
        return value.getBytes();
    }

    /**
     * The compact format derives its top level from K and M, so corruption there only shows after decoding.
     */
    public static KllDoublesSketch checkRetained(KllDoublesSketch sketch, Slice value)
    {
        if (value.getByte(0) == 5 && value.getByte(1) == 1) {
            check(sketch.getNumRetained() == (value.length() - 36 - 4 * value.getUnsignedByte(18)) / 8);
        }
        return sketch;
    }

    /**
     * The library checks the format and family with assertions only, which are off in production.
     */
    public static byte[] req(Slice value)
    {
        int preambleInts = value.getByte(0);
        int flags = value.getByte(3);
        int k = value.getShort(4);
        int levels = value.getUnsignedByte(6);
        check(value.getByte(1) == 1 && value.getByte(2) == 17 && k >= 4 && k <= 1024);
        check(preambleInts == (levels > 1 ? 4 : 2) && levels <= 60);
        boolean empty = (flags & 4) != 0;
        boolean rawItems = (flags & 16) != 0;
        check(!empty || levels <= 1);
        if (levels <= 1 && rawItems && !empty) {
            check(value.getUnsignedByte(7) <= 4);
        }
        else if (!empty) {
            long offset = levels > 1 ? 24 : 8;
            long weight = 0;
            for (int level = 0; level < Math.max(1, levels); level++) {
                check(offset + 20 <= value.length());
                long state = value.getLong((int) offset);
                float sectionSize = value.getFloat((int) offset + 8);
                int sections = value.getByte((int) offset + 13);
                int count = value.getInt((int) offset + 16);
                // Sections start at 3 and double while their size shrinks by sqrt(2), driven by the number of compactions
                int doublings = Integer.numberOfTrailingZeros(sections);
                check(sections == 3 << doublings && doublings <= 4 && state >= 0);
                check(Math.abs(sectionSize - k / Math.pow(2, doublings / 2.0)) < 0.01);
                check(count >= 0 && offset + 20 + 4L * count <= value.length());
                weight = Math.addExact(weight, Math.multiplyExact((long) count, 1L << level));
                offset += 20 + 4L * count;
            }
            check(levels <= 1 || weight == value.getLong(8));
        }
        return value.getBytes();
    }

    public static byte[] frequencies(Slice value)
    {
        byte[] bytes = value.getBytes();
        boolean empty = (value.getByte(0) & 0x3F) == 1;
        int lgMaxMap = value.getByte(3);
        check(lgMaxMap >= 0 && lgMaxMap <= 30);
        if (!empty) {
            int count = value.getInt(8);
            check(count >= 0);
            long offset = 32 + 8L * count;
            check(offset <= value.length());
            for (int i = 0; i < count; i++) {
                check(offset + 4 <= value.length());
                int itemLength = value.getInt((int) offset);
                offset += 4 + (long) itemLength;
                check(itemLength >= 0 && offset <= value.length());
            }
            // The map size is only a starting capacity, so use the smallest that fits; it grows on demand
            int lgMap = 3;
            while (count > (3L << lgMap) / 4) {
                lgMap++;
            }
            check(lgMap <= Math.max(3, lgMaxMap));
            bytes[4] = (byte) lgMap;
        }
        return bytes;
    }

    public static byte[] tupleDoubles(Slice value)
    {
        boolean hasEntries = (value.getByte(4) & 8) != 0;
        int valuesPerKey = value.getByte(5);
        check(valuesPerKey >= 1);
        long entryBytes = 8 + 8L * valuesPerKey;
        boolean compact = value.getByte(3) == 3;
        if (compact) {
            if (hasEntries) {
                int count = value.getInt(16);
                check(count >= 0 && 24 + count * entryBytes <= value.length());
            }
        }
        else {
            int lgTable = value.getByte(17);
            check(lgTable >= 0 && lgTable <= 26);
            check(hasEntries ? 32 + (entryBytes << lgTable) <= value.length() : lgTable <= LG_FREE_TABLE_SLOTS);
        }
        return value.getBytes();
    }

    public static byte[] tupleSummary(Slice value)
    {
        boolean compact = value.getByte(3) == 1;
        if (!compact) {
            // the hash table size is stored, but only its occupied slots are
            int lgTable = value.getByte(6);
            check(lgTable >= 0 && (lgTable <= LG_FREE_TABLE_SLOTS || (lgTable <= 26 && 1L << lgTable <= value.length())));
            return value.getBytes();
        }
        int countOffset = -1;
        int version = value.getByte(1);
        if (version >= 3) {
            boolean empty = (value.getByte(4 + 1) & 4) != 0;
            if (!empty && value.getByte(0) > 1) {
                countOffset = 8;
            }
        }
        else {
            int flags = value.getByte(4);
            if ((flags & 4) != 0) {
                countOffset = 5 + ((flags & 8) != 0 ? 8 : 0) + (version == 1 ? 1 : 0);
            }
        }
        if (countOffset >= 0) {
            int count = value.getInt(countOffset);
            // a hash and a double each
            check(count >= 0 && 16L * count <= value.length());
        }
        return value.getBytes();
    }

    private static void check(boolean valid)
    {
        if (!valid) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid sketch or argument: sketch is corrupt or of a different type");
        }
    }
}

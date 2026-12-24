package io.trino.plugin.datasketches.state;

/**
 * A plain sketch until the first merge, then a live union that later sketches are merged into.
 * Rebuilding the union for every merged sketch is 10-50x slower.
 *
 * @param <S> sketch type
 * @param <U> union type
 */
public final class UnionAccumulator<S, U>
{
    private S sketch;
    private U union;
    private int size;
    private long mergedEntries;
    private int entryBytes = 16;

    /**
     * @param size the configured sketch size (nominal entries or lgK), which compact sketches do not always record
     */
    public UnionAccumulator(S sketch, int size)
    {
        this.sketch = sketch;
        this.size = size;
    }

    /**
     * The sketch, or null once a union has been started
     */
    public S sketch()
    {
        return sketch;
    }

    /**
     * The live union, or null if nothing has been merged yet
     */
    public U union()
    {
        return union;
    }

    public int size()
    {
        return size;
    }

    public void startUnion(U union, int size)
    {
        this.union = union;
        this.size = size;
        this.sketch = null;
    }

    /**
     * Upper bound on entries held by the union, for unions that do not expose their size
     */
    public long mergedEntries()
    {
        return mergedEntries;
    }

    public void addMergedEntries(long entries)
    {
        mergedEntries += entries;
    }

    /**
     * Bytes per hash table slot of the union, for sketches with a variable number of values per key
     */
    public int entryBytes()
    {
        return entryBytes;
    }

    public void setEntryBytes(int entryBytes)
    {
        this.entryBytes = entryBytes;
    }

    /**
     * Slots of a DataSketches hash table, which grows by the given factor whenever it is half full.
     * Sketches here start at 32 slots and double; the tuple unions are fixed at 128 slots and 8x.
     */
    public static long hashTableSlots(long entries, int nominalEntries, int initialSlots, int growth)
    {
        long slots = initialSlots;
        while (entries > slots / 2 && slots < 2L * nominalEntries) {
            slots = Math.min(slots * growth, 2L * nominalEntries);
        }
        return slots;
    }
}

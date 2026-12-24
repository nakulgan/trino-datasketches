package io.trino.plugin.datasketches.frequencies;

import org.apache.datasketches.frequencies.FrequentItemsSketch;

/**
 * A frequent items sketch plus the average item length seen, which the sketch does not expose
 * and which dominates its memory use for long strings such as URLs.
 */
public final class FrequencyAccumulator
{
    private final FrequentItemsSketch<String> sketch;
    private long items;
    private long itemBytes;

    public FrequencyAccumulator(FrequentItemsSketch<String> sketch)
    {
        this.sketch = sketch;
    }

    public FrequentItemsSketch<String> sketch()
    {
        return sketch;
    }

    public void addItems(long items, long itemBytes)
    {
        this.items += items;
        this.itemBytes += itemBytes;
    }

    public void merge(FrequencyAccumulator other)
    {
        sketch.merge(other.sketch);
        addItems(other.items, other.itemBytes);
    }

    public long estimatedBytes()
    {
        // The map runs at 75% load. Purged slots keep referencing their string until reused.
        long slots = sketch.getCurrentMapCapacity() * 4L / 3;
        long averageItem = items == 0 ? 0 : 56 + itemBytes / items;
        return 250 + 18 * slots + Math.min(slots, items) * averageItem;
    }
}

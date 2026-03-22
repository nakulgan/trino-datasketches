package io.trino.plugin.datasketches.frequencies;

import io.trino.spi.function.AccumulatorState;
import io.trino.spi.function.AccumulatorStateMetadata;
import org.apache.datasketches.frequencies.FrequentItemsSketch;

@AccumulatorStateMetadata(stateSerializerClass = FrequencyStringsSketchStateSerializer.class)
public interface FrequencyStringsSketchState
        extends AccumulatorState
{
    FrequentItemsSketch<String> getSketch();

    void setSketch(FrequentItemsSketch<String> sketch);
}

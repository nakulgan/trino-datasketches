package io.trino.plugin.datasketches.tuple;

import io.trino.spi.function.AccumulatorState;
import io.trino.spi.function.AccumulatorStateMetadata;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSketch;

@AccumulatorStateMetadata(stateSerializerClass = ArrayOfDoublesSketchStateSerializer.class)
public interface ArrayOfDoublesSketchState
        extends AccumulatorState
{
    ArrayOfDoublesSketch getSketch();

    void setSketch(ArrayOfDoublesSketch sketch);
}

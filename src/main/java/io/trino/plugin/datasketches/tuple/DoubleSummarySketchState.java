package io.trino.plugin.datasketches.tuple;

import io.trino.spi.function.AccumulatorState;
import io.trino.spi.function.AccumulatorStateMetadata;
import org.apache.datasketches.tuple.TupleSketch;
import org.apache.datasketches.tuple.adouble.DoubleSummary;

@AccumulatorStateMetadata(stateSerializerClass = DoubleSummarySketchStateSerializer.class)
public interface DoubleSummarySketchState
        extends AccumulatorState
{
    Object getSketchObject();

    void setSketchObject(Object sketch);
}

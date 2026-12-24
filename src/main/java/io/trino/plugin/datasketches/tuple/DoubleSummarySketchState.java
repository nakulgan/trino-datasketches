package io.trino.plugin.datasketches.tuple;

import io.trino.plugin.datasketches.state.SketchState;
import io.trino.plugin.datasketches.state.UnionAccumulator;
import io.trino.spi.function.AccumulatorStateMetadata;
import org.apache.datasketches.tuple.TupleSketch;
import org.apache.datasketches.tuple.TupleUnion;
import org.apache.datasketches.tuple.adouble.DoubleSummary;

@AccumulatorStateMetadata(
        stateSerializerClass = DoubleSummarySketchStateSerializer.class,
        stateFactoryClass = DoubleSummarySketchStateFactory.class)
public interface DoubleSummarySketchState
        extends SketchState<UnionAccumulator<TupleSketch<DoubleSummary>, TupleUnion<DoubleSummary>>> {}

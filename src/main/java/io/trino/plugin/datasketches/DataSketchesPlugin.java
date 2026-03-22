package io.trino.plugin.datasketches;

import com.google.common.collect.ImmutableSet;
import io.trino.plugin.datasketches.cpc.CpcSketchScalarFunctions;
import io.trino.plugin.datasketches.cpc.DataToCpcSketchAggregation;
import io.trino.plugin.datasketches.cpc.UnionCpcSketchAggregation;
import io.trino.plugin.datasketches.frequencies.DataToFrequencyStringsSketchAggregation;
import io.trino.plugin.datasketches.frequencies.FrequencySketchScalarFunctions;
import io.trino.plugin.datasketches.frequencies.UnionFrequencyStringsSketchAggregation;
import io.trino.plugin.datasketches.hll.DataToHllSketchAggregation;
import io.trino.plugin.datasketches.hll.HllSketchScalarFunctions;
import io.trino.plugin.datasketches.hll.UnionHllSketchAggregation;
import io.trino.plugin.datasketches.kll.DataToKllDoublesSketchAggregation;
import io.trino.plugin.datasketches.kll.KllDoublesSketchScalarFunctions;
import io.trino.plugin.datasketches.kll.UnionKllDoublesSketchAggregation;
import io.trino.plugin.datasketches.quantiles.DataToDoublesSketchAggregation;
import io.trino.plugin.datasketches.quantiles.DoublesSketchScalarFunctions;
import io.trino.plugin.datasketches.quantiles.UnionDoublesSketchAggregation;
import io.trino.plugin.datasketches.theta.DataToThetaSketchAggregation;
import io.trino.plugin.datasketches.theta.IntersectThetaSketchAggregation;
import io.trino.plugin.datasketches.theta.ThetaSketchScalarFunctions;
import io.trino.plugin.datasketches.theta.UnionThetaSketchAggregation;
import io.trino.plugin.datasketches.tuple.ArrayOfDoublesSketchScalarFunctions;
import io.trino.plugin.datasketches.tuple.DataToArrayOfDoublesSketchAggregation;
import io.trino.plugin.datasketches.tuple.DataToDoubleSummarySketchAggregation;
import io.trino.plugin.datasketches.tuple.DoubleSummarySketchScalarFunctions;
import io.trino.plugin.datasketches.tuple.UnionArrayOfDoublesSketchAggregation;
import io.trino.plugin.datasketches.tuple.UnionDoubleSummarySketchAggregation;
import io.trino.spi.Plugin;

import java.util.Set;

public class DataSketchesPlugin
        implements Plugin
{
    @Override
    public Set<Class<?>> getFunctions()
    {
        return ImmutableSet.<Class<?>>builder()
                // HLL sketch functions
                .add(DataToHllSketchAggregation.class)
                .add(UnionHllSketchAggregation.class)
                .add(HllSketchScalarFunctions.class)
                // Theta sketch functions
                .add(DataToThetaSketchAggregation.class)
                .add(UnionThetaSketchAggregation.class)
                .add(IntersectThetaSketchAggregation.class)
                .add(ThetaSketchScalarFunctions.class)
                // KLL sketch functions
                .add(DataToKllDoublesSketchAggregation.class)
                .add(UnionKllDoublesSketchAggregation.class)
                .add(KllDoublesSketchScalarFunctions.class)
                // CPC sketch functions
                .add(DataToCpcSketchAggregation.class)
                .add(UnionCpcSketchAggregation.class)
                .add(CpcSketchScalarFunctions.class)
                // Classic quantiles (DoublesSketch) functions
                .add(DataToDoublesSketchAggregation.class)
                .add(UnionDoublesSketchAggregation.class)
                .add(DoublesSketchScalarFunctions.class)
                // Frequent items sketch functions
                .add(DataToFrequencyStringsSketchAggregation.class)
                .add(UnionFrequencyStringsSketchAggregation.class)
                .add(FrequencySketchScalarFunctions.class)
                // Tuple (ArrayOfDoubles) sketch functions
                .add(DataToArrayOfDoublesSketchAggregation.class)
                .add(UnionArrayOfDoublesSketchAggregation.class)
                .add(ArrayOfDoublesSketchScalarFunctions.class)
                // Tuple (DoubleSummary) sketch functions
                .add(DataToDoubleSummarySketchAggregation.class)
                .add(UnionDoubleSummarySketchAggregation.class)
                .add(DoubleSummarySketchScalarFunctions.class)
                .build();
    }
}

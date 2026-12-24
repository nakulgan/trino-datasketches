package io.trino.plugin.datasketches;

import io.trino.plugin.datasketches.cpc.CpcSketchScalarFunctions;
import io.trino.plugin.datasketches.cpc.DataToCpcSketchAggregation;
import io.trino.plugin.datasketches.cpc.UnionCpcSketchAggregation;
import io.trino.plugin.datasketches.frequencies.DataToFrequencyStringsSketchAggregation;
import io.trino.plugin.datasketches.frequencies.DataToWeightedFrequencyStringsSketchAggregation;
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
import io.trino.plugin.datasketches.req.DataToReqSketchAggregation;
import io.trino.plugin.datasketches.req.ReqSketchScalarFunctions;
import io.trino.plugin.datasketches.req.UnionReqSketchAggregation;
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
        return Set.of(
                // HLL sketch functions
                DataToHllSketchAggregation.class,
                UnionHllSketchAggregation.class,
                HllSketchScalarFunctions.class,
                // Theta sketch functions
                DataToThetaSketchAggregation.class,
                UnionThetaSketchAggregation.class,
                IntersectThetaSketchAggregation.class,
                ThetaSketchScalarFunctions.class,
                // KLL sketch functions
                DataToKllDoublesSketchAggregation.class,
                UnionKllDoublesSketchAggregation.class,
                KllDoublesSketchScalarFunctions.class,
                // REQ sketch functions
                DataToReqSketchAggregation.class,
                UnionReqSketchAggregation.class,
                ReqSketchScalarFunctions.class,
                // CPC sketch functions
                DataToCpcSketchAggregation.class,
                UnionCpcSketchAggregation.class,
                CpcSketchScalarFunctions.class,
                // Classic quantiles (DoublesSketch) functions
                DataToDoublesSketchAggregation.class,
                UnionDoublesSketchAggregation.class,
                DoublesSketchScalarFunctions.class,
                // Frequent items sketch functions
                DataToFrequencyStringsSketchAggregation.class,
                DataToWeightedFrequencyStringsSketchAggregation.class,
                UnionFrequencyStringsSketchAggregation.class,
                FrequencySketchScalarFunctions.class,
                // Tuple (ArrayOfDoubles) sketch functions
                DataToArrayOfDoublesSketchAggregation.class,
                UnionArrayOfDoublesSketchAggregation.class,
                ArrayOfDoublesSketchScalarFunctions.class,
                // Tuple (DoubleSummary) sketch functions
                DataToDoubleSummarySketchAggregation.class,
                UnionDoubleSummarySketchAggregation.class,
                DoubleSummarySketchScalarFunctions.class);
    }
}

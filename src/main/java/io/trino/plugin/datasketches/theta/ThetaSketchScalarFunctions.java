package io.trino.plugin.datasketches.theta;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.plugin.datasketches.EstimateBounds;
import io.trino.spi.block.SqlRow;
import io.trino.spi.function.Description;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import org.apache.datasketches.theta.CompactThetaSketch;
import org.apache.datasketches.theta.JaccardSimilarity;
import org.apache.datasketches.theta.ThetaAnotB;
import org.apache.datasketches.theta.ThetaIntersection;
import org.apache.datasketches.theta.ThetaSetOperation;
import org.apache.datasketches.theta.ThetaSketch;
import org.apache.datasketches.theta.ThetaUnion;

import static io.trino.plugin.datasketches.EstimateBounds.estimateBounds;
import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.plugin.datasketches.theta.DataToThetaSketchAggregation.DEFAULT_NOMINAL_ENTRIES;
import static io.trino.spi.type.DoubleType.DOUBLE;

public final class ThetaSketchScalarFunctions
{
    private ThetaSketchScalarFunctions() {}

    @ScalarFunction("ds_theta_estimate")
    @Description("Gets the distinct count estimate from a Theta sketch")
    @SqlType(StandardTypes.DOUBLE)
    @SqlNullable
    public static Double thetaEstimate(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> ThetaSketchStateSerializer.fromSlice(sketch).getEstimate());
    }

    @ScalarFunction("ds_theta_stringify")
    @Description("Converts a Theta sketch to a human-readable string")
    @SqlType(StandardTypes.VARCHAR)
    @SqlNullable
    public static Slice thetaStringify(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> Slices.utf8Slice(ThetaSketchStateSerializer.fromSlice(sketch).toString()));
    }

    @ScalarFunction("ds_theta_merge")
    @Description("Computes the pairwise union of two Theta sketches")
    @SqlType(StandardTypes.VARBINARY)
    @SqlNullable
    public static Slice thetaMerge(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch1,
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch2)
    {
        if (sketch1 == null && sketch2 == null) {
            return null;
        }
        if (sketch1 == null) {
            return sketch2;
        }
        if (sketch2 == null) {
            return sketch1;
        }
        return checkInput(() -> union(sketch1, sketch2, DEFAULT_NOMINAL_ENTRIES));
    }

    @ScalarFunction("ds_theta_merge")
    @Description("Computes the pairwise union of two Theta sketches with the given nominal entries")
    @SqlType(StandardTypes.VARBINARY)
    @SqlNullable
    public static Slice thetaMerge(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch1,
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch2,
            @SqlType(StandardTypes.INTEGER) long nominalEntries)
    {
        if (sketch1 == null) {
            return sketch2;
        }
        if (sketch2 == null) {
            return sketch1;
        }
        return checkInput(() -> union(sketch1, sketch2, (int) nominalEntries));
    }

    private static Slice union(Slice sketch1, Slice sketch2, int nominalEntries)
    {
        ThetaUnion union = ThetaSetOperation.builder()
                .setNominalEntries(nominalEntries)
                .buildUnion();
        union.union(ThetaSketchStateSerializer.fromSlice(sketch1));
        union.union(ThetaSketchStateSerializer.fromSlice(sketch2));
        return Slices.wrappedBuffer(union.getResult().toByteArray());
    }

    @ScalarFunction("ds_theta_intersection")
    @Description("Computes the pairwise intersection of two Theta sketches")
    @SqlType(StandardTypes.VARBINARY)
    @SqlNullable
    public static Slice thetaIntersection(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch1,
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch2)
    {
        if (sketch1 == null || sketch2 == null) {
            return null;
        }
        return checkInput(() -> {
            ThetaIntersection intersection = ThetaSetOperation.builder().buildIntersection();
            intersection.intersect(ThetaSketchStateSerializer.fromSlice(sketch1));
            intersection.intersect(ThetaSketchStateSerializer.fromSlice(sketch2));
            return Slices.wrappedBuffer(intersection.getResult().toByteArray());
        });
    }

    @ScalarFunction("ds_theta_exclude")
    @Description("Computes the A-NOT-B set difference between two Theta sketches")
    @SqlType(StandardTypes.VARBINARY)
    @SqlNullable
    public static Slice thetaExclude(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketchA,
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketchB)
    {
        if (sketchA == null) {
            return null;
        }
        if (sketchB == null) {
            return sketchA;
        }
        return checkInput(() -> {
            ThetaAnotB aNotB = ThetaSetOperation.builder().buildANotB();
            CompactThetaSketch result = aNotB.aNotB(
                    ThetaSketchStateSerializer.fromSlice(sketchA),
                    ThetaSketchStateSerializer.fromSlice(sketchB));
            return Slices.wrappedBuffer(result.toByteArray());
        });
    }

    @ScalarFunction("ds_theta_estimate_bounds")
    @Description("Gets the estimate with upper and lower error bounds from a Theta sketch")
    @SqlType(EstimateBounds.TYPE)
    @SqlNullable
    public static SqlRow thetaEstimateBounds(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType(StandardTypes.INTEGER) long numStdDevs)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> {
            ThetaSketch s = ThetaSketchStateSerializer.fromSlice(sketch);
            double estimate = s.getEstimate();
            double upper = s.getUpperBound((int) numStdDevs);
            double lower = s.getLowerBound((int) numStdDevs);
            return estimateBounds(estimate, lower, upper);
        });
    }

    @ScalarFunction("ds_theta_similarity")
    @Description("Estimates the Jaccard similarity between two Theta sketches")
    @SqlType(EstimateBounds.TYPE)
    @SqlNullable
    public static SqlRow thetaSimilarity(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch1,
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch2)
    {
        if (sketch1 == null || sketch2 == null) {
            return null;
        }
        return checkInput(() -> {
            ThetaSketch s1 = ThetaSketchStateSerializer.fromSlice(sketch1);
            ThetaSketch s2 = ThetaSketchStateSerializer.fromSlice(sketch2);

            double[] jaccard = JaccardSimilarity.jaccard(s1, s2);
            // JaccardSimilarity returns lower bound, estimate, upper bound
            return estimateBounds(jaccard[1], jaccard[0], jaccard[2]);
        });
    }
}

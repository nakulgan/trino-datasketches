package io.trino.plugin.datasketches.theta;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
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

import java.lang.foreign.MemorySegment;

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
        return ThetaSketch.heapify(MemorySegment.ofArray(sketch.getBytes())).getEstimate();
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
        return Slices.utf8Slice(ThetaSketch.heapify(MemorySegment.ofArray(sketch.getBytes())).toString());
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
        ThetaUnion union = ThetaSetOperation.builder().buildUnion();
        union.union(MemorySegment.ofArray(sketch1.getBytes()));
        union.union(MemorySegment.ofArray(sketch2.getBytes()));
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
        ThetaIntersection intersection = ThetaSetOperation.builder().buildIntersection();
        intersection.intersect(ThetaSketch.heapify(MemorySegment.ofArray(sketch1.getBytes())));
        intersection.intersect(ThetaSketch.heapify(MemorySegment.ofArray(sketch2.getBytes())));
        return Slices.wrappedBuffer(intersection.getResult().toByteArray());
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
        ThetaAnotB aNotB = ThetaSetOperation.builder().buildANotB();
        CompactThetaSketch result = aNotB.aNotB(
                ThetaSketch.heapify(MemorySegment.ofArray(sketchA.getBytes())),
                ThetaSketch.heapify(MemorySegment.ofArray(sketchB.getBytes())));
        return Slices.wrappedBuffer(result.toByteArray());
    }

    @ScalarFunction("ds_theta_estimate_bounds")
    @Description("Gets the estimate with upper and lower error bounds from a Theta sketch")
    @SqlType("array(double)")
    @SqlNullable
    public static Block thetaEstimateBounds(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType(StandardTypes.INTEGER) long numStdDevs)
    {
        if (sketch == null) {
            return null;
        }
        ThetaSketch s = ThetaSketch.heapify(MemorySegment.ofArray(sketch.getBytes()));
        double estimate = s.getEstimate();
        double upper = s.getUpperBound((int) numStdDevs);
        double lower = s.getLowerBound((int) numStdDevs);

        BlockBuilder builder = DOUBLE.createBlockBuilder(null, 3);
        DOUBLE.writeDouble(builder, estimate);
        DOUBLE.writeDouble(builder, lower);
        DOUBLE.writeDouble(builder, upper);
        return builder.build();
    }

    @ScalarFunction("ds_theta_similarity")
    @Description("Estimates the Jaccard similarity between two Theta sketches")
    @SqlType("array(double)")
    @SqlNullable
    public static Block thetaSimilarity(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch1,
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch2)
    {
        if (sketch1 == null || sketch2 == null) {
            return null;
        }
        ThetaSketch s1 = ThetaSketch.heapify(MemorySegment.ofArray(sketch1.getBytes()));
        ThetaSketch s2 = ThetaSketch.heapify(MemorySegment.ofArray(sketch2.getBytes()));

        double[] jaccard = JaccardSimilarity.jaccard(s1, s2);
        BlockBuilder builder = DOUBLE.createBlockBuilder(null, 3);
        DOUBLE.writeDouble(builder, jaccard[0]);  // lower bound
        DOUBLE.writeDouble(builder, jaccard[1]);  // estimate
        DOUBLE.writeDouble(builder, jaccard[2]);  // upper bound
        return builder.build();
    }
}

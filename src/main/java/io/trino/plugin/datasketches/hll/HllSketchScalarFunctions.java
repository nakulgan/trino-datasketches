package io.trino.plugin.datasketches.hll;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.Description;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import org.apache.datasketches.hll.HllSketch;
import org.apache.datasketches.hll.HllUnion;
import org.apache.datasketches.hll.TgtHllType;

import static io.trino.spi.type.DoubleType.DOUBLE;

public final class HllSketchScalarFunctions
{
    private HllSketchScalarFunctions() {}

    @ScalarFunction("ds_hll_estimate")
    @Description("Gets the cardinality estimate from an HLL sketch")
    @SqlType(StandardTypes.DOUBLE)
    @SqlNullable
    public static Double hllEstimate(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        return HllSketch.heapify(sketch.getBytes()).getEstimate();
    }

    @ScalarFunction("ds_hll_estimate_bounds")
    @Description("Gets the estimate with upper and lower error bounds from an HLL sketch")
    @SqlType("array(double)")
    @SqlNullable
    public static Block hllEstimateBounds(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType(StandardTypes.INTEGER) long numStdDevs)
    {
        if (sketch == null) {
            return null;
        }
        HllSketch hll = HllSketch.heapify(sketch.getBytes());
        double estimate = hll.getEstimate();
        double lower = hll.getLowerBound((int) numStdDevs);
        double upper = hll.getUpperBound((int) numStdDevs);

        BlockBuilder builder = DOUBLE.createBlockBuilder(null, 3);
        DOUBLE.writeDouble(builder, estimate);
        DOUBLE.writeDouble(builder, lower);
        DOUBLE.writeDouble(builder, upper);
        return builder.build();
    }

    @ScalarFunction("ds_hll_stringify")
    @Description("Converts an HLL sketch to a human-readable string")
    @SqlType(StandardTypes.VARCHAR)
    @SqlNullable
    public static Slice hllStringify(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        return Slices.utf8Slice(HllSketch.heapify(sketch.getBytes()).toString());
    }

    @ScalarFunction("ds_hll_merge")
    @Description("Computes the pairwise union of two HLL sketches")
    @SqlType(StandardTypes.VARBINARY)
    @SqlNullable
    public static Slice hllMerge(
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
        HllSketch hll1 = HllSketch.heapify(sketch1.getBytes());
        HllSketch hll2 = HllSketch.heapify(sketch2.getBytes());
        HllUnion union = new HllUnion(Math.max(hll1.getLgConfigK(), hll2.getLgConfigK()));
        union.update(hll1);
        union.update(hll2);
        return Slices.wrappedBuffer(union.getResult(TgtHllType.HLL_4).toCompactByteArray());
    }
}

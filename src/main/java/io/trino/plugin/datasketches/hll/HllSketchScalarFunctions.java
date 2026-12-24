package io.trino.plugin.datasketches.hll;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.plugin.datasketches.EstimateBounds;
import io.trino.spi.block.SqlRow;
import io.trino.spi.function.Description;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import org.apache.datasketches.hll.HllSketch;
import org.apache.datasketches.hll.HllUnion;
import org.apache.datasketches.hll.TgtHllType;

import static io.trino.plugin.datasketches.EstimateBounds.estimateBounds;
import static io.trino.plugin.datasketches.SketchErrors.checkInput;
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
        return checkInput(() -> HllSketchStateSerializer.fromSlice(sketch).getEstimate());
    }

    @ScalarFunction("ds_hll_estimate_bounds")
    @Description("Gets the estimate with upper and lower error bounds from an HLL sketch")
    @SqlType(EstimateBounds.TYPE)
    @SqlNullable
    public static SqlRow hllEstimateBounds(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType(StandardTypes.INTEGER) long numStdDevs)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> {
            HllSketch hll = HllSketchStateSerializer.fromSlice(sketch);
            double estimate = hll.getEstimate();
            double lower = hll.getLowerBound((int) numStdDevs);
            double upper = hll.getUpperBound((int) numStdDevs);
            return estimateBounds(estimate, lower, upper);
        });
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
        return checkInput(() -> Slices.utf8Slice(HllSketchStateSerializer.fromSlice(sketch).toString()));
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
        return checkInput(() -> {
            HllSketch hll1 = HllSketchStateSerializer.fromSlice(sketch1);
            HllSketch hll2 = HllSketchStateSerializer.fromSlice(sketch2);
            HllUnion union = new HllUnion(Math.max(hll1.getLgConfigK(), hll2.getLgConfigK()));
            union.update(hll1);
            union.update(hll2);
            return Slices.wrappedBuffer(union.getResult(TgtHllType.HLL_4).toCompactByteArray());
        });
    }
}

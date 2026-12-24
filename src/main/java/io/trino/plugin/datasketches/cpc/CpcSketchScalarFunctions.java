package io.trino.plugin.datasketches.cpc;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.plugin.datasketches.EstimateBounds;
import io.trino.spi.block.SqlRow;
import io.trino.spi.function.Description;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import org.apache.datasketches.cpc.CpcSketch;
import org.apache.datasketches.cpc.CpcUnion;

import static io.trino.plugin.datasketches.EstimateBounds.estimateBounds;
import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.spi.type.DoubleType.DOUBLE;

public final class CpcSketchScalarFunctions
{
    private CpcSketchScalarFunctions() {}

    @ScalarFunction("ds_cpc_estimate")
    @Description("Gets the cardinality estimate from a CPC sketch")
    @SqlType(StandardTypes.DOUBLE)
    @SqlNullable
    public static Double cpcEstimate(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> CpcSketchStateSerializer.fromSlice(sketch).getEstimate());
    }

    @ScalarFunction("ds_cpc_estimate_bounds")
    @Description("Gets the estimate with upper and lower error bounds from a CPC sketch")
    @SqlType(EstimateBounds.TYPE)
    @SqlNullable
    public static SqlRow cpcEstimateBounds(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType(StandardTypes.INTEGER) long kappa)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> {
            CpcSketch cpc = CpcSketchStateSerializer.fromSlice(sketch);
            double estimate = cpc.getEstimate();
            double lower = cpc.getLowerBound((int) kappa);
            double upper = cpc.getUpperBound((int) kappa);
            return estimateBounds(estimate, lower, upper);
        });
    }

    @ScalarFunction("ds_cpc_stringify")
    @Description("Converts a CPC sketch to a human-readable string")
    @SqlType(StandardTypes.VARCHAR)
    @SqlNullable
    public static Slice cpcStringify(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> Slices.utf8Slice(CpcSketchStateSerializer.fromSlice(sketch).toString()));
    }

    @ScalarFunction("ds_cpc_merge")
    @Description("Computes the pairwise union of two CPC sketches")
    @SqlType(StandardTypes.VARBINARY)
    @SqlNullable
    public static Slice cpcMerge(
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
            CpcSketch cpc1 = CpcSketchStateSerializer.fromSlice(sketch1);
            CpcSketch cpc2 = CpcSketchStateSerializer.fromSlice(sketch2);
            CpcUnion union = new CpcUnion(Math.max(cpc1.getLgK(), cpc2.getLgK()));
            union.update(cpc1);
            union.update(cpc2);
            return Slices.wrappedBuffer(union.getResult().toByteArray());
        });
    }
}

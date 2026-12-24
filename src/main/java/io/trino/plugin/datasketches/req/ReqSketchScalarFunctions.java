package io.trino.plugin.datasketches.req;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.Description;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import org.apache.datasketches.quantilescommon.QuantileSearchCriteria;
import org.apache.datasketches.req.ReqSketch;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.DoubleType.DOUBLE;

public final class ReqSketchScalarFunctions
{
    private ReqSketchScalarFunctions() {}

    @ScalarFunction("ds_req_quantile")
    @Description("Gets the quantile value from a REQ sketch for a given normalized rank (0.0 to 1.0)")
    @SqlType(StandardTypes.DOUBLE)
    @SqlNullable
    public static Double reqQuantile(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType(StandardTypes.DOUBLE) double rank)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> {
            ReqSketch req = ReqSketchStateSerializer.fromSlice(sketch);
            if (req.isEmpty()) {
                return null;
            }
            return (double) req.getQuantile(rank, QuantileSearchCriteria.INCLUSIVE);
        });
    }

    @ScalarFunction("ds_req_quantiles")
    @Description("Gets multiple quantile values from a REQ sketch for given normalized ranks")
    @SqlType("array(double)")
    @SqlNullable
    public static Block reqQuantiles(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType("array(double)") Block ranks)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> {
            ReqSketch req = ReqSketchStateSerializer.fromSlice(sketch);
            if (req.isEmpty()) {
                return null;
            }
            double[] rankArray = blockToDoubleArray(ranks);
            float[] quantiles = req.getQuantiles(rankArray, QuantileSearchCriteria.INCLUSIVE);

            BlockBuilder builder = DOUBLE.createBlockBuilder(null, quantiles.length);
            for (float q : quantiles) {
                DOUBLE.writeDouble(builder, q);
            }
            return builder.build();
        });
    }

    @ScalarFunction("ds_req_rank")
    @Description("Gets the normalized rank of a given value in a REQ sketch")
    @SqlType(StandardTypes.DOUBLE)
    @SqlNullable
    public static Double reqRank(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> {
            ReqSketch req = ReqSketchStateSerializer.fromSlice(sketch);
            if (req.isEmpty()) {
                return null;
            }
            return req.getRank((float) value, QuantileSearchCriteria.INCLUSIVE);
        });
    }

    @ScalarFunction("ds_req_cdf")
    @Description("Gets the Cumulative Distribution Function from a REQ sketch at the given split points")
    @SqlType("array(double)")
    @SqlNullable
    public static Block reqCdf(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType("array(double)") Block splitPoints)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> {
            ReqSketch req = ReqSketchStateSerializer.fromSlice(sketch);
            if (req.isEmpty()) {
                return null;
            }
            float[] splitArray = toFloats(blockToDoubleArray(splitPoints));
            double[] cdf = req.getCDF(splitArray, QuantileSearchCriteria.INCLUSIVE);

            BlockBuilder builder = DOUBLE.createBlockBuilder(null, cdf.length);
            for (double v : cdf) {
                DOUBLE.writeDouble(builder, v);
            }
            return builder.build();
        });
    }

    @ScalarFunction("ds_req_pmf")
    @Description("Gets the Probability Mass Function from a REQ sketch at the given split points")
    @SqlType("array(double)")
    @SqlNullable
    public static Block reqPmf(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType("array(double)") Block splitPoints)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> {
            ReqSketch req = ReqSketchStateSerializer.fromSlice(sketch);
            if (req.isEmpty()) {
                return null;
            }
            float[] splitArray = toFloats(blockToDoubleArray(splitPoints));
            double[] pmf = req.getPMF(splitArray, QuantileSearchCriteria.INCLUSIVE);

            BlockBuilder builder = DOUBLE.createBlockBuilder(null, pmf.length);
            for (double v : pmf) {
                DOUBLE.writeDouble(builder, v);
            }
            return builder.build();
        });
    }

    @ScalarFunction("ds_req_k")
    @Description("Gets the parameter K from a REQ sketch")
    @SqlType(StandardTypes.INTEGER)
    @SqlNullable
    public static Long reqK(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> (long) ReqSketchStateSerializer.fromSlice(sketch).getK());
    }

    @ScalarFunction("ds_req_n")
    @Description("Gets the total number of items in a REQ sketch")
    @SqlType(StandardTypes.BIGINT)
    @SqlNullable
    public static Long reqN(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> ReqSketchStateSerializer.fromSlice(sketch).getN());
    }

    @ScalarFunction("ds_req_stringify")
    @Description("Converts a REQ sketch to a human-readable string")
    @SqlType(StandardTypes.VARCHAR)
    @SqlNullable
    public static Slice reqStringify(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> Slices.utf8Slice(ReqSketchStateSerializer.fromSlice(sketch).toString()));
    }

    private static double[] blockToDoubleArray(Block block)
    {
        int size = block.getPositionCount();
        double[] result = new double[size];
        for (int i = 0; i < size; i++) {
            if (block.isNull(i)) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Array must not contain null elements");
            }
            result[i] = DOUBLE.getDouble(block, i);
        }
        return result;
    }

    private static float[] toFloats(double[] values)
    {
        float[] result = new float[values.length];
        for (int i = 0; i < values.length; i++) {
            result[i] = (float) values[i];
        }
        return result;
    }
}

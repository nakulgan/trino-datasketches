package io.trino.plugin.datasketches.quantiles;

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
import org.apache.datasketches.quantiles.QuantilesDoublesSketch;
import org.apache.datasketches.quantilescommon.QuantileSearchCriteria;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.DoubleType.DOUBLE;

public final class DoublesSketchScalarFunctions
{
    private DoublesSketchScalarFunctions() {}

    @ScalarFunction("ds_quantiles_quantile")
    @Description("Gets the quantile value from a DoublesSketch for a given normalized rank (0.0 to 1.0)")
    @SqlType(StandardTypes.DOUBLE)
    @SqlNullable
    public static Double quantilesQuantile(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType(StandardTypes.DOUBLE) double rank)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> {
            QuantilesDoublesSketch ds = DoublesSketchStateSerializer.fromSlice(sketch);
            if (ds.isEmpty()) {
                return null;
            }
            return ds.getQuantile(rank, QuantileSearchCriteria.INCLUSIVE);
        });
    }

    @ScalarFunction("ds_quantiles_quantiles")
    @Description("Gets multiple quantile values from a DoublesSketch for given normalized ranks")
    @SqlType("array(double)")
    @SqlNullable
    public static Block quantilesQuantiles(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType("array(double)") Block ranks)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> {
            QuantilesDoublesSketch ds = DoublesSketchStateSerializer.fromSlice(sketch);
            if (ds.isEmpty()) {
                return null;
            }
            double[] rankArray = blockToDoubleArray(ranks);
            double[] quantiles = ds.getQuantiles(rankArray, QuantileSearchCriteria.INCLUSIVE);

            BlockBuilder builder = DOUBLE.createBlockBuilder(null, quantiles.length);
            for (double q : quantiles) {
                DOUBLE.writeDouble(builder, q);
            }
            return builder.build();
        });
    }

    @ScalarFunction("ds_quantiles_rank")
    @Description("Gets the normalized rank of a given value in a DoublesSketch")
    @SqlType(StandardTypes.DOUBLE)
    @SqlNullable
    public static Double quantilesRank(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> {
            QuantilesDoublesSketch ds = DoublesSketchStateSerializer.fromSlice(sketch);
            if (ds.isEmpty()) {
                return null;
            }
            return ds.getRank(value, QuantileSearchCriteria.INCLUSIVE);
        });
    }

    @ScalarFunction("ds_quantiles_cdf")
    @Description("Gets the CDF from a DoublesSketch at the given split points")
    @SqlType("array(double)")
    @SqlNullable
    public static Block quantilesCdf(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType("array(double)") Block splitPoints)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> {
            QuantilesDoublesSketch ds = DoublesSketchStateSerializer.fromSlice(sketch);
            if (ds.isEmpty()) {
                return null;
            }
            double[] cdf = ds.getCDF(blockToDoubleArray(splitPoints), QuantileSearchCriteria.INCLUSIVE);

            BlockBuilder builder = DOUBLE.createBlockBuilder(null, cdf.length);
            for (double v : cdf) {
                DOUBLE.writeDouble(builder, v);
            }
            return builder.build();
        });
    }

    @ScalarFunction("ds_quantiles_pmf")
    @Description("Gets the PMF from a DoublesSketch at the given split points")
    @SqlType("array(double)")
    @SqlNullable
    public static Block quantilesPmf(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType("array(double)") Block splitPoints)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> {
            QuantilesDoublesSketch ds = DoublesSketchStateSerializer.fromSlice(sketch);
            if (ds.isEmpty()) {
                return null;
            }
            double[] pmf = ds.getPMF(blockToDoubleArray(splitPoints), QuantileSearchCriteria.INCLUSIVE);

            BlockBuilder builder = DOUBLE.createBlockBuilder(null, pmf.length);
            for (double v : pmf) {
                DOUBLE.writeDouble(builder, v);
            }
            return builder.build();
        });
    }

    @ScalarFunction("ds_quantiles_k")
    @Description("Gets the parameter K from a DoublesSketch")
    @SqlType(StandardTypes.INTEGER)
    @SqlNullable
    public static Long quantilesK(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> (long) DoublesSketchStateSerializer.fromSlice(sketch).getK());
    }

    @ScalarFunction("ds_quantiles_n")
    @Description("Gets the total number of items in a DoublesSketch")
    @SqlType(StandardTypes.BIGINT)
    @SqlNullable
    public static Long quantilesN(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> DoublesSketchStateSerializer.fromSlice(sketch).getN());
    }

    @ScalarFunction("ds_quantiles_stringify")
    @Description("Converts a DoublesSketch to a human-readable string")
    @SqlType(StandardTypes.VARCHAR)
    @SqlNullable
    public static Slice quantilesStringify(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> Slices.utf8Slice(DoublesSketchStateSerializer.fromSlice(sketch).toString()));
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
}

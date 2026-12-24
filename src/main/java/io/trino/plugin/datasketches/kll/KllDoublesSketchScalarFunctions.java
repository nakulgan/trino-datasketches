package io.trino.plugin.datasketches.kll;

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
import org.apache.datasketches.kll.KllDoublesSketch;
import org.apache.datasketches.quantilescommon.QuantileSearchCriteria;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.DoubleType.DOUBLE;

public final class KllDoublesSketchScalarFunctions
{
    private KllDoublesSketchScalarFunctions() {}

    @ScalarFunction("ds_kll_quantile")
    @Description("Gets the quantile value from a KLL sketch for a given normalized rank (0.0 to 1.0)")
    @SqlType(StandardTypes.DOUBLE)
    @SqlNullable
    public static Double kllQuantile(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType(StandardTypes.DOUBLE) double rank)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> {
            KllDoublesSketch kll = KllDoublesSketchStateSerializer.fromSlice(sketch);
            if (kll.isEmpty()) {
                return null;
            }
            return kll.getQuantile(rank, QuantileSearchCriteria.INCLUSIVE);
        });
    }

    @ScalarFunction("ds_kll_quantiles")
    @Description("Gets multiple quantile values from a KLL sketch for given normalized ranks")
    @SqlType("array(double)")
    @SqlNullable
    public static Block kllQuantiles(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType("array(double)") Block ranks)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> {
            KllDoublesSketch kll = KllDoublesSketchStateSerializer.fromSlice(sketch);
            if (kll.isEmpty()) {
                return null;
            }
            double[] rankArray = blockToDoubleArray(ranks);
            double[] quantiles = kll.getQuantiles(rankArray, QuantileSearchCriteria.INCLUSIVE);

            BlockBuilder builder = DOUBLE.createBlockBuilder(null, quantiles.length);
            for (double q : quantiles) {
                DOUBLE.writeDouble(builder, q);
            }
            return builder.build();
        });
    }

    @ScalarFunction("ds_kll_rank")
    @Description("Gets the normalized rank of a given value in a KLL sketch")
    @SqlType(StandardTypes.DOUBLE)
    @SqlNullable
    public static Double kllRank(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> {
            KllDoublesSketch kll = KllDoublesSketchStateSerializer.fromSlice(sketch);
            if (kll.isEmpty()) {
                return null;
            }
            return kll.getRank(value, QuantileSearchCriteria.INCLUSIVE);
        });
    }

    @ScalarFunction("ds_kll_cdf")
    @Description("Gets the Cumulative Distribution Function from a KLL sketch at the given split points")
    @SqlType("array(double)")
    @SqlNullable
    public static Block kllCdf(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType("array(double)") Block splitPoints)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> {
            KllDoublesSketch kll = KllDoublesSketchStateSerializer.fromSlice(sketch);
            if (kll.isEmpty()) {
                return null;
            }
            double[] splitArray = blockToDoubleArray(splitPoints);
            double[] cdf = kll.getCDF(splitArray, QuantileSearchCriteria.INCLUSIVE);

            BlockBuilder builder = DOUBLE.createBlockBuilder(null, cdf.length);
            for (double v : cdf) {
                DOUBLE.writeDouble(builder, v);
            }
            return builder.build();
        });
    }

    @ScalarFunction("ds_kll_pmf")
    @Description("Gets the Probability Mass Function from a KLL sketch at the given split points")
    @SqlType("array(double)")
    @SqlNullable
    public static Block kllPmf(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType("array(double)") Block splitPoints)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> {
            KllDoublesSketch kll = KllDoublesSketchStateSerializer.fromSlice(sketch);
            if (kll.isEmpty()) {
                return null;
            }
            double[] splitArray = blockToDoubleArray(splitPoints);
            double[] pmf = kll.getPMF(splitArray, QuantileSearchCriteria.INCLUSIVE);

            BlockBuilder builder = DOUBLE.createBlockBuilder(null, pmf.length);
            for (double v : pmf) {
                DOUBLE.writeDouble(builder, v);
            }
            return builder.build();
        });
    }

    @ScalarFunction("ds_kll_k")
    @Description("Gets the parameter K from a KLL sketch")
    @SqlType(StandardTypes.INTEGER)
    @SqlNullable
    public static Long kllK(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> (long) KllDoublesSketchStateSerializer.fromSlice(sketch).getK());
    }

    @ScalarFunction("ds_kll_n")
    @Description("Gets the total number of items in a KLL sketch")
    @SqlType(StandardTypes.BIGINT)
    @SqlNullable
    public static Long kllN(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> KllDoublesSketchStateSerializer.fromSlice(sketch).getN());
    }

    @ScalarFunction("ds_kll_stringify")
    @Description("Converts a KLL sketch to a human-readable string")
    @SqlType(StandardTypes.VARCHAR)
    @SqlNullable
    public static Slice kllStringify(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> Slices.utf8Slice(KllDoublesSketchStateSerializer.fromSlice(sketch).toString()));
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

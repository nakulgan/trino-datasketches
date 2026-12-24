package io.trino.plugin.datasketches.tuple;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.TrinoException;
import io.trino.spi.function.Description;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import org.apache.datasketches.tuple.TupleSketch;
import org.apache.datasketches.tuple.TupleSketchIterator;
import org.apache.datasketches.tuple.adouble.DoubleSummary;

import java.util.Arrays;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;

public final class DoubleSummarySketchScalarFunctions
{
    private DoubleSummarySketchScalarFunctions() {}

    @ScalarFunction("ds_tuple_summary_estimate")
    @Description("Gets the distinct count estimate from a DoubleSummary tuple sketch")
    @SqlType(StandardTypes.DOUBLE)
    @SqlNullable
    public static Double summaryEstimate(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> DoubleSummarySketchStateSerializer.fromSlice(sketch).getEstimate());
    }

    @ScalarFunction("ds_tuple_summary_percentile")
    @Description("Gets the percentile of summary values from a DoubleSummary tuple sketch")
    @SqlType(StandardTypes.DOUBLE)
    @SqlNullable
    public static Double summaryPercentile(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType(StandardTypes.DOUBLE) double percentile)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> {
            if (!(percentile >= 0 && percentile <= 100)) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Percentile must be between 0 and 100: " + percentile);
            }
            TupleSketch<DoubleSummary> s = DoubleSummarySketchStateSerializer.fromSlice(sketch);
            int count = s.getRetainedEntries();
            if (count == 0) {
                return null;
            }

            double[] values = new double[count];
            TupleSketchIterator<DoubleSummary> it = s.iterator();
            int i = 0;
            while (it.next()) {
                values[i++] = it.getSummary().getValue();
            }
            Arrays.sort(values);

            int idx = (int) Math.ceil(percentile / 100.0 * values.length) - 1;
            idx = Math.max(0, Math.min(idx, values.length - 1));
            return values[idx];
        });
    }

    @ScalarFunction("ds_tuple_summary_stringify")
    @Description("Converts a DoubleSummary tuple sketch to a human-readable string")
    @SqlType(StandardTypes.VARCHAR)
    @SqlNullable
    public static Slice summaryStringify(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> Slices.utf8Slice(DoubleSummarySketchStateSerializer.fromSlice(sketch).toString()));
    }
}

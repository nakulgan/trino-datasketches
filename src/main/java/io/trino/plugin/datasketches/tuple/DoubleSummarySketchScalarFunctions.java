package io.trino.plugin.datasketches.tuple;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.function.Description;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import org.apache.datasketches.tuple.TupleSketch;
import org.apache.datasketches.tuple.TupleSketchIterator;
import org.apache.datasketches.tuple.adouble.DoubleSummary;
import org.apache.datasketches.tuple.adouble.DoubleSummaryDeserializer;

import java.lang.foreign.MemorySegment;

public final class DoubleSummarySketchScalarFunctions
{
    private static final DoubleSummaryDeserializer DESERIALIZER = new DoubleSummaryDeserializer();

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
        return heapify(sketch).getEstimate();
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
        TupleSketch<DoubleSummary> s = heapify(sketch);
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
        java.util.Arrays.sort(values);

        int idx = (int) Math.ceil(percentile / 100.0 * values.length) - 1;
        idx = Math.max(0, Math.min(idx, values.length - 1));
        return values[idx];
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
        return Slices.utf8Slice(heapify(sketch).toString());
    }

    private static TupleSketch<DoubleSummary> heapify(Slice sketch)
    {
        return TupleSketch.heapifySketch(MemorySegment.ofArray(sketch.getBytes()), DESERIALIZER);
    }
}

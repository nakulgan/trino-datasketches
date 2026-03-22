package io.trino.plugin.datasketches.frequencies;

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
import org.apache.datasketches.common.ArrayOfStringsSerDe;
import org.apache.datasketches.frequencies.ErrorType;
import org.apache.datasketches.frequencies.FrequentItemsSketch;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.stream.Collectors;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;

public final class FrequencySketchScalarFunctions
{
    private static final ArrayOfStringsSerDe SERDE = new ArrayOfStringsSerDe();

    private FrequencySketchScalarFunctions() {}

    @ScalarFunction("ds_freq_estimate")
    @Description("Gets the estimated frequency of an item in a frequent items sketch")
    @SqlType(StandardTypes.BIGINT)
    @SqlNullable
    public static Long freqEstimate(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType(StandardTypes.VARCHAR) Slice item)
    {
        if (sketch == null) {
            return null;
        }
        return FrequentItemsSketch.getInstance(MemorySegment.ofArray(sketch.getBytes()), SERDE)
                .getEstimate(item.toStringUtf8());
    }

    @ScalarFunction("ds_freq_lower_bound")
    @Description("Gets the lower bound estimate of an item frequency in a frequent items sketch")
    @SqlType(StandardTypes.BIGINT)
    @SqlNullable
    public static Long freqLowerBound(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType(StandardTypes.VARCHAR) Slice item)
    {
        if (sketch == null) {
            return null;
        }
        return FrequentItemsSketch.getInstance(MemorySegment.ofArray(sketch.getBytes()), SERDE)
                .getLowerBound(item.toStringUtf8());
    }

    @ScalarFunction("ds_freq_upper_bound")
    @Description("Gets the upper bound estimate of an item frequency in a frequent items sketch")
    @SqlType(StandardTypes.BIGINT)
    @SqlNullable
    public static Long freqUpperBound(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType(StandardTypes.VARCHAR) Slice item)
    {
        if (sketch == null) {
            return null;
        }
        return FrequentItemsSketch.getInstance(MemorySegment.ofArray(sketch.getBytes()), SERDE)
                .getUpperBound(item.toStringUtf8());
    }

    @ScalarFunction("ds_freq_stringify")
    @Description("Converts a frequent items sketch to a human-readable string")
    @SqlType(StandardTypes.VARCHAR)
    @SqlNullable
    public static Slice freqStringify(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        return Slices.utf8Slice(
                FrequentItemsSketch.getInstance(MemorySegment.ofArray(sketch.getBytes()), SERDE).toString());
    }

    @ScalarFunction("ds_freq_frequent_items")
    @Description("Gets the frequent items (no false positives) from a sketch as a JSON-encoded array")
    @SqlType(StandardTypes.VARCHAR)
    @SqlNullable
    public static Slice freqFrequentItems(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType(StandardTypes.VARCHAR) Slice errorTypeStr)
    {
        if (sketch == null) {
            return null;
        }
        FrequentItemsSketch<String> fis = FrequentItemsSketch.getInstance(
                MemorySegment.ofArray(sketch.getBytes()), SERDE);
        ErrorType errorType;
        try {
            errorType = ErrorType.valueOf(errorTypeStr.toStringUtf8().toUpperCase());
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT,
                    "Invalid error type: '" + errorTypeStr.toStringUtf8() + "'. Valid values: " +
                            Arrays.stream(ErrorType.values()).map(Enum::name).collect(Collectors.joining(", ")));
        }
        FrequentItemsSketch.Row<String>[] rows = fis.getFrequentItems(errorType);

        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < rows.length; i++) {
            if (i > 0) {
                sb.append(",");
            }
            sb.append("{\"item\":\"")
                    .append(escapeJson(rows[i].getItem()))
                    .append("\",\"estimate\":")
                    .append(rows[i].getEstimate())
                    .append(",\"lower_bound\":")
                    .append(rows[i].getLowerBound())
                    .append(",\"upper_bound\":")
                    .append(rows[i].getUpperBound())
                    .append("}");
        }
        sb.append("]");
        return Slices.utf8Slice(sb.toString());
    }

    private static String escapeJson(String value)
    {
        StringBuilder sb = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    }
                    else {
                        sb.append(c);
                    }
                }
            }
        }
        return sb.toString();
    }
}

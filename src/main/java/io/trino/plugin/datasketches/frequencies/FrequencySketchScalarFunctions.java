package io.trino.plugin.datasketches.frequencies;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.function.Description;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.StandardTypes;
import org.apache.datasketches.frequencies.ErrorType;
import org.apache.datasketches.frequencies.FrequentItemsSketch;

import java.util.Arrays;
import java.util.stream.Collectors;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Locale.ENGLISH;

public final class FrequencySketchScalarFunctions
{
    private static final RowType FREQUENT_ITEM_TYPE = RowType.rowType(
            field("item", VARCHAR),
            field("estimate", BIGINT),
            field("lower_bound", BIGINT),
            field("upper_bound", BIGINT));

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
        return checkInput(() -> FrequencyStringsSketchStateSerializer.fromSlice(sketch)
                .getEstimate(item.toStringUtf8()));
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
        return checkInput(() -> FrequencyStringsSketchStateSerializer.fromSlice(sketch)
                .getLowerBound(item.toStringUtf8()));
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
        return checkInput(() -> FrequencyStringsSketchStateSerializer.fromSlice(sketch)
                .getUpperBound(item.toStringUtf8()));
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
        return checkInput(() -> Slices.utf8Slice(
                FrequencyStringsSketchStateSerializer.fromSlice(sketch).toString()));
    }

    @ScalarFunction("ds_freq_frequent_items")
    @Description("Gets the frequent items of a sketch with their estimates and bounds, most frequent first")
    @SqlType("array(row(item varchar, estimate bigint, lower_bound bigint, upper_bound bigint))")
    @SqlNullable
    public static Block freqFrequentItems(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType(StandardTypes.VARCHAR) Slice errorTypeStr)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> {
            FrequentItemsSketch<String> fis = FrequencyStringsSketchStateSerializer.fromSlice(sketch);
            ErrorType errorType;
            try {
                errorType = ErrorType.valueOf(errorTypeStr.toStringUtf8().toUpperCase(ENGLISH));
            }
            catch (IllegalArgumentException e) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT,
                        "Invalid error type: '" + errorTypeStr.toStringUtf8() + "'. Valid values: " +
                                Arrays.stream(ErrorType.values()).map(Enum::name).collect(Collectors.joining(", ")));
            }
            FrequentItemsSketch.Row<String>[] rows = fis.getFrequentItems(errorType);

            RowBlockBuilder builder = FREQUENT_ITEM_TYPE.createBlockBuilder(null, rows.length);
            for (FrequentItemsSketch.Row<String> row : rows) {
                builder.buildEntry(fields -> {
                    VARCHAR.writeSlice(fields.get(0), Slices.utf8Slice(row.getItem()));
                    BIGINT.writeLong(fields.get(1), row.getEstimate());
                    BIGINT.writeLong(fields.get(2), row.getLowerBound());
                    BIGINT.writeLong(fields.get(3), row.getUpperBound());
                });
            }
            return builder.build();
        });
    }
}

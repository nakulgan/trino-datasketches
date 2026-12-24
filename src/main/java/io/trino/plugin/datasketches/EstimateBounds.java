package io.trino.plugin.datasketches;

import io.trino.spi.block.SqlRow;
import io.trino.spi.type.RowType;

import static io.trino.spi.block.RowValueBuilder.buildRowValue;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RowType.field;

/**
 * The row returned by every function that reports an estimate with error bounds
 */
public final class EstimateBounds
{
    public static final String TYPE = "row(estimate double, lower_bound double, upper_bound double)";

    private static final RowType ROW_TYPE = RowType.rowType(
            field("estimate", DOUBLE),
            field("lower_bound", DOUBLE),
            field("upper_bound", DOUBLE));

    private EstimateBounds() {}

    public static SqlRow estimateBounds(double estimate, double lowerBound, double upperBound)
    {
        return buildRowValue(ROW_TYPE, fields -> {
            DOUBLE.writeDouble(fields.get(0), estimate);
            DOUBLE.writeDouble(fields.get(1), lowerBound);
            DOUBLE.writeDouble(fields.get(2), upperBound);
        });
    }
}

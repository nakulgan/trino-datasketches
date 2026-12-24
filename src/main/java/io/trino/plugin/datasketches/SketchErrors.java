package io.trino.plugin.datasketches;

import io.trino.spi.TrinoException;

import java.util.function.Supplier;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;

public final class SketchErrors
{
    private SketchErrors() {}

    /**
     * Runs a DataSketches call that depends on user input (sketch bytes, K, ranks, ...).
     * The library reports bad input with assorted unchecked exceptions, which Trino would
     * otherwise surface as GENERIC_INTERNAL_ERROR.
     */
    public static <T> T checkInput(Supplier<T> call)
    {
        try {
            return call.get();
        }
        catch (TrinoException e) {
            throw e;
        }
        // CPC and others throw AssertionError explicitly when given bytes of another sketch type
        catch (RuntimeException | AssertionError e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid sketch or argument: " + e.getMessage(), e);
        }
    }

    public static void runChecked(Runnable call)
    {
        checkInput(() -> {
            call.run();
            return null;
        });
    }
}

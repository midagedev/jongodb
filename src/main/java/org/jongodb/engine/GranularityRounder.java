package org.jongodb.engine;

import java.util.Arrays;
import java.util.Map;

/**
 * Rounds bucket boundaries to a preferred number series for {@code $bucketAuto}. Rounding is strict in both
 * directions: a value that is itself in the series moves to its neighbour.
 */
final class GranularityRounder {
    private static final Map<String, double[]> SERIES = Map.ofEntries(
            Map.entry("R5", values(10, 16, 25, 40, 63)),
            Map.entry("R10", values(100, 125, 160, 200, 250, 315, 400, 500, 630, 800)),
            Map.entry("R20", values(100, 112, 125, 140, 160, 180, 200, 224, 250, 280, 315, 355, 400, 450, 500, 560,
                    630, 710, 800, 900)),
            Map.entry("R40", values(100, 106, 112, 118, 125, 132, 140, 150, 160, 170, 180, 190, 200, 212, 224, 236,
                    250, 265, 280, 300, 315, 355, 375, 400, 425, 450, 475, 500, 530, 560, 600, 630, 670, 710, 750,
                    800, 850, 900, 950)),
            Map.entry("R80", values(103, 109, 115, 122, 128, 136, 145, 155, 165, 175, 185, 195, 206, 218, 230, 243,
                    258, 272, 290, 307, 325, 345, 365, 387, 412, 437, 462, 487, 515, 545, 575, 615, 650, 690, 730,
                    775, 825, 875, 925, 975)),
            Map.entry("1-2-5", values(10, 20, 50)),
            Map.entry("E6", values(10, 15, 22, 33, 47, 68)),
            Map.entry("E12", values(10, 12, 15, 18, 22, 27, 33, 39, 47, 56, 68, 82)),
            Map.entry("E24", values(10, 11, 12, 13, 15, 16, 18, 20, 22, 24, 27, 30, 33, 36, 39, 43, 47, 51, 56, 62,
                    68, 75, 82, 91)),
            Map.entry("E48", logarithmic(48)),
            Map.entry("E96", logarithmic(96)),
            Map.entry("E192", logarithmic(192)));

    /** {@code null} selects powers of two. */
    private final double[] series;

    private GranularityRounder(final double[] series) {
        this.series = series;
    }

    static GranularityRounder named(final Object name) {
        if (!(name instanceof String text)) {
            throw new IllegalArgumentException("The $bucketAuto 'granularity' field must be a string");
        }
        if ("POWERSOF2".equals(text)) {
            return new GranularityRounder(null);
        }
        final double[] series = SERIES.get(text);
        if (series == null) {
            throw new IllegalArgumentException("Unknown rounding granularity '" + text + "'");
        }
        return new GranularityRounder(series);
    }

    void requireRoundable(final Object value) {
        if (!(value instanceof Number number)) {
            throw new IllegalArgumentException("$bucketAuto can specify a 'granularity' with numeric boundaries only,"
                    + " but found a value with type: " + AggregationExpressions.typeName(value));
        }
        if (BsonNumbers.isNaN(number)) {
            throw new IllegalArgumentException("$bucketAuto can specify a 'granularity' with numeric boundaries only,"
                    + " but found a NaN");
        }
        if (BsonNumbers.toDouble(number) < 0d) {
            throw new IllegalArgumentException("$bucketAuto can specify a 'granularity' with non-negative numbers only,"
                    + " but found a negative number");
        }
    }

    Number roundUp(final Object value) {
        final double number = BsonNumbers.toDouble((Number) value);
        if (number == 0d) {
            return (Number) value;
        }
        if (series == null) {
            double power = Math.pow(2d, Math.floor(Math.log(number) / Math.log(2d)));
            while (power <= number) {
                power *= 2d;
            }
            return powerOfTwo(power);
        }
        final double front = series[0];
        final double back = series[series.length - 1];
        double multiplier = 1d;
        while (number >= back * multiplier) {
            multiplier *= 10d;
        }
        double previousMinimum = front * multiplier;
        while (number < front * multiplier) {
            previousMinimum = front * multiplier;
            multiplier /= 10d;
            if (number >= back * multiplier) {
                return previousMinimum;
            }
        }
        for (final double candidate : series) {
            if (number < candidate * multiplier) {
                return candidate * multiplier;
            }
        }
        return previousMinimum;
    }

    Number roundDown(final Object value) {
        final double number = BsonNumbers.toDouble((Number) value);
        if (number == 0d) {
            return (Number) value;
        }
        if (series == null) {
            double power = Math.pow(2d, Math.ceil(Math.log(number) / Math.log(2d)));
            while (power >= number) {
                power /= 2d;
            }
            return powerOfTwo(power);
        }
        final double front = series[0];
        final double back = series[series.length - 1];
        double multiplier = 1d;
        while (number <= front * multiplier) {
            multiplier /= 10d;
        }
        double previousMaximum = back * multiplier;
        while (number > back * multiplier) {
            previousMaximum = back * multiplier;
            multiplier *= 10d;
            if (number <= front * multiplier) {
                return previousMaximum;
            }
        }
        double selected = previousMaximum;
        for (final double candidate : series) {
            if (candidate * multiplier < number) {
                selected = candidate * multiplier;
            }
        }
        return selected;
    }

    private static Number powerOfTwo(final double power) {
        if (power < 1d || power > Long.MAX_VALUE) {
            return power;
        }
        return power > Integer.MAX_VALUE ? (Number) (long) power : (Number) (int) power;
    }

    private static double[] values(final double... values) {
        return values;
    }

    private static double[] logarithmic(final int steps) {
        final double[] values = new double[steps];
        for (int index = 0; index < steps; index++) {
            values[index] = Math.rint(100d * Math.pow(10d, (double) index / steps));
        }
        // The published E192 series rounds this one entry up.
        final int irregular = Arrays.binarySearch(values, 919d);
        if (irregular >= 0) {
            values[irregular] = 920d;
        }
        return values;
    }
}

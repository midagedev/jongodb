package org.jongodb.engine;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.math.RoundingMode;
import org.bson.types.Decimal128;

/**
 * Number rules shared by expressions, accumulators, update operators and comparisons, matching the server: the
 * result takes the widest operand type (int, long, double, decimal), and a double enters decimal arithmetic rounded
 * to 15 significant digits.
 */
public final class BsonNumbers {
    private static final MathContext DOUBLE_TO_DECIMAL = new MathContext(15, RoundingMode.HALF_EVEN);

    /** What the server returns for a finite decimal divided by infinity. */
    private static final Decimal128 SMALLEST_ZERO = Decimal128.parse("0E-6176");

    private BsonNumbers() {}

    static boolean isDecimal(final Number number) {
        return number instanceof Decimal128 || number instanceof BigDecimal;
    }

    static boolean isFloating(final Number number) {
        return number instanceof Double || number instanceof Float;
    }

    static boolean isNaN(final Number number) {
        return number instanceof Decimal128 decimal ? decimal.isNaN() : Double.isNaN(number.doubleValue());
    }

    static boolean isFinite(final Number number) {
        if (number instanceof Decimal128 decimal) {
            return decimal.isFinite();
        }
        return !isFloating(number) || Double.isFinite(number.doubleValue());
    }

    /** {@code number} as a double, for any value: unlike {@link Decimal128#doubleValue()} it accepts -0. */
    static double toDouble(final Number number) {
        if (number instanceof Decimal128 decimal) {
            if (decimal.isNaN()) {
                return Double.NaN;
            }
            if (decimal.isInfinite()) {
                return decimal.isNegative() ? Double.NEGATIVE_INFINITY : Double.POSITIVE_INFINITY;
            }
            final double value = toBigDecimal(decimal).doubleValue();
            return value == 0d && decimal.isNegative() ? -0d : value;
        }
        return number.doubleValue();
    }

    /** The exact value of a finite number; decimal -0 becomes 0. */
    static BigDecimal toBigDecimal(final Number number) {
        if (number instanceof BigDecimal bigDecimal) {
            return bigDecimal;
        }
        if (number instanceof BigInteger bigInteger) {
            return new BigDecimal(bigInteger);
        }
        if (number instanceof Decimal128 decimal) {
            if (decimal.isNegative() && decimal.isFinite()) {
                // bigDecimalValue() throws for -0.
                final BigDecimal magnitude = negate(decimal).bigDecimalValue();
                return magnitude.negate();
            }
            return decimal.bigDecimalValue();
        }
        if (isFloating(number)) {
            return new BigDecimal(number.doubleValue());
        }
        return BigDecimal.valueOf(number.longValue());
    }

    static Decimal128 negate(final Decimal128 value) {
        return Decimal128.fromIEEE754BIDEncoding(value.getHigh() ^ 0x8000000000000000L, value.getLow());
    }

    /** Conversion of any number to decimal, with doubles rounded to 15 significant digits. */
    static Decimal128 toDecimal128(final Number number) {
        if (number instanceof Decimal128 decimal) {
            return decimal;
        }
        if (!isFloating(number)) {
            return decimal(toBigDecimal(number));
        }
        final double value = number.doubleValue();
        if (!Double.isFinite(value)) {
            return nonFiniteDecimal(value);
        }
        if (value == 0d) {
            return 1d / value < 0 ? Decimal128.NEGATIVE_ZERO : Decimal128.POSITIVE_ZERO;
        }
        final BigDecimal rounded = new BigDecimal(value).round(DOUBLE_TO_DECIMAL);
        return decimal(rounded.setScale(rounded.scale() + DOUBLE_TO_DECIMAL.getPrecision() - rounded.precision()));
    }

    static Decimal128 decimal(final BigDecimal value) {
        return new Decimal128(value.round(MathContext.DECIMAL128));
    }

    private static Decimal128 nonFiniteDecimal(final double value) {
        if (Double.isNaN(value)) {
            return Decimal128.NaN;
        }
        return value > 0 ? Decimal128.POSITIVE_INFINITY : Decimal128.NEGATIVE_INFINITY;
    }

    static Number add(final Number left, final Number right) {
        if (isDecimal(left) || isDecimal(right)) {
            if (!isFinite(left) || !isFinite(right)) {
                return nonFiniteDecimal(toDouble(left) + toDouble(right));
            }
            return decimal(decimalOperand(left).add(decimalOperand(right)));
        }
        if (isFloating(left) || isFloating(right)) {
            return left.doubleValue() + right.doubleValue();
        }
        return whole(left, right, wholeValue(left).add(wholeValue(right)), left.doubleValue() + right.doubleValue());
    }

    static Number subtract(final Number left, final Number right) {
        if (isDecimal(left) || isDecimal(right)) {
            if (!isFinite(left) || !isFinite(right)) {
                return nonFiniteDecimal(toDouble(left) - toDouble(right));
            }
            return decimal(decimalOperand(left).subtract(decimalOperand(right)));
        }
        if (isFloating(left) || isFloating(right)) {
            return left.doubleValue() - right.doubleValue();
        }
        return whole(
                left, right, wholeValue(left).subtract(wholeValue(right)), left.doubleValue() - right.doubleValue());
    }

    static Number multiply(final Number left, final Number right) {
        if (isDecimal(left) || isDecimal(right)) {
            final double approximate = toDouble(left) * toDouble(right);
            if (!isFinite(left) || !isFinite(right)) {
                return nonFiniteDecimal(approximate);
            }
            final Decimal128 product = decimal(decimalOperand(left).multiply(decimalOperand(right)));
            return isZero(product) && isNegative(left) != isNegative(right) ? negate(product) : product;
        }
        if (isFloating(left) || isFloating(right)) {
            return left.doubleValue() * right.doubleValue();
        }
        return whole(
                left, right, wholeValue(left).multiply(wholeValue(right)), left.doubleValue() * right.doubleValue());
    }

    /** {@code right} must not be zero. Integers divide as doubles. */
    static Number divide(final Number left, final Number right) {
        if (isDecimal(left) || isDecimal(right)) {
            if (!isFinite(right) && isFinite(left) && !isNaN(right)) {
                return isNegative(left) != isNegative(right) ? negate(SMALLEST_ZERO) : SMALLEST_ZERO;
            }
            if (!isFinite(left) || !isFinite(right)) {
                return nonFiniteDecimal(toDouble(left) / toDouble(right));
            }
            final Decimal128 quotient =
                    decimal(decimalOperand(left).divide(decimalOperand(right), MathContext.DECIMAL128));
            return isZero(quotient) && isNegative(left) != isNegative(right) ? negate(quotient) : quotient;
        }
        return left.doubleValue() / right.doubleValue();
    }

    static boolean isZero(final Number number) {
        if (number instanceof Decimal128 decimal) {
            return decimal.isFinite() && toBigDecimal(decimal).signum() == 0;
        }
        return number instanceof BigDecimal decimal ? decimal.signum() == 0 : number.doubleValue() == 0d;
    }

    private static boolean isNegative(final Number number) {
        if (number instanceof Decimal128 decimal) {
            return decimal.isNegative();
        }
        final double value = number.doubleValue();
        return value < 0 || (value == 0d && isFloating(number) && 1d / value < 0);
    }

    private static BigDecimal decimalOperand(final Number number) {
        return toBigDecimal(isFloating(number) ? toDecimal128(number) : number);
    }

    private static BigInteger wholeValue(final Number number) {
        return number instanceof BigInteger value ? value : BigInteger.valueOf(number.longValue());
    }

    // int widens to long when the result needs it; a result outside long becomes the double.
    private static Number whole(
            final Number left, final Number right, final BigInteger exact, final double approximate) {
        final boolean narrow = !(left instanceof Long || left instanceof BigInteger)
                && !(right instanceof Long || right instanceof BigInteger);
        if (narrow && exact.bitLength() < Integer.SIZE) {
            return exact.intValue();
        }
        return exact.bitLength() < Long.SIZE ? (Number) exact.longValue() : (Number) approximate;
    }

    /** Total order over numbers of any type: NaN sorts below every other number and equals itself. */
    public static int compare(final Number left, final Number right) {
        if (isInteger(left) && isInteger(right)) {
            return Long.compare(left.longValue(), right.longValue());
        }
        final boolean leftNaN = isNaN(left);
        final boolean rightNaN = isNaN(right);
        if (leftNaN || rightNaN) {
            return leftNaN == rightNaN ? 0 : leftNaN ? -1 : 1;
        }
        if ((isFloating(left) && isFloating(right)) || !isFinite(left) || !isFinite(right)) {
            final double leftDouble = toDouble(left);
            final double rightDouble = toDouble(right);
            return leftDouble < rightDouble ? -1 : leftDouble > rightDouble ? 1 : 0;
        }
        return toBigDecimal(left).compareTo(toBigDecimal(right));
    }

    /** Consistent with {@link #compare}: numbers that compare equal hash equally. */
    static int hash(final Number number) {
        if (isInteger(number)) {
            return Long.hashCode(number.longValue());
        }
        if (!isFinite(number)) {
            return Double.hashCode(toDouble(number));
        }
        final BigDecimal value = toBigDecimal(number);
        if (value.signum() == 0) {
            return 0;
        }
        final BigDecimal stripped = value.stripTrailingZeros();
        if (stripped.scale() <= 0 && stripped.precision() - stripped.scale() <= 19) {
            final BigInteger whole = stripped.toBigInteger();
            if (whole.bitLength() < Long.SIZE) {
                return Long.hashCode(whole.longValue());
            }
        }
        return stripped.hashCode();
    }

    private static boolean isInteger(final Number number) {
        return number instanceof Integer || number instanceof Long || number instanceof Short || number instanceof Byte;
    }

    /**
     * Running total for {@code $sum} and {@code $avg}. Doubles are added with a compensation term, so 0.1 + 0.2 + 0.3
     * is 0.6 here although {@code $add} of the same values gives 0.6000000000000001; the server differs the same way.
     */
    static final class Total {
        private long whole;
        private BigInteger wideWhole;
        private double high;
        private double low;
        private double plain;
        private BigDecimal decimal = BigDecimal.ZERO;
        private double nonFiniteDecimal;
        private boolean sawLong;
        private boolean sawDouble;
        private boolean sawDecimal;
        private long count;

        void add(final Number number) {
            count++;
            if (isDecimal(number)) {
                sawDecimal = true;
                if (isFinite(number)) {
                    decimal = decimal.add(toBigDecimal(number), MathContext.DECIMAL128);
                } else {
                    nonFiniteDecimal += toDouble(number);
                }
            } else if (isFloating(number)) {
                sawDouble = true;
                addDouble(number.doubleValue());
            } else {
                sawLong |= number instanceof Long || number instanceof BigInteger;
                addWhole(number);
            }
        }

        long count() {
            return count;
        }

        Number value() {
            if (sawDecimal) {
                return decimalValue();
            }
            if (sawDouble) {
                return doubleValue();
            }
            if (wideWhole != null) {
                return wideWhole.bitLength() < Long.SIZE
                        ? (Number) wideWhole.longValue()
                        : (Number) wideWhole.doubleValue();
            }
            return !sawLong && whole == (int) whole ? (Number) (int) whole : (Number) whole;
        }

        /** The mean, or {@code null} when nothing was added. */
        Number mean() {
            if (count == 0) {
                return null;
            }
            return sawDecimal ? divide(decimalValue(), count) : (Number) (doubleValue() / count);
        }

        private void addWhole(final Number number) {
            if (wideWhole == null && !(number instanceof BigInteger)) {
                final long value = number.longValue();
                final long next = whole + value;
                if (((whole ^ next) & (value ^ next)) >= 0) {
                    whole = next;
                    return;
                }
            }
            wideWhole = (wideWhole == null ? BigInteger.valueOf(whole) : wideWhole).add(wholeValue(number));
        }

        // Knuth's two-sum; the rounding error of each step goes to the low word.
        private void addDouble(final double value) {
            plain += value;
            final double sum = high + value;
            final double shadow = sum - high;
            low += (high - (sum - shadow)) + (value - shadow);
            high = sum;
        }

        private double doubleValue() {
            if (!Double.isFinite(plain)) {
                return plain;
            }
            final BigDecimal exact = new BigDecimal(wholeTotal());
            if (exact.signum() == 0) {
                return high + low;
            }
            return exact.add(new BigDecimal(high)).add(new BigDecimal(low)).doubleValue();
        }

        private Decimal128 decimalValue() {
            final double special = nonFiniteDecimal + (Double.isFinite(plain) ? 0d : plain);
            if (special != 0d) {
                return BsonNumbers.nonFiniteDecimal(special);
            }
            BigDecimal total = decimal.add(new BigDecimal(wholeTotal()), MathContext.DECIMAL128);
            if (sawDouble) {
                total = total.add(new BigDecimal(high).round(MathContext.DECIMAL128), MathContext.DECIMAL128)
                        .add(new BigDecimal(low).round(MathContext.DECIMAL128), MathContext.DECIMAL128);
            }
            return decimal(total);
        }

        private BigInteger wholeTotal() {
            return wideWhole == null ? BigInteger.valueOf(whole) : wideWhole;
        }
    }
}

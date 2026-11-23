package com.streamaml.features;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;

/**
 * Pure feature arithmetic, no Flink types. Every rule is spec.yaml's; the null rules are the
 * oracle's (features/reference.py, features/tx_features.py): a ratio or average is null (Java
 * {@code null}) when its denominator is 0, counts and sums are 0 for an empty window.
 */
public final class FeatureMath {

    public static final List<String> CURRENCIES = List.of(
            "USD", "EUR", "GBP", "CHF", "JPY", "CNY", "INR", "CAD", "AUD", "MXN", "BRL", "RUB", "SAR", "ILS", "BTC");
    public static final List<String> PAYMENT_FORMATS =
            List.of("ACH", "BITCOIN", "CASH", "CHEQUE", "CREDIT_CARD", "REINVESTMENT", "WIRE");

    private static final long HOUR_MS = 3_600_000L;
    private static final long DAY_MS = 86_400_000L;
    private static final long MINUTE_MS = 60_000L;
    /** Largest magnitude a long can have and still convert to a double without rounding. */
    private static final long EXACT_IN_DOUBLE = 1L << 53;

    private FeatureMath() {}

    /**
     * One IEEE division of two int64 values (spec D40). Both must be exactly representable as a double
     * (|x| <= 2^53), otherwise the conversion would round before the division and differ from the
     * oracle's exact int / int; that cannot happen with cent sums below 9e13 USD, and failing loudly
     * is better than a silent mismatch.
     */
    public static double divide(long numerator, long denominator) {
        if (Math.abs(numerator) > EXACT_IN_DOUBLE || Math.abs(denominator) > EXACT_IN_DOUBLE) {
            throw new ArithmeticException(
                    "operand above 2^53: " + numerator + " / " + denominator + " would not divide exactly");
        }
        return (double) numerator / (double) denominator;
    }

    /** {@code numerator / denominator}, null if the denominator is 0 (pass_through_ratio, shares). */
    public static Double ratioOrNull(long numerator, long denominator) {
        return denominator == 0 ? null : divide(numerator, denominator);
    }

    /** avg_hold_minutes: total_ms / (count * 60000), null if count == 0 (D40: one division). */
    public static Double avgHoldMinutes(long totalHoldMs, long count) {
        return count == 0 ? null : divide(totalHoldMs, Math.multiplyExact(count, MINUTE_MS));
    }

    /**
     * s_amount_vs_out_avg_72h: amount / (sum / count): int sum / int count first (a double), then amount
     * over that double. Null when the window is empty OR the sum is 0 (both give the same null, D41).
     */
    public static Double amountVsAverage(long amount, long sum, long count) {
        if (count == 0 || sum == 0) {
            return null;
        }
        double average = divide(sum, count);
        return (double) amount / average;
    }

    /**
     * log10_amount_paid_usd (D42): x = log10(1 + cents / 100.0) as a double; the EXACT decimal expansion
     * of x rounded to 6 places, ROUND_HALF_EVEN; then the nearest double of that decimal by correctly
     * rounded parsing (not the shortest-repr string: Java's Double.toString is not always shortest).
     */
    public static double log10AmountPaidUsd(long amountPaidUsdCents) {
        double x = Math.log10(1 + amountPaidUsdCents / 100.0);
        BigDecimal rounded = new BigDecimal(x).setScale(6, RoundingMode.HALF_EVEN);
        return Double.parseDouble(rounded.toPlainString());
    }

    public static int isCrossCurrency(String paymentCurrency, String receivingCurrency) {
        return paymentCurrency.equals(receivingCurrency) ? 0 : 1;
    }

    public static int paymentFormatCode(String paymentFormat) {
        return code(PAYMENT_FORMATS, paymentFormat, "payment_format");
    }

    public static int currencyCode(String currency) {
        return code(CURRENCIES, currency, "currency");
    }

    /** UTC hour of the event time, 0..23, integer arithmetic only. */
    public static int hourOfDay(long eventTsMs) {
        return (int) Math.floorMod(Math.floorDiv(eventTsMs, HOUR_MS), 24L);
    }

    /** UTC weekday, Monday = 0 (1970-01-01 was a Thursday). */
    public static int dayOfWeek(long eventTsMs) {
        return (int) Math.floorMod(Math.floorDiv(eventTsMs, DAY_MS) + 3L, 7L);
    }

    /** {@code <bank_id>:<account_id>} to the bank id (a ':' in a bank code is rejected upstream, D53). */
    public static String bankOf(String accountKey) {
        int colon = accountKey.indexOf(':');
        return colon < 0 ? accountKey : accountKey.substring(0, colon);
    }

    public static int sameBank(String senderKey, String receiverKey) {
        return bankOf(senderKey).equals(bankOf(receiverKey)) ? 1 : 0;
    }

    public static int selfTransfer(String senderKey, String receiverKey) {
        return senderKey.equals(receiverKey) ? 1 : 0;
    }

    /** The nine tx features in vector order (spec.yaml tx_features) as doubles. */
    public static double[] txFeatures(
            long eventTsMs,
            long amountPaidUsdCents,
            String paymentCurrency,
            String receivingCurrency,
            String paymentFormat,
            String senderKey,
            String receiverKey) {
        return new double[] {
            log10AmountPaidUsd(amountPaidUsdCents),
            isCrossCurrency(paymentCurrency, receivingCurrency),
            paymentFormatCode(paymentFormat),
            currencyCode(paymentCurrency),
            currencyCode(receivingCurrency),
            hourOfDay(eventTsMs),
            dayOfWeek(eventTsMs),
            sameBank(senderKey, receiverKey),
            selfTransfer(senderKey, receiverKey)
        };
    }

    private static int code(List<String> vocabulary, String value, String what) {
        int i = vocabulary.indexOf(value);
        if (i < 0) {
            throw new IllegalArgumentException("unknown " + what + " '" + value + "': not in the spec vocabulary");
        }
        return i;
    }
}

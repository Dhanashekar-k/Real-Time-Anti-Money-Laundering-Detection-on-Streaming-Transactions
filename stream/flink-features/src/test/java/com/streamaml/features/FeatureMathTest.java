package com.streamaml.features;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Pure arithmetic against the Python oracle. The log10 / hour / weekday expectations were produced by
 * running features.tx_features (the oracle) at the time of writing; they are not recomputed here.
 */
class FeatureMathTest {

    // cents, expected log10_amount_paid_usd from features/tx_features.py (D42)
    @ParameterizedTest
    @CsvSource({
        "0, 0.0", "1, 0.004321", "2, 0.0086", "5, 0.021189", "99, 0.298853", "100, 0.30103",
        "101, 0.303196", "999, 1.040998", "12345, 2.094995", "50000, 2.699838", "100000, 3.000434",
        "1000000, 4.000043", "123456789, 6.091515", "99999999999, 9.0", "100000000000000, 12.0"
    })
    void log10MatchesTheOracleBitForBit(long cents, double expected) {
        assertEquals(Double.doubleToLongBits(expected), Double.doubleToLongBits(FeatureMath.log10AmountPaidUsd(cents)));
    }

    // event_ts_ms, hour_of_day, day_of_week (Monday = 0) from the oracle
    @ParameterizedTest
    @CsvSource({
        "0, 0, 3", "1662033600000, 12, 3", "1662034200000, 12, 3", "1661990400000, 0, 3",
        "1662940860000, 0, 0", "86399999, 23, 3", "1663517880000, 16, 6"
    })
    void hourAndWeekdayAreIntegerArithmeticOnUtc(long ts, int hour, int weekday) {
        assertEquals(hour, FeatureMath.hourOfDay(ts));
        assertEquals(weekday, FeatureMath.dayOfWeek(ts));
    }

    @Test
    void aNegativeTimestampUsesFloorSemanticsLikePython() {
        // Python: (-1 // 3600000) % 24 == 23 ; (-1 // 86400000 + 3) % 7 == 2
        assertEquals(23, FeatureMath.hourOfDay(-1));
        assertEquals(2, FeatureMath.dayOfWeek(-1));
    }

    @Test
    void ratiosAreNullWhenTheDenominatorIsZero() {
        assertNull(FeatureMath.ratioOrNull(5, 0));
        assertEquals(0.5, FeatureMath.ratioOrNull(1, 2));
        assertEquals(0.0, FeatureMath.ratioOrNull(0, 7));
    }

    @Test
    void averageHoldIsOneDivisionOfTwoInt64Values() {
        assertNull(FeatureMath.avgHoldMinutes(123, 0));
        // 90 000 ms over 1 entry = 1.5 minutes
        assertEquals(1.5, FeatureMath.avgHoldMinutes(90_000, 1));
        // fractional minutes: 1 ms over 3 entries = 1 / 180000, a single division
        assertEquals(1.0 / 180000.0, FeatureMath.avgHoldMinutes(1, 3));
    }

    @Test
    void amountVsAverageIsNullForAnEmptyWindowAndForAZeroAverage() {
        assertNull(FeatureMath.amountVsAverage(500, 0, 0)); // empty window
        assertNull(FeatureMath.amountVsAverage(500, 0, 4)); // zero average (D41)
        // average = 300 / 2 = 150.0, then 450 / 150.0
        assertEquals(3.0, FeatureMath.amountVsAverage(450, 300, 2));
        // evaluated as amount / (sum / count), not amount * count / sum
        assertEquals(100.0 / (10.0 / 3.0), FeatureMath.amountVsAverage(100, 10, 3));
    }

    @Test
    void anOperandAbove2Pow53IsRefusedInsteadOfRoundedSilently() {
        assertThrows(ArithmeticException.class, () -> FeatureMath.divide((1L << 53) + 1, 3));
        assertEquals(1.0, FeatureMath.divide(1L << 53, 1L << 53));
    }

    @Test
    void vocabularyCodesFollowTheSpecOrderAndRejectUnknownValues() {
        assertEquals(0, FeatureMath.currencyCode("USD"));
        assertEquals(14, FeatureMath.currencyCode("BTC"));
        assertEquals(0, FeatureMath.paymentFormatCode("ACH"));
        assertEquals(6, FeatureMath.paymentFormatCode("WIRE"));
        assertThrows(IllegalArgumentException.class, () -> FeatureMath.currencyCode("XXX"));
        assertThrows(IllegalArgumentException.class, () -> FeatureMath.paymentFormatCode("HAWALA"));
    }

    @Test
    void bankAndSelfTransferComeFromTheKeys() {
        assertEquals("070", FeatureMath.bankOf("070:ABC"));
        assertEquals(1, FeatureMath.sameBank("070:A", "070:B"));
        assertEquals(0, FeatureMath.sameBank("070:A", "001:A"));
        assertEquals(1, FeatureMath.selfTransfer("070:A", "070:A"));
        assertEquals(0, FeatureMath.selfTransfer("070:A", "001:A"));
    }

    @Test
    void txFeaturesAreInSpecOrder() {
        double[] f = FeatureMath.txFeatures(1662033600000L, 12345, "EUR", "USD", "WIRE", "070:A", "001:B");
        assertArrayEquals(new double[] {2.094995, 1, 6, 1, 0, 12, 3, 0, 0}, f, 0.0);
    }
}

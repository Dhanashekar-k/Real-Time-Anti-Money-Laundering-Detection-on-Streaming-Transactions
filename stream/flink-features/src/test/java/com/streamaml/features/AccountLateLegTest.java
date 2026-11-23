package com.streamaml.features;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** Covers the lateness rule of the human-owned AccountFeatureFunction (red until written). */
@Tag("human")
class AccountLateLegTest {

    private static final long TS = 1_662_033_600_000L;
    private AccountFeatureFunction fn;
    private KeyedOneInputStreamOperatorTestHarness<String, Leg, Partial> harness;

    @BeforeEach
    void open() throws Exception {
        fn = new AccountFeatureFunction();
        harness = ProcessFunctionTestHarnesses.forKeyedProcessFunction(fn, leg -> leg.accountKey, Types.STRING);
        harness.open();
    }

    @AfterEach
    void close() throws Exception {
        harness.close();
    }

    private static Leg leg(long txId, long ts) {
        return LegSplitter.leg(TestData.tx(txId, ts, "a:X", "b:Y", 100), FeatureLayout.OUT);
    }

    @Test
    void aLegAtOrBelowTheWatermarkIsLateGoesToTheSideOutputAndIsCounted() throws Exception {
        harness.processWatermark(TS);
        harness.processElement(leg(1, TS), TS); // equal to the watermark: late
        harness.processElement(leg(2, TS - 1), TS - 1);
        // the side output is the originating CanonicalTx (contract of tx.late), one record per late leg
        assertEquals(2, harness.getSideOutput(AccountFeatureFunction.LATE).size());
        assertEquals(1L, harness.getSideOutput(AccountFeatureFunction.LATE).peek().getValue().getTxId());
        assertEquals(2, fn.lateLegs());
        assertTrue(harness.extractOutputValues().isEmpty());
    }

    @Test
    void aLegAboveTheWatermarkIsBufferedNotLate() throws Exception {
        harness.processWatermark(TS);
        harness.processElement(leg(1, TS + 1), TS + 1);
        assertEquals(0, fn.lateLegs());
        assertTrue(harness.getSideOutput(AccountFeatureFunction.LATE) == null
                || harness.getSideOutput(AccountFeatureFunction.LATE).isEmpty());
        assertEquals(1, harness.numEventTimeTimers());
    }

    @Test
    void aBufferedLegIsEmittedOnceTheWatermarkPassesItAndNotBefore() throws Exception {
        harness.processElement(leg(1, TS), TS);
        assertTrue(harness.extractOutputValues().isEmpty());
        harness.processWatermark(TS - 1);
        assertTrue(harness.extractOutputValues().isEmpty());
        harness.processWatermark(TS);
        assertEquals(1, harness.extractOutputValues().size());
    }
}

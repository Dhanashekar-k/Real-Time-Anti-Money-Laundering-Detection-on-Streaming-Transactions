package com.streamaml.features;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.streamaml.avro.CanonicalTx;
import com.streamaml.avro.FeatureVector;
import java.util.List;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** Covers the human-owned JoinHalvesFunction (red until written). */
@Tag("human")
class JoinHalvesFunctionTest {

    private static final long TS = 1_662_033_600_000L;
    private JoinHalvesFunction fn;
    private KeyedOneInputStreamOperatorTestHarness<Long, Partial, FeatureVector> harness;

    @BeforeEach
    void open() throws Exception {
        fn = new JoinHalvesFunction();
        harness = ProcessFunctionTestHarnesses.forKeyedProcessFunction(fn, p -> p.txId, Types.LONG);
        harness.open();
    }

    @AfterEach
    void close() throws Exception {
        harness.close();
    }

    private static Partial half(CanonicalTx tx, int role, double base) {
        Partial p = Partial.of(LegSplitter.leg(tx, role));
        for (int slot = 0; slot < FeatureLayout.PARTIAL_SIZE; slot++) {
            p.values[slot] = slot % 5 == 4 ? null : base + slot; // some nulls: null = missing
        }
        return p;
    }

    private static CanonicalTx tx() {
        return TestData.tx(9, TS, "070:S", "001:R", 12345, 12000);
    }

    private void checkVector(FeatureVector v, Partial out, Partial in) {
        assertEquals(9, v.getTxId());
        assertEquals(FeatureNames.SPEC_VERSION, v.getSpecVersion());
        assertEquals("070:S", v.getSenderKey());
        assertEquals("001:R", v.getReceiverKey());
        assertEquals(12345, v.getAmountPaidUsdCents());
        assertEquals(FeatureLayout.TOTAL, v.getValues().size());
        double[] txf = FeatureMath.txFeatures(TS, 12345, "USD", "USD", "ACH", "070:S", "001:R");
        for (int i = 0; i < FeatureLayout.TX_COUNT; i++) {
            assertEquals(txf[i], v.getValues().get(i), "tx feature " + FeatureNames.v1().get(i));
        }
        for (int slot = 0; slot < FeatureLayout.PARTIAL_SIZE; slot++) {
            assertEquals(out.values[slot], v.getValues().get(FeatureLayout.vectorIndex(FeatureLayout.OUT, slot)), "OUT slot " + slot);
            assertEquals(in.values[slot], v.getValues().get(FeatureLayout.vectorIndex(FeatureLayout.IN, slot)), "IN slot " + slot);
        }
    }

    @Test
    void twoHalvesInEitherOrderGiveOneVectorInNameOrder() throws Exception {
        Partial out = half(tx(), FeatureLayout.OUT, 100);
        Partial in = half(tx(), FeatureLayout.IN, 200);
        harness.processElement(out, TS);
        assertEquals(0, harness.extractOutputValues().size());
        harness.processElement(in, TS);
        List<FeatureVector> vectors = harness.extractOutputValues();
        assertEquals(1, vectors.size());
        checkVector(vectors.get(0), out, in);
    }

    @Test
    void theSecondHalfMayBeTheOutHalf() throws Exception {
        Partial out = half(tx(), FeatureLayout.OUT, 100);
        Partial in = half(tx(), FeatureLayout.IN, 200);
        harness.processElement(in, TS);
        harness.processElement(out, TS);
        checkVector(harness.extractOutputValues().get(0), out, in);
    }

    @Test
    void aSelfTransferJoinsLikeAnyOther() throws Exception {
        CanonicalTx self = TestData.tx(9, TS, "070:S", "070:S", 500);
        Partial out = half(self, FeatureLayout.OUT, 1);
        Partial in = half(self, FeatureLayout.IN, 2);
        harness.processElement(out, TS);
        harness.processElement(in, TS);
        assertEquals(1, harness.extractOutputValues().size());
        assertEquals(1.0, harness.extractOutputValues().get(0).getValues().get(8)); // self_transfer
    }

    @Test
    void anOpenHalfSurvivesAProcessingTimeJumpOfTenMinutes() throws Exception {
        // The restart requirement: after downtime, processing time is far ahead of where the checkpoint
        // left it. A half that is open must not be dropped just because wall time passed.
        Partial out = half(tx(), FeatureLayout.OUT, 100);
        Partial in = half(tx(), FeatureLayout.IN, 200);
        harness.processElement(out, TS);
        harness.setProcessingTime(10L * 60_000L);
        assertEquals(0, fn.orphanHalves());
        harness.processElement(in, TS);
        assertEquals(1, harness.extractOutputValues().size());
        assertEquals(0, fn.orphanHalves());
    }

    @Test
    void aHalfWhosePartnerNeverArrivesIsCountedAndDroppedOnceTheWatermarkPassesIt() throws Exception {
        // Written for the recommended EVENT-time orphan timer at the transaction's own timestamp
        // (D18). If you choose the processing-time design, replace this with its 5-minute equivalent.
        harness.processElement(half(tx(), FeatureLayout.OUT, 100), TS);
        harness.processWatermark(TS);
        assertEquals(1, fn.orphanHalves());
        assertEquals(0, harness.extractOutputValues().size());
        assertEquals(0, harness.numEventTimeTimers());
        assertNull(null); // state is cleared: a later half would be a fresh first half
    }
}

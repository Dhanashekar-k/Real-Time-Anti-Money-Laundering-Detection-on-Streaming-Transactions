package com.streamaml.features;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.streamaml.avro.CanonicalTx;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** Covers the human-owned DedupeFunction (red until written; see pom `excludedGroups`). */
@Tag("human")
class DedupeFunctionTest {

    private static final long TS = 1_662_033_600_000L;
    private DedupeFunction fn;
    private KeyedOneInputStreamOperatorTestHarness<Long, CanonicalTx, CanonicalTx> harness;

    @BeforeEach
    void open() throws Exception {
        fn = new DedupeFunction();
        harness = ProcessFunctionTestHarnesses.forKeyedProcessFunction(fn, CanonicalTx::getTxId, Types.LONG);
        harness.open();
    }

    @AfterEach
    void close() throws Exception {
        harness.close();
    }

    private void send(CanonicalTx tx) throws Exception {
        harness.processElement(tx, tx.getEventTsMs());
    }

    @Test
    void aRepeatedTxIdIsDroppedAndCounted() throws Exception {
        CanonicalTx tx = TestData.tx(1, TS, "a:X", "b:Y", 100);
        send(tx);
        send(tx);
        send(tx);
        assertEquals(1, harness.extractOutputValues().size());
        assertEquals(2, fn.duplicatesDropped());
    }

    @Test
    void differentTxIdsAreAllEmitted() throws Exception {
        send(TestData.tx(1, TS, "a:X", "b:Y", 100));
        send(TestData.tx(2, TS, "a:X", "b:Y", 100));
        assertEquals(2, harness.extractOutputValues().size());
        assertEquals(0, fn.duplicatesDropped());
    }

    @Test
    void theMemoryIsClearedByAnEventTimeTimer48HoursLater() throws Exception {
        send(TestData.tx(1, TS, "a:X", "b:Y", 100));
        assertEquals(1, harness.numEventTimeTimers());
        harness.processWatermark(TS + DedupeFunction.RETENTION_MS - 1);
        send(TestData.tx(1, TS, "a:X", "b:Y", 100)); // still remembered
        assertEquals(1, harness.extractOutputValues().size());
        harness.processWatermark(TS + DedupeFunction.RETENTION_MS);
        assertEquals(0, harness.numEventTimeTimers());
        send(TestData.tx(1, TS + DedupeFunction.RETENTION_MS + 1, "a:X", "b:Y", 100)); // forgotten
        assertEquals(2, harness.extractOutputValues().size());
    }

    @Test
    void processingTimeAdvancingDoesNotForgetATxId() throws Exception {
        // D15: at replay speed 48 h of event time is about a minute of wall time; wall time must not matter.
        send(TestData.tx(1, TS, "a:X", "b:Y", 100));
        harness.setProcessingTime(10L * 24 * 3_600_000L);
        send(TestData.tx(1, TS, "a:X", "b:Y", 100));
        assertEquals(1, harness.extractOutputValues().size());
        assertEquals(1, fn.duplicatesDropped());
    }
}

package com.streamaml.features;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.streamaml.avro.CanonicalTx;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;

class LegSplitterTest {

    private static List<Leg> split(CanonicalTx tx) {
        List<Leg> legs = new ArrayList<>();
        new LegSplitter().flatMap(tx, new Collector<>() {
            @Override
            public void collect(Leg record) {
                legs.add(record);
            }

            @Override
            public void close() {}
        });
        return legs;
    }

    @Test
    void aTransactionGivesAnOutLegOnTheSenderThenAnInLegOnTheReceiver() {
        CanonicalTx tx = TestData.tx(7, 1662033600000L, "070:S", "001:R", 1000, 900);
        List<Leg> legs = split(tx);
        assertEquals(2, legs.size());
        Leg out = legs.get(0);
        Leg in = legs.get(1);
        assertEquals(FeatureLayout.OUT, out.direction);
        assertEquals("070:S", out.accountKey);
        assertEquals("001:R", out.counterpartyKey);
        assertEquals(1000, out.amountUsdCents); // the OUT leg carries the amount PAID
        assertEquals(FeatureLayout.IN, in.direction);
        assertEquals("001:R", in.accountKey);
        assertEquals("070:S", in.counterpartyKey);
        assertEquals(900, in.amountUsdCents); // the IN leg carries the amount RECEIVED
        for (Leg leg : legs) {
            assertEquals(7, leg.txId);
            assertEquals(1662033600000L, leg.eventTsMs);
            assertEquals("070:S", leg.senderKey);
            assertEquals("001:R", leg.receiverKey);
            assertEquals(1000, leg.amountPaidUsdCents);
            assertEquals("A", leg.bankId);
            assertEquals(1_700_000_000_000L, leg.connectorTsMs);
            assertNull(leg.replayEmitTsMs);
        }
    }

    @Test
    void aSelfTransferGivesTwoLegsOnTheSameAccountOutFirst() {
        List<Leg> legs = split(TestData.tx(2, 5, "001:A", "001:A", 500));
        assertEquals("001:A", legs.get(0).accountKey);
        assertEquals("001:A", legs.get(1).accountKey);
        assertEquals(FeatureLayout.OUT, legs.get(0).direction);
        assertEquals(FeatureLayout.IN, legs.get(1).direction);
    }

    @Test
    void bothLegsCarryTheOriginatingTransactionForTxLate() {
        CanonicalTx tx = TestData.tx(7, 1662033600000L, "070:S", "001:R", 1000, 900);
        for (Leg leg : split(tx)) {
            assertEquals(tx, leg.tx); // the whole record, so a late leg can be written as a CanonicalTx
        }
    }

    @Test
    void thePartialDoesNotCarryTheTransaction() {
        Leg leg = split(TestData.tx(7, 1662033600000L, "070:S", "001:R", 1000, 900)).get(0);
        for (java.lang.reflect.Field f : Partial.class.getFields()) {
            assertFalse(f.getType().equals(CanonicalTx.class), "Partial must not hold a CanonicalTx: " + f.getName());
        }
        assertEquals(FeatureLayout.PARTIAL_SIZE, Partial.of(leg).values.length);
    }

    @Test
    void theReplayEmitTimeIsCarriedWhenPresent() {
        CanonicalTx tx = CanonicalTx.newBuilder(TestData.tx(1, 1, "a:X", "b:Y", 1)).setReplayEmitTsMs(123L).build();
        assertEquals(123L, split(tx).get(0).replayEmitTsMs);
    }
}

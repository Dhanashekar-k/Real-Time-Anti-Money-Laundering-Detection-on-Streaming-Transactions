package com.streamaml.features;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.PojoTypeInfo;
import org.apache.flink.api.java.typeutils.runtime.PojoSerializer;
import org.junit.jupiter.api.Test;

/**
 * What the golden scenarios do not reach in AccountLog: the 1 h and 24 h distinct counterparties derived from
 * the single 72 h table, the 24 h window of {@code hasCounterpartyWithin}, and the Flink POJO typing.
 */
class AccountLogTest {

    private static final long H = 3_600_000L;
    private static final int OUT = FeatureLayout.OUT;
    private static final int IN = FeatureLayout.IN;

    private static void append(AccountLog log, long tx, long ts, int dir, String cp) {
        log.evictTo(ts);
        log.append(tx, ts, dir, cp, 100, 0, 0, 0, false);
    }

    @Test
    void distinctCountsOfTheSmallWindowsAreDerivedFromTheNewestEntryOfEachCounterparty() {
        AccountLog log = new AccountLog();
        append(log, 1, 0, OUT, "X");
        append(log, 2, 0, OUT, "Y");
        append(log, 3, 23 * H, OUT, "X"); // X is already inside the 24 h window, but not inside the 1 h one
        assertEquals(1, log.distinctCounterparties(AccountLog.W1H, OUT));
        assertEquals(2, log.distinctCounterparties(AccountLog.W24H, OUT));
        assertEquals(2, log.distinctCounterparties(AccountLog.W72H, OUT));

        log.evictTo(25 * H); // both entries at 0 leave the 24 h window; X stays through its newer entry
        assertEquals(0, log.distinctCounterparties(AccountLog.W1H, OUT));
        assertEquals(1, log.distinctCounterparties(AccountLog.W24H, OUT));
        assertEquals(2, log.distinctCounterparties(AccountLog.W72H, OUT));
        assertTrue(log.hasCounterpartyWithin(OUT, "X", AccountLog.W24H, 25 * H));
        assertFalse(log.hasCounterpartyWithin(OUT, "Y", AccountLog.W24H, 25 * H));
        assertTrue(log.hasCounterparty(OUT, "Y")); // still inside 72 h

        log.evictTo(73 * H); // 72 h passes the entry at 23 h only after 95 h: X and Y at 0 are gone, X@23h stays
        assertEquals(1, log.distinctCounterparties(AccountLog.W72H, OUT));
        assertFalse(log.hasCounterparty(OUT, "Y"));
        assertTrue(log.hasCounterparty(OUT, "X"));
    }

    @Test
    void directionsAndSelfTransfersAreKeptApart() {
        AccountLog log = new AccountLog();
        append(log, 1, 0, OUT, "X");
        append(log, 2, 0, IN, "X");
        log.evictTo(0);
        log.append(3, 0, OUT, "me", 100, 0, 0, 0, true); // self-transfer entries are in no counterparty table
        assertEquals(1, log.distinctCounterparties(AccountLog.W72H, OUT));
        assertEquals(1, log.distinctCounterparties(AccountLog.W72H, IN));
        assertFalse(log.hasCounterparty(OUT, "me"));
        assertEquals(2, log.count(AccountLog.W72H, OUT)); // ... but they count as entries
    }

    @Test
    void theHoldOfAnOutEntryComesFromTheLastInEvenAfterItWasEvicted() {
        AccountLog log = new AccountLog();
        append(log, 1, 0, IN, "X");
        append(log, 2, 100 * H, OUT, "Y"); // the IN entry left every window long ago
        assertEquals(100 * H, log.holdTotalMs(AccountLog.W72H));
        assertEquals(1, log.holdCount(AccountLog.W72H));
        log.evictTo(200 * H);
        assertEquals(0, log.holdCount(AccountLog.W72H));
        assertEquals(0, log.holdTotalMs(AccountLog.W72H));
        assertEquals(0L, log.firstSeenTs);
        assertEquals(0L, log.lastInTs);
    }

    @Test
    void clearWindowsKeepsFirstSeenAndLastIn() {
        AccountLog log = new AccountLog();
        append(log, 1, 5, IN, "X");
        append(log, 2, 9, OUT, "Y");
        log.clearWindows();
        assertEquals(0, log.count(AccountLog.W72H, OUT) + log.count(AccountLog.W72H, IN));
        assertEquals(0, log.distinctCounterparties(AccountLog.W72H, OUT));
        assertEquals(5L, log.firstSeenTs);
        assertEquals(5L, log.lastInTs);
        assertFalse(log.neverSeen());
    }

    @Test
    void isAFlinkPojoWithoutKryoFields() {
        TypeInformation<AccountLog> info = TypeInformation.of(AccountLog.class);
        assertTrue(info instanceof PojoTypeInfo, "AccountLog must be a Flink POJO, got " + info);
        PojoTypeInfo<AccountLog> pojo = (PojoTypeInfo<AccountLog>) info;
        for (int i = 0; i < pojo.getArity(); i++) {
            assertFalse(
                    pojo.getTypeAt(i).toString().startsWith("GenericType"),
                    pojo.getFieldNames()[i] + " would be copied by Kryo: " + pojo.getTypeAt(i));
        }
        assertTrue(info.createSerializer(new ExecutionConfig().getSerializerConfig()) instanceof PojoSerializer);
    }
}

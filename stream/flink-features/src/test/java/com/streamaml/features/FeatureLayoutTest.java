package com.streamaml.features;

import static com.streamaml.features.FeatureLayout.ACCOUNT_BLOCK;
import static com.streamaml.features.FeatureLayout.IN;
import static com.streamaml.features.FeatureLayout.OUT;
import static com.streamaml.features.FeatureLayout.PARTIAL_SIZE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** The partial-to-vector contract between AccountFeatureFunction and JoinHalvesFunction. */
class FeatureLayoutTest {

    @Test
    void theFirstNineAreTheTxFeatures() {
        assertEquals(
                List.of(
                        "log10_amount_paid_usd", "is_cross_currency", "payment_format_code",
                        "payment_currency_code", "receiving_currency_code", "hour_of_day", "day_of_week",
                        "same_bank", "self_transfer"),
                FeatureNames.v1().subList(0, FeatureLayout.TX_COUNT));
    }

    @Test
    void theTwoAccountBlocksHaveTheSameNamesWithTheirRolePrefix() {
        for (int slot = 0; slot < ACCOUNT_BLOCK; slot++) {
            String s = FeatureLayout.name(OUT, slot);
            String r = FeatureLayout.name(IN, slot);
            assertTrue(s.startsWith("s_"), s);
            assertTrue(r.startsWith("r_"), r);
            assertEquals(s.substring(2), r.substring(2), "slot " + slot);
        }
    }

    @Test
    void theRelationalSlotsAreTheRolesOwnFeatures() {
        assertEquals("s_new_counterparty_72h", FeatureLayout.name(OUT, 36));
        assertEquals("s_amount_vs_out_avg_72h", FeatureLayout.name(OUT, 37));
        assertEquals("r_new_counterparty_72h", FeatureLayout.name(IN, 36));
        assertEquals("r_returned_funds_24h", FeatureLayout.name(IN, 37));
    }

    @Test
    void everyAccountAndRelationalIndexIsCoveredExactlyOnceByTheTwoRoles() {
        Set<Integer> seen = new HashSet<>();
        for (int role : new int[] {OUT, IN}) {
            for (int slot = 0; slot < PARTIAL_SIZE; slot++) {
                assertTrue(seen.add(FeatureLayout.vectorIndex(role, slot)), "role " + role + " slot " + slot);
            }
        }
        assertEquals(76, seen.size()); // 85 - 9 tx features
        for (int i = FeatureLayout.TX_COUNT; i < FeatureLayout.TOTAL; i++) {
            assertTrue(seen.contains(i), "vector index " + i + " is written by no partial");
        }
    }

    @Test
    void theSkeletonSlotsAreTheOneHourCounts() {
        assertEquals("s_out_count_1h", FeatureLayout.name(OUT, 0));
        assertEquals("s_in_count_1h", FeatureLayout.name(OUT, 3)); // grouped by feature, then window
        assertEquals("r_out_count_1h", FeatureLayout.name(IN, 0));
        assertEquals("r_in_count_1h", FeatureLayout.name(IN, 3));
    }

    @Test
    void slotOfFindsOnlyTheRolesOwnNames() {
        assertEquals(0, FeatureLayout.slotOf(OUT, "s_out_count_1h"));
        assertEquals(-1, FeatureLayout.slotOf(IN, "s_out_count_1h"));
        assertEquals(37, FeatureLayout.slotOf(IN, "r_returned_funds_24h"));
        assertEquals(-1, FeatureLayout.slotOf(OUT, "log10_amount_paid_usd"));
    }

    @Test
    void badArgumentsAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> FeatureLayout.vectorIndex(2, 0));
        assertThrows(IllegalArgumentException.class, () -> FeatureLayout.vectorIndex(OUT, PARTIAL_SIZE));
        assertThrows(IllegalArgumentException.class, () -> FeatureLayout.vectorIndex(OUT, -1));
    }
}

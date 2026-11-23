package com.streamaml.features;

import static org.junit.jupiter.api.Assertions.assertFalse;

import com.streamaml.avro.CanonicalTx;
import com.streamaml.avro.FeatureVector;
import java.lang.reflect.Field;
import java.util.List;
import java.util.Locale;
import org.junit.jupiter.api.Test;

/** CLAUDE.md rule 2: no label, pattern or split field reaches a record the job reads, holds or writes. */
class NoLabelsTest {

    private static final List<String> FORBIDDEN = List.of("is_laundering", "pattern", "attempt", "split", "launder", "label");

    private static void assertClean(Class<?> type) {
        for (Field f : type.getDeclaredFields()) {
            String name = f.getName().toLowerCase(Locale.ROOT);
            for (String bad : FORBIDDEN) {
                assertFalse(name.contains(bad), type.getSimpleName() + "." + f.getName() + " looks like a label field");
            }
        }
    }

    @Test
    void noRecordTypeHasALabelLikeField() {
        assertClean(Leg.class);
        assertClean(Partial.class);
        assertClean(CanonicalTx.class);
        assertClean(FeatureVector.class);
    }

    @Test
    void noFeatureNameIsALabel() {
        for (String name : FeatureNames.v1()) {
            for (String bad : FORBIDDEN) {
                assertFalse(name.toLowerCase(Locale.ROOT).contains(bad), name);
            }
        }
    }
}

package com.streamaml.features;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/** The Java feature list is the file the Python and Spark sides read, in the same order. */
class FeatureNamesTest {

    private static final Path REPO = Path.of("..", "..");

    @Test
    void javaListEqualsFeatureNamesFileInOrder() throws IOException {
        List<String> file = Files.readAllLines(REPO.resolve("features/feature_names_v1.txt")).stream()
                .map(String::strip)
                .filter(s -> !s.isEmpty())
                .toList();
        assertEquals(file, FeatureNames.v1());
    }

    @Test
    void thereAreEightyFiveDistinctNames() {
        assertEquals(85, FeatureNames.v1().size());
        assertEquals(85, new HashSet<>(FeatureNames.v1()).size());
        assertEquals(FeatureLayout.TOTAL, FeatureNames.v1().size());
    }

    @Test
    void specVersionMatchesSpecYaml() throws IOException {
        String yaml = Files.readString(REPO.resolve("features/spec.yaml"));
        Matcher m = Pattern.compile("(?m)^spec_version:\\s*(\\d+)").matcher(yaml);
        assertTrue(m.find(), "spec_version not found in features/spec.yaml");
        assertEquals(Integer.parseInt(m.group(1)), FeatureNames.SPEC_VERSION);
    }

    @Test
    void indexOfFindsNamesAndRejectsUnknownOnes() {
        assertEquals(0, FeatureNames.indexOf("log10_amount_paid_usd"));
        assertEquals(84, FeatureNames.indexOf("s_amount_vs_out_avg_72h"));
        assertThrows(IllegalArgumentException.class, () -> FeatureNames.indexOf("is_laundering"));
    }
}
